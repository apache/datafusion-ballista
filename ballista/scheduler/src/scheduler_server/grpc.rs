// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use axum::extract::ConnectInfo;
use ballista_core::JobId;
use ballista_core::config::BALLISTA_JOB_NAME;
use ballista_core::error::{BallistaError, Result as BResult};
use ballista_core::extension::SessionConfigHelperExt;
use ballista_core::serde::protobuf::execute_query_params::Query;
use ballista_core::serde::protobuf::scheduler_grpc_server::SchedulerGrpc;
use ballista_core::serde::protobuf::{
    AvailableVcores, CancelJobParams, CancelJobResult, CleanJobDataParams,
    CleanJobDataResult, CreateUpdateSessionParams, CreateUpdateSessionResult,
    ExecuteQueryFailureResult, ExecuteQueryParams, ExecuteQueryResult,
    ExecuteQuerySuccessResult, ExecutorHeartbeat, ExecutorRegistration,
    ExecutorStoppedParams, ExecutorStoppedResult, FailedTask, GetJobMetricsParams,
    GetJobMetricsResult, GetJobStatusParams, GetJobStatusResult, HeartBeatParams,
    HeartBeatResult, JobStatus, KeyValuePair, PollWorkParams, PollWorkResult,
    RegisterExecutorParams, RegisterExecutorResult, RemoveSessionParams,
    RemoveSessionResult, TaskDefinition, TaskStatus, UpdateTaskStatusParams,
    UpdateTaskStatusResult, execute_query_failure_result, execute_query_result,
    executor_metric::Metric, job_status, task_status,
};
use ballista_core::serde::scheduler::ExecutorMetadata;
use ballista_core::version;
use ballista_core::{BALLISTA_PROTOCOL_VERSION, BALLISTA_VERSION};
use datafusion_proto::logical_plan::AsLogicalPlan;
use datafusion_proto::physical_plan::AsExecutionPlan;
use futures::{Stream, StreamExt};
use log::{debug, error, info, trace, warn};
use prost::Message;
use std::net::SocketAddr;
use std::pin::Pin;

use tokio_stream::wrappers::ReceiverStream;

#[cfg(feature = "substrait")]
use {
    datafusion_substrait::logical_plan::consumer::from_substrait_plan,
    datafusion_substrait::serializer::deserialize_bytes,
};

use crate::cluster::{bind_task_bias, bind_task_round_robin};
use crate::config::TaskDistributionPolicy;
use crate::scheduler_server::event::{QueryStageSchedulerEvent, SubmitPlan};
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan};
use datafusion::prelude::SessionContext;
use std::ops::Deref;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};

use crate::metrics::record_protocol_mismatch;
use crate::scheduler_server::SchedulerServer;

/// How long a push client's job is left alone after its status stream is
/// dropped. A pipelined client drops it as soon as it has read every result,
/// which can be before the scheduler hears that the last task succeeded.
const CLIENT_GONE_GRACE: Duration = Duration::from_secs(5);

/// How often an abandoned job that can't be cancelled yet is looked at again.
const CLIENT_GONE_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Cancels a push client's job after its status stream was dropped, unless the
/// job ends within [`CLIENT_GONE_GRACE`]. Returns once the job has ended.
async fn cancel_abandoned_job<
    T: 'static + AsLogicalPlan,
    U: 'static + AsExecutionPlan,
>(
    server: SchedulerServer<T, U>,
    job_id: JobId,
) {
    tokio::time::sleep(CLIENT_GONE_GRACE).await;
    loop {
        match server.state.task_manager.get_job_status(&job_id).await {
            // A job still being planned would ignore a cancel, so wait.
            Ok(Some(JobStatus {
                status: Some(job_status::Status::Queued(_)),
                ..
            })) => {}
            Ok(Some(JobStatus {
                status: Some(job_status::Status::Running(_)),
                ..
            })) => {
                info!("Client of job {job_id} is gone, cancelling it");
                // Ask once. The status stays `Running` until the event loop
                // gets to the request, and each request counts as a cancel.
                if let Err(e) = server.cancel_job(job_id.clone()).await {
                    warn!("Failed to cancel job {job_id}: {e}");
                }
                return;
            }
            // Succeeded, failed or already removed.
            Ok(_) => return,
            Err(e) => {
                warn!("Failed to read the status of job {job_id}: {e}");
                return;
            }
        }
        tokio::time::sleep(CLIENT_GONE_POLL_INTERVAL).await;
    }
}

/// Lives inside a push client's status stream. If the stream is dropped before
/// it delivered the job's outcome, the client is taken to be gone.
/// [`cancel_abandoned_job`] then decides whether to cancel.
struct CancelOnClientGone<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> {
    /// Cleared once the job has nothing left to cancel.
    server: Option<SchedulerServer<T, U>>,
    job_id: JobId,
    runtime: tokio::runtime::Handle,
}

impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> CancelOnClientGone<T, U> {
    fn observe(&mut self, status: &JobStatus) {
        if matches!(
            status.status,
            Some(job_status::Status::Successful(_) | job_status::Status::Failed(_))
        ) {
            self.server = None;
        }
    }
}

impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> Drop
    for CancelOnClientGone<T, U>
{
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            self.runtime
                .spawn(cancel_abandoned_job(server, self.job_id.clone()));
        }
    }
}

/// Rejects an executor RPC whose `ballista_protocol_version` does not match
/// the scheduler's compiled-in `BALLISTA_PROTOCOL_VERSION`. See the constant
/// in `ballista_core` for the upgrade semantics.
fn check_protocol_version(metadata: &ExecutorRegistration) -> Result<(), Status> {
    if metadata.ballista_protocol_version == BALLISTA_PROTOCOL_VERSION {
        return Ok(());
    }
    record_protocol_mismatch();
    info!(
        "Rejecting executor {}: protocol version mismatch (scheduler={}, executor={})",
        metadata.id, BALLISTA_PROTOCOL_VERSION, metadata.ballista_protocol_version,
    );
    Err(Status::failed_precondition(format!(
        "protocol version mismatch: scheduler={}, executor={}",
        BALLISTA_PROTOCOL_VERSION, metadata.ballista_protocol_version,
    )))
}

/// Rejects a job submission from a client whose major version differs from
/// the scheduler's. See [`ballista_core::version`].
fn check_client_version(metadata: &MetadataMap) -> Result<(), Status> {
    let client_version = version::version_from_metadata(metadata);
    version::check_compatibility(client_version, Some(BALLISTA_VERSION)).map_err(|msg| {
        info!("Rejecting job submission: {msg}");
        Status::failed_precondition(msg)
    })
}

/// Wraps a response to a job submission, adding the scheduler's version so
/// the client can check it.
fn versioned_response<R>(message: R) -> Response<R> {
    let mut response = Response::new(message);
    version::insert_version_header(response.metadata_mut());
    response
}

fn executor_registration_error(e: BallistaError) -> Status {
    let msg = format!("Fail to do executor registration due to: {e}");
    error!("{msg}");
    match e {
        BallistaError::Configuration(message)
            if message.contains("already registered") =>
        {
            Status::already_exists(msg)
        }
        _ => Status::internal(msg),
    }
}

#[tonic::async_trait]
impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> SchedulerGrpc
    for SchedulerServer<T, U>
{
    type ExecuteQueryPushStream =
        Pin<Box<dyn Stream<Item = Result<GetJobStatusResult, Status>> + Send>>;

    async fn poll_work(
        &self,
        request: Request<PollWorkParams>,
    ) -> Result<Response<PollWorkResult>, Status> {
        if self.state.config.is_push_staged_scheduling() {
            error!("Poll work interface is not supported for push-based task scheduling");
            return Err(tonic::Status::failed_precondition(
                "Bad request because poll work is not supported for push-based task scheduling",
            ));
        }
        let remote_addr = extract_connect_info(&request);
        if let PollWorkParams {
            metadata: Some(metadata),
            num_free_vcores,
            task_status,
        } = request.into_inner()
        {
            trace!("Received poll_work request for {metadata:?}");
            check_protocol_version(&metadata)?;
            let executor_id = metadata.id.clone();

            // It's not necessary.
            // It's only for the scheduler to have a picture of the whole executor cluster.
            {
                let metadata = ExecutorMetadata {
                    id: metadata.id,
                    host: metadata
                        .host
                        .unwrap_or_else(|| remote_addr.unwrap().ip().to_string()),
                    port: metadata.port as u16,
                    grpc_port: metadata.grpc_port as u16,
                    specification: metadata.specification.unwrap().into(),
                    os_info: metadata.os_info.unwrap().into(),
                };
                self.state
                    .executor_manager
                    .save_executor_metadata(metadata)
                    .await
                    .map_err(executor_registration_error)?;
            }

            self.update_task_status(&executor_id, task_status)
                .await
                .map_err(|e| {
                    let msg = format!(
                        "Fail to update tasks status from executor {:?} due to {:?}",
                        executor_id, e
                    );
                    error!("{msg}");
                    Status::internal(msg)
                })?;

            let mut budgets = [AvailableVcores {
                executor_id: executor_id.clone(),
                vcores: num_free_vcores,
            }];
            let budgets = budgets.iter_mut().collect();
            let running_jobs = self.state.task_manager.get_running_job_cache();
            let schedulable_tasks = match self.state.config.task_distribution {
                TaskDistributionPolicy::Bias => {
                    bind_task_bias(budgets, running_jobs, |_| false).await
                }
                TaskDistributionPolicy::RoundRobin => {
                    bind_task_round_robin(budgets, running_jobs, |_| false).await
                }

                TaskDistributionPolicy::Custom(ref policy) => policy
                    .bind_tasks(budgets, running_jobs)
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?,
            };

            let mut tasks = vec![];
            for (_, task) in schedulable_tasks {
                let job_id = task.key.job_id.clone();
                match self.state.task_manager.prepare_task_definition(task) {
                    Ok(task_definition) => tasks.push(task_definition),
                    Err(e) => {
                        error!("Error preparing task definition: {e:?}");
                        if let Err(e) = self.fail_job(job_id, e.to_string()).await {
                            error!("Error when failing job: {e:?}")
                        }
                    }
                }
            }
            let jobs_to_clean: Vec<CleanJobDataParams> = self
                .state
                .executor_manager
                .drain_pending_cleanup_jobs(&executor_id)
                .into_iter()
                .map(|(job_id, remove_stage_ids)| CleanJobDataParams {
                    job_id: job_id.into_inner(),
                    remove_stage_ids,
                })
                .collect();
            let tasks = self
                .fit_tasks_in_response(&executor_id, tasks, &jobs_to_clean)
                .await;
            Ok(Response::new(PollWorkResult {
                tasks,
                jobs_to_clean,
            }))
        } else {
            warn!("Received invalid executor poll_work request");
            Err(Status::invalid_argument("Missing metadata in request"))
        }
    }

    async fn register_executor(
        &self,
        request: Request<RegisterExecutorParams>,
    ) -> Result<Response<RegisterExecutorResult>, Status> {
        let remote_addr = extract_connect_info(&request);
        if let RegisterExecutorParams {
            metadata: Some(metadata),
        } = request.into_inner()
        {
            info!("Received register executor request for {metadata:?}");
            check_protocol_version(&metadata)?;
            let metadata = ExecutorMetadata {
                id: metadata.id,
                host: metadata
                    .host
                    .unwrap_or_else(|| remote_addr.unwrap().ip().to_string()),
                port: metadata.port as u16,
                grpc_port: metadata.grpc_port as u16,
                specification: metadata.specification.unwrap().into(),
                os_info: metadata.os_info.unwrap().into(),
            };

            self.do_register_executor(metadata)
                .await
                .map_err(executor_registration_error)?;

            Ok(Response::new(RegisterExecutorResult { success: true }))
        } else {
            warn!("Received invalid register executor request");
            Err(Status::invalid_argument("Missing metadata in request"))
        }
    }

    async fn heart_beat_from_executor(
        &self,
        request: Request<HeartBeatParams>,
    ) -> Result<Response<HeartBeatResult>, Status> {
        let remote_addr = extract_connect_info(&request);
        let HeartBeatParams {
            executor_id,
            metrics,
            status,
            metadata,
        } = request.into_inner();
        trace!("Received heart beat request for {:?}", executor_id);

        let Some(metadata_ref) = metadata.as_ref() else {
            info!(
                "Rejecting heartbeat from {executor_id}: missing registration metadata"
            );
            record_protocol_mismatch();
            return Err(Status::failed_precondition(
                "heartbeat missing registration metadata; \
                 executors must include ExecutorRegistration \
                 (see BALLISTA_PROTOCOL_VERSION)",
            ));
        };
        check_protocol_version(metadata_ref)?;

        // If not registered, do registration first before saving heart beat
        if let Err(e) = self
            .state
            .executor_manager
            .get_executor_metadata(&executor_id)
            .await
        {
            warn!("Fail to get executor metadata: {e}");
            if let Some(metadata) = metadata {
                let metadata = ExecutorMetadata {
                    id: metadata.id,
                    host: metadata
                        .host
                        .unwrap_or_else(|| remote_addr.unwrap().ip().to_string()),
                    port: metadata.port as u16,
                    grpc_port: metadata.grpc_port as u16,
                    specification: metadata.specification.unwrap().into(),
                    os_info: metadata.os_info.unwrap().into(),
                };

                // A pull-based executor can heartbeat before its first poll.
                // Register it the way a poll would, without the vcore
                // inventory that only push-based scheduling uses.
                if self.state.config.is_push_staged_scheduling() {
                    self.do_register_executor(metadata)
                        .await
                        .map_err(executor_registration_error)?;
                } else {
                    self.state
                        .executor_manager
                        .save_executor_metadata(metadata)
                        .await
                        .map_err(executor_registration_error)?;
                }
            } else {
                return Err(Status::invalid_argument(format!(
                    "The registration spec for executor {executor_id} is not included"
                )));
            }
        }
        // Extract current process memory from incoming metrics
        let current_proc_physical = metrics
            .iter()
            .find_map(|m| match m.metric {
                Some(Metric::ProcPhysicalMemory(v)) => Some(v),
                _ => None,
            })
            .unwrap_or(0);

        let current_proc_virtual = metrics
            .iter()
            .find_map(|m| match m.metric {
                Some(Metric::ProcVirtualMemory(v)) => Some(v),
                _ => None,
            })
            .unwrap_or(0);

        // Compare against previous peaks
        let (peak_proc_physical_memory, peak_proc_virtual_memory) = self
            .state
            .executor_manager
            .get_executor_hearbeat(&executor_id)
            .map(|hb| {
                (
                    hb.peak_proc_physical_memory.max(current_proc_physical),
                    hb.peak_proc_virtual_memory.max(current_proc_virtual),
                )
            })
            .unwrap_or((current_proc_physical, current_proc_virtual));

        let executor_heartbeat = ExecutorHeartbeat {
            executor_id,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("Time went backwards")
                .as_secs(),
            metrics,
            status,
            peak_proc_physical_memory,
            peak_proc_virtual_memory,
        };

        self.state
            .executor_manager
            .save_executor_heartbeat(executor_heartbeat)
            .await
            .map_err(|e| {
                let msg = format!("Could not save executor heartbeat: {e}");
                error!("{msg}");
                Status::internal(msg)
            })?;
        Ok(Response::new(HeartBeatResult { reregister: false }))
    }

    async fn update_task_status(
        &self,
        request: Request<UpdateTaskStatusParams>,
    ) -> Result<Response<UpdateTaskStatusResult>, Status> {
        let UpdateTaskStatusParams {
            executor_id,
            task_status,
        } = request.into_inner();

        debug!(
            "Received task status update request for executor {:?}",
            executor_id
        );

        self.update_task_status(&executor_id, task_status)
            .await
            .map_err(|e| {
                let msg = format!(
                    "Fail to update tasks status from executor {:?} due to {:?}",
                    executor_id, e
                );
                error!("{msg}");
                Status::internal(msg)
            })?;

        Ok(Response::new(UpdateTaskStatusResult { success: true }))
    }

    async fn create_update_session(
        &self,
        request: Request<CreateUpdateSessionParams>,
    ) -> Result<Response<CreateUpdateSessionResult>, Status> {
        let session_params = request.into_inner();

        let session_config = self.state.session_manager.produce_config();
        // TODO(c2): compute total cluster vcores (sum of vcores across
        // registered executors from ClusterState.registered_executor_metadata())
        // and inject it here so downstream rules like ParallelWindowDetectRule
        // can size their output partition counts to actual cluster shape
        // instead of hardcoding.
        let session_config =
            session_config.update_from_key_value_pair(&session_params.settings);

        let _ = self
            .state
            .session_manager
            .create_or_update_session(&session_params.session_id, &session_config)
            .await;

        Ok(Response::new(CreateUpdateSessionResult {
            session_id: session_params.session_id,
        }))
    }

    async fn remove_session(
        &self,
        request: Request<RemoveSessionParams>,
    ) -> Result<Response<RemoveSessionResult>, Status> {
        let session_params = request.into_inner();
        self.remove_session_and_caches(&session_params.session_id)
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "Failed to remove SessionContext: {e:?} for session {}",
                    session_params.session_id
                ))
            })?;

        Ok(Response::new(RemoveSessionResult { success: true }))
    }

    async fn execute_query_push(
        &self,
        request: tonic::Request<ExecuteQueryParams>,
    ) -> std::result::Result<tonic::Response<Self::ExecuteQueryPushStream>, tonic::Status>
    {
        check_client_version(request.metadata())?;
        let query_params = request.into_inner();
        if let ExecuteQueryParams {
            query: Some(query),
            session_id,
            operation_id,
            settings,
        } = query_params
        {
            let job_name = settings
                .iter()
                .find(|s| s.key == BALLISTA_JOB_NAME)
                .and_then(|s| s.value.clone())
                .unwrap_or_default();

            debug!(
                "execution query (PUSH) job received - session_id: {session_id}, operation_id: {operation_id}, job_name: {job_name}"
            );

            let (session_id, session_ctx) = self
                .create_context(&settings, session_id)
                .await
                .map_err(|e| {
                    Status::internal(format!("Failed to create SessionContext: {e:?}"))
                })?;

            let plan = self.parse_plan(query, &session_ctx).await.map_err(|e| {
                let msg = format!("Could not parse plan: {e}");
                error!("{}", msg);

                Status::invalid_argument(msg)
            })?;

            debug!(
                "Decoded plan for execution:\n{}",
                Self::describe_submitted_plan(&plan)
            );
            log::trace!("setting job name: {job_name}");

            let flight_endpoint = self.advertised_flight_endpoint();

            let (subscriber, rx) = tokio::sync::mpsc::channel::<JobStatus>(16);

            let job_id = self
                .submit_plan(&job_name, session_ctx, &plan, Some(subscriber))
                .await
                .map_err(|e| self.submit_error(&job_name, e))?;

            debug!(
                "execution query (PUSH) job submitted - session_id: {session_id}, operation_id: {operation_id}, job_name: {job_name}, job_id: {job_id}"
            );

            // There must be no `.await` between the submission and this guard,
            // or a client that leaves in between would be missed.
            let mut guard = CancelOnClientGone {
                server: Some(self.clone()),
                job_id,
                runtime: tokio::runtime::Handle::current(),
            };
            let stream = ReceiverStream::new(rx).map(move |status| {
                guard.observe(&status);
                Ok::<_, tonic::Status>(GetJobStatusResult {
                    status: Some(status),
                    flight_endpoint: flight_endpoint.clone(),
                })
            });

            Ok(versioned_response(Box::pin(stream)))
        } else {
            Err(Status::internal(
                "Error processing request, invalid message",
            ))
        }
    }

    async fn execute_query(
        &self,
        request: Request<ExecuteQueryParams>,
    ) -> Result<Response<ExecuteQueryResult>, Status> {
        check_client_version(request.metadata())?;
        let query_params = request.into_inner();
        if let ExecuteQueryParams {
            query: Some(query),
            session_id,
            operation_id,
            settings,
        } = query_params
        {
            let job_name = settings
                .iter()
                .find(|s| s.key == BALLISTA_JOB_NAME)
                .and_then(|s| s.value.clone())
                .unwrap_or_default();

            info!(
                "execution query job received - session_id: {session_id}, operation_id: {operation_id}, job_name: {job_name}"
            );

            let (session_id, session_ctx) = self
                .create_context(&settings, session_id)
                .await
                .map_err(|e| {
                    Status::internal(format!("Failed to create SessionContext: {e:?}"))
                })?;

            let plan = match self.parse_plan(query, &session_ctx).await {
                Ok(plan) => plan,
                Err(e) => {
                    let msg = format!("Could not parse plan: {e}");
                    error!("{msg}");
                    return Ok(versioned_response(ExecuteQueryResult {
                                operation_id,
                                result: Some(execute_query_result::Result::Failure(
                                    ExecuteQueryFailureResult {
                                        failure: Some(execute_query_failure_result::Failure::PlanParsingFailure(msg)),
                                    },
                                )),
                            }));
                }
            };

            debug!(
                "Decoded plan for execution:\n{}",
                Self::describe_submitted_plan(&plan)
            );

            log::trace!("setting job name: {job_name}");
            let job_id = self
                .submit_plan(&job_name, session_ctx, &plan, None)
                .await
                .map_err(|e| self.submit_error(&job_name, e))?;

            info!(
                "execution query, job submitted - session_id: {session_id}, operation_id: {operation_id}, job_name: {job_name}"
            );

            Ok(versioned_response(ExecuteQueryResult {
                operation_id,
                result: Some(execute_query_result::Result::Success(
                    ExecuteQuerySuccessResult {
                        job_id: job_id.into(),
                        session_id,
                    },
                )),
            }))
        } else {
            Err(Status::internal("Error parsing request"))
        }
    }

    async fn get_job_status(
        &self,
        request: Request<GetJobStatusParams>,
    ) -> Result<Response<GetJobStatusResult>, Status> {
        let job_id = request.into_inner().job_id.into();
        trace!("Received get_job_status request for job {}", job_id);

        let flight_endpoint = self.advertised_flight_endpoint();

        match self.state.task_manager.get_job_status(&job_id).await {
            Ok(status) => Ok(Response::new(GetJobStatusResult {
                status,
                flight_endpoint,
            })),

            Err(e) => {
                let msg = format!("Error getting status for job {job_id}: {e:?}");
                error!("{msg}");
                Err(Status::internal(msg))
            }
        }
    }

    async fn get_job_metrics(
        &self,
        request: Request<GetJobMetricsParams>,
    ) -> Result<Response<GetJobMetricsResult>, Status> {
        let job_id = request.into_inner().job_id.into();
        trace!("Received get_job_metrics request for job {}", job_id);

        let graph = self
            .state
            .task_manager
            .get_job_execution_graph(&job_id)
            .await
            .map_err(|e| {
                let msg =
                    format!("Error fetching execution graph for job {job_id}: {e:?}");
                error!("{msg}");
                Status::internal(msg)
            })?
            .ok_or_else(|| {
                Status::not_found(format!("Execution graph not found for job {job_id}"))
            })?;

        let mut stage_metrics_list = graph
            .stages()
            .iter()
            .filter_map(|(stage_id, stage)| {
                let successful = match stage {
                    crate::state::execution_graph::ExecutionStage::Successful(stage) => {
                        stage
                    }
                    _ => return None,
                };

                let raw_metrics = &successful.stage_metrics;
                let mut operators = Vec::with_capacity(raw_metrics.len());
                let mut metric_index = 0;
                let operators = (|| -> Result<
                    Vec<ballista_core::serde::protobuf::OperatorWithMetrics>,
                    BallistaError,
                > {
                    let mut stack = vec![(successful.plan.as_ref(), 0_u32)];

                    while let Some((plan, depth)) = stack.pop() {
                        let operator_desc = {
                            struct DisplayableOperator<'a> {
                                plan: &'a dyn ExecutionPlan,
                            }

                            impl std::fmt::Display for DisplayableOperator<'_> {
                                fn fmt(
                                    &self,
                                    f: &mut std::fmt::Formatter<'_>,
                                ) -> std::fmt::Result {
                                    self.plan.fmt_as(DisplayFormatType::Default, f)
                                }
                            }

                            DisplayableOperator { plan }.to_string()
                        };
                        let metrics: ballista_core::serde::protobuf::OperatorMetricsSet =
                            raw_metrics
                                .get(metric_index)
                                .ok_or_else(|| {
                                    BallistaError::Internal(format!(
                                        "Missing metrics for operator {} at depth {}",
                                        plan.name(),
                                        depth
                                    ))
                                })?
                                .clone()
                                .try_into()?;
                        metric_index += 1;

                        operators.push(
                            ballista_core::serde::protobuf::OperatorWithMetrics {
                                depth,
                                operator_type: plan.name().to_string(),
                                operator_desc,
                                metrics: metrics.metrics,
                            },
                        );

                        for child in plan.children().into_iter().rev() {
                            stack.push((child.as_ref(), depth + 1));
                        }
                    }

                    Ok(operators)
                })()
                .and_then(|operators| {
                    if metric_index == raw_metrics.len() {
                        Ok(operators)
                    } else {
                        Err(BallistaError::Internal(format!(
                            "Stage metrics size mismatch for job {job_id} stage {stage_id}: operators {} != stage metrics {}",
                            metric_index,
                            raw_metrics.len()
                        )))
                    }
                })
                .map_err(|e| {
                    Status::internal(format!(
                        "Error serializing job metrics for job {job_id} stage {stage_id}: {e:?}"
                    ))
                });

                Some(operators.map(|operators| {
                    ballista_core::serde::protobuf::JobStageMetrics {
                        stage_id: *stage_id as u32,
                        partitions: successful.partitions as u32,
                        operators,
                    }
                }))
            })
            .collect::<Result<Vec<_>, Status>>()?;

        stage_metrics_list.sort_by_key(|stage| stage.stage_id);

        Ok(Response::new(GetJobMetricsResult {
            stages: stage_metrics_list,
        }))
    }

    async fn executor_stopped(
        &self,
        request: Request<ExecutorStoppedParams>,
    ) -> Result<Response<ExecutorStoppedResult>, Status> {
        let ExecutorStoppedParams {
            executor_id,
            reason,
        } = request.into_inner();
        info!(
            "Received executor stopped request from Executor {} with reason '{}'",
            executor_id, reason
        );

        let event_sender = self.query_stage_event_loop.get_sender().map_err(|e| {
            let msg = format!("Get query stage event loop error due to {e:?}");
            error!("{msg}");
            Status::internal(msg)
        })?;

        Self::remove_executor(
            self.state.clone(),
            event_sender,
            &executor_id,
            Some(reason),
            self.config.executor_termination_grace_period,
        );

        Ok(Response::new(ExecutorStoppedResult {}))
    }

    async fn cancel_job(
        &self,
        request: Request<CancelJobParams>,
    ) -> Result<Response<CancelJobResult>, Status> {
        let job_id = request.into_inner().job_id.into();
        info!("Received cancellation request for job {}", job_id);

        self.cancel_job(job_id).await.map_err(|e| {
            let msg = format!("Post to query stage event loop error due to {e:?}");
            error!("{msg}");
            Status::internal(msg)
        })?;

        Ok(Response::new(CancelJobResult { cancelled: true }))
    }

    async fn clean_job_data(
        &self,
        request: Request<CleanJobDataParams>,
    ) -> Result<Response<CleanJobDataResult>, Status> {
        let job_id = request.into_inner().job_id.into();
        info!("Received clean data request for job {}", job_id);

        self.query_stage_event_loop
            .get_sender()
            .map_err(|e| {
                let msg = format!("Get query stage event loop error due to {e:?}");
                error!("{msg}");
                Status::internal(msg)
            })?
            .post_event(QueryStageSchedulerEvent::JobDataClean(job_id))
            .await
            .map_err(|e| {
                let msg = format!("Post to query stage event loop error due to {e:?}");
                error!("{msg}");
                Status::internal(msg)
            })?;
        Ok(Response::new(CleanJobDataResult {}))
    }
}

fn extract_connect_info<T>(request: &Request<T>) -> Option<ConnectInfo<SocketAddr>> {
    request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .cloned()
}

impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> SchedulerServer<T, U> {
    /// The status for a job that couldn't be submitted. A refusal that already
    /// is a status, such as `Unavailable` while the scheduler is shutting down,
    /// keeps its code, so a client knows to submit elsewhere.
    fn submit_error(&self, job_name: &str, e: BallistaError) -> Status {
        match e {
            BallistaError::GrpcError(status) => *status,
            e => {
                let msg = format!("Failed to send JobQueued event for {job_name}: {e:?}");
                error!("{msg}");
                Status::internal(msg)
            }
        }
    }

    async fn create_context(
        &self,
        settings: &[KeyValuePair],
        session_id: String,
    ) -> BResult<(String, Arc<SessionContext>)> {
        let session_config = self.state.session_manager.produce_config();
        let session_config = session_config.update_from_key_value_pair(settings);

        let ctx = self
            .state
            .session_manager
            .create_or_update_session(&session_id, &session_config)
            .await?;

        Ok((session_id, ctx))
    }

    async fn parse_plan(
        &self,
        query: Query,
        session_ctx: &SessionContext,
    ) -> BResult<SubmitPlan> {
        match query {
            Query::LogicalPlan(message) => T::try_decode(message.as_slice())
                .and_then(|m| {
                    m.try_into_logical_plan(
                        session_ctx.task_ctx().deref(),
                        self.state.codec.logical_extension_codec(),
                    )
                })
                .map(SubmitPlan::Logical)
                .map_err(|e| e.into()),

            Query::PhysicalPlan(message) => {
                let task_ctx = session_ctx.task_ctx();
                U::try_decode(message.as_slice())
                    .and_then(|m| {
                        m.try_into_physical_plan(
                            task_ctx.as_ref(),
                            self.state.codec.physical_extension_codec(),
                        )
                    })
                    .map(SubmitPlan::Physical)
                    .map_err(|e| e.into())
            }

            #[cfg(not(feature = "substrait"))]
            Query::SubstraitPlan(_) => {
                Err(BallistaError::NotImplemented("Received query type \"Substrait\", enable \"substrait\" feature to support Substrait plans.".to_string()))
            }
            #[cfg(feature = "substrait")]
            Query::SubstraitPlan(bytes) => {
                let plan = deserialize_bytes(&bytes).map_err(|e| BallistaError::DataFusionError(e.into()))?;

                let ctx = session_ctx.clone();
                from_substrait_plan(&ctx.state(), &plan)
                    .await
                    .map(SubmitPlan::Logical)
                    .map_err(|e| e.into())
            }
        }
    }

    /// Returns a human-readable representation of a submitted plan, for logging.
    fn describe_submitted_plan(plan: &SubmitPlan) -> String {
        match plan {
            SubmitPlan::Logical(plan) => plan.display_indent().to_string(),
            SubmitPlan::Physical(plan) => {
                datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(false)
                    .to_string()
            }
        }
    }

    /// Where clients should fetch result partitions from over Arrow Flight,
    /// advertised in job-status responses.
    fn advertised_flight_endpoint(&self) -> Option<String> {
        self.state
            .config
            .advertise_flight_endpoint
            .clone()
            .filter(|endpoint| !endpoint.is_empty())
    }

    /// Keeps the tasks that fit in one `PollWorkResult` under the scheduler's
    /// gRPC encoding limit and hands the rest back to their stages.
    ///
    /// The tasks are already bound, so a response tonic refuses to encode
    /// would leave them running forever. Returned tasks are reported as
    /// killed, which re-queues their partitions, and are bound again on a
    /// later poll. A task larger than the limit by itself fails its job.
    async fn fit_tasks_in_response(
        &self,
        executor_id: &str,
        tasks: Vec<TaskDefinition>,
        jobs_to_clean: &[CleanJobDataParams],
    ) -> Vec<TaskDefinition> {
        if tasks.is_empty() {
            return tasks;
        }
        let limit = self.state.config.grpc_server_max_encoding_message_size as usize;
        let cleanup_len = jobs_to_clean.iter().map(framed_len).sum();
        let (kept, returned) = split_tasks_to_fit(tasks, cleanup_len, limit);
        let (too_large, returned): (Vec<_>, Vec<_>) = returned
            .into_iter()
            .partition(|task| framed_len(task) > limit);
        for task in &too_large {
            let msg = format!(
                "Task {}/{}/{} encodes to more than the scheduler's gRPC message limit \
                 of {limit} bytes; raise --grpc-server-max-encoding-message-size on the \
                 scheduler (and the executor's decoding limit to match), or \
                 ballista.client.grpc_max_message_size for a standalone session",
                task.job_id, task.stage_id, task.task_id
            );
            error!("{msg}");
            if let Err(e) = self.fail_job(task.job_id.clone().into(), msg).await {
                error!("Error when failing job: {e:?}");
            }
        }
        if returned.is_empty() {
            return kept;
        }
        warn!(
            "Poll response for executor {executor_id} would exceed the {limit} byte gRPC \
             limit; sending {} task(s) and returning {} to be rescheduled",
            kept.len(),
            returned.len()
        );
        let statuses = returned
            .into_iter()
            .map(|task| TaskStatus {
                task_id: task.task_id,
                job_id: task.job_id,
                stage_id: task.stage_id,
                stage_attempt_num: task.stage_attempt_num,
                launch_time: task.launch_time,
                status: Some(task_status::Status::Failed(FailedTask::from(
                    BallistaError::Cancelled,
                ))),
                ..Default::default()
            })
            .collect();
        if let Err(e) = self.update_task_status(executor_id, statuses).await {
            error!(
                "Failed to reschedule tasks that did not fit in a poll response: {e:?}"
            );
        }
        kept
    }
}

/// Bytes a message adds to a `PollWorkResult` as a repeated field: the field's
/// tag, a length prefix and the message itself.
fn framed_len<M: Message>(message: &M) -> usize {
    let len = message.encoded_len();
    1 + prost::length_delimiter_len(len) + len
}

/// Splits `tasks` into those that fit in one `PollWorkResult` of at most
/// `limit` encoded bytes, given `base_len` bytes of other content, and the
/// rest. A task that does not fit does not stop smaller ones after it from
/// being kept.
fn split_tasks_to_fit(
    tasks: Vec<TaskDefinition>,
    base_len: usize,
    limit: usize,
) -> (Vec<TaskDefinition>, Vec<TaskDefinition>) {
    let mut size = base_len;
    let mut kept = Vec::with_capacity(tasks.len());
    let mut returned = vec![];
    for task in tasks {
        let framed = framed_len(&task);
        if size + framed <= limit {
            size += framed;
            kept.push(task);
        } else {
            returned.push(task);
        }
    }
    (kept, returned)
}

#[cfg(test)]
mod test {
    use std::sync::Arc;
    use std::time::Duration;

    use ballista_core::JobId;
    use ballista_core::serde::protobuf::job_status;
    use datafusion::prelude::SessionContext;
    use datafusion_proto::logical_plan::{AsLogicalPlan, DefaultLogicalExtensionCodec};
    use datafusion_proto::protobuf::LogicalPlanNode;
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use tonic::{Code, Request, Response};

    #[cfg(feature = "substrait")]
    use {
        ballista_core::version::insert_version_header,
        datafusion::prelude::SessionConfig,
        datafusion_substrait::serializer::serialize_bytes,
    };

    use crate::config::SchedulerConfig;
    use ballista_core::error::BallistaError;
    use ballista_core::serde::BallistaCodec;
    use ballista_core::serde::protobuf::execute_query_params::Query;
    use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
    use ballista_core::serde::protobuf::scheduler_grpc_server::SchedulerGrpcServer;
    use ballista_core::serde::protobuf::{
        ExecuteQueryParams, ExecutorMetric, ExecutorStatus, ExecutorStoppedParams,
        HeartBeatParams, PollWorkParams, PollWorkResult, RegisterExecutorParams,
        TaskDefinition, execute_query_result, executor_metric, executor_status,
    };
    use ballista_core::{BALLISTA_PROTOCOL_VERSION, BALLISTA_VERSION};

    use crate::scheduler_server::event::SubmitPlan;
    use crate::state::SchedulerState;
    use crate::test_utils::{
        MetricEvent, MetricEventKind, TestMetricsCollector, assert_event,
        assert_no_event, await_condition, executor_registration, successful_task_status,
        test_cluster_context, test_scheduler_server, test_scheduler_server_uninit,
    };
    use futures::StreamExt;

    use super::{SchedulerGrpc, SchedulerServer, executor_registration_error};

    fn task_with_plan(task_id: u32, plan_bytes: usize) -> TaskDefinition {
        TaskDefinition {
            task_id,
            job_id: "job".to_string(),
            plan: vec![7u8; plan_bytes],
            ..Default::default()
        }
    }

    #[test]
    fn poll_response_keeps_exactly_the_tasks_that_encode_under_the_limit() {
        use ballista_core::serde::protobuf::CleanJobDataParams;
        use prost::Message;

        let tasks: Vec<_> = (0..8).map(|i| task_with_plan(i, 1000)).collect();
        let cleanup = vec![CleanJobDataParams {
            job_id: "old-job".to_string(),
            remove_stage_ids: vec![1, 2],
        }];
        let result = |tasks: &[TaskDefinition]| {
            PollWorkResult {
                tasks: tasks.to_vec(),
                jobs_to_clean: cleanup.clone(),
            }
            .encoded_len()
        };
        let cleanup_len = super::framed_len(&cleanup[0]);
        // The estimate matches the real encoding: a limit of exactly three
        // tasks keeps three, and one byte less keeps two.
        let three = result(&tasks[..3]);
        let (kept, returned) =
            super::split_tasks_to_fit(tasks.clone(), cleanup_len, three);
        assert_eq!(
            kept.iter().map(|t| t.task_id).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        assert_eq!(returned.len(), 5);
        let (kept, _) = super::split_tasks_to_fit(tasks, cleanup_len, three - 1);
        assert_eq!(kept.len(), 2);
    }

    #[test]
    fn poll_response_keeps_small_tasks_behind_one_that_does_not_fit() {
        let tasks = vec![
            task_with_plan(0, 100),
            task_with_plan(1, 5000),
            task_with_plan(2, 100),
        ];
        let (kept, returned) = super::split_tasks_to_fit(tasks, 0, 1024);
        assert_eq!(kept.iter().map(|t| t.task_id).collect::<Vec<_>>(), [0, 2]);
        assert_eq!(returned.iter().map(|t| t.task_id).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn duplicate_executor_registration_maps_to_already_exists() {
        let status = executor_registration_error(BallistaError::Configuration(
            "executor_id id123 is already registered".to_string(),
        ));

        assert_eq!(status.code(), Code::AlreadyExists);
    }

    #[tokio::test]
    async fn test_pull_work() -> Result<(), BallistaError> {
        let cluster = test_cluster_context();

        let config = SchedulerConfig::default().with_scheduler_policy(
            ballista_core::config::TaskSchedulingPolicy::PullStaged,
        );
        let scheduler = test_scheduler_server(cluster.clone(), config).await?;
        let exec_meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION);
        let request: Request<PollWorkParams> = Request::new(PollWorkParams {
            metadata: Some(exec_meta.clone()),
            num_free_vcores: 0,
            task_status: vec![],
        });
        let response = scheduler
            .poll_work(request)
            .await
            .expect("Received error response")
            .into_inner();
        // no response task since we told the scheduler we didn't want to accept one
        assert!(response.tasks.is_empty());
        let state: SchedulerState<LogicalPlanNode, PhysicalPlanNode> =
            SchedulerState::new_with_default_scheduler_endpoint(
                cluster.clone(),
                BallistaCodec::default(),
            );
        state.init().await?;

        // executor should be registered
        assert_registered(&state).await;

        let request: Request<PollWorkParams> = Request::new(PollWorkParams {
            metadata: Some(exec_meta.clone()),
            num_free_vcores: 1,
            task_status: vec![],
        });
        let response = scheduler
            .poll_work(request)
            .await
            .expect("Received error response")
            .into_inner();

        // still no response task since there are no tasks in the scheduler
        assert!(response.tasks.is_empty());
        let state: SchedulerState<LogicalPlanNode, PhysicalPlanNode> =
            SchedulerState::new_with_default_scheduler_endpoint(
                cluster.clone(),
                BallistaCodec::default(),
            );
        state.init().await?;

        // executor should be registered
        assert_registered(&state).await;

        let mut conflicting_exec_meta = exec_meta.clone();
        conflicting_exec_meta.host = Some("http://localhost:8081".to_owned());
        let request: Request<PollWorkParams> = Request::new(PollWorkParams {
            metadata: Some(conflicting_exec_meta),
            num_free_vcores: 1,
            task_status: vec![],
        });
        let err = match scheduler.poll_work(request).await {
            Ok(_) => panic!("duplicate executor id should fail poll_work"),
            Err(err) => err,
        };

        assert_eq!(err.code(), Code::AlreadyExists);
        let stored_executor = state
            .executor_manager
            .get_executor_metadata("abc")
            .await
            .expect("getting executor");
        assert_eq!(stored_executor.host, "http://localhost:8080".to_owned());

        Ok(())
    }

    #[tokio::test]
    async fn test_stop_executor() -> Result<(), BallistaError> {
        let cluster = test_cluster_context();

        let config = SchedulerConfig::default().with_remove_executor_wait_secs(0);
        let scheduler = test_scheduler_server(cluster.clone(), config).await?;

        let exec_meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION);

        let request: Request<RegisterExecutorParams> =
            Request::new(RegisterExecutorParams {
                metadata: Some(exec_meta.clone()),
            });
        let response = scheduler
            .register_executor(request)
            .await
            .expect("Received error response")
            .into_inner();

        // registration should success
        assert!(response.success);

        let state = scheduler.state.clone();
        // executor should be registered
        assert_registered(&state).await;

        let request: Request<ExecutorStoppedParams> =
            Request::new(ExecutorStoppedParams {
                executor_id: "abc".to_owned(),
                reason: "test_stop".to_owned(),
            });

        let _response = scheduler
            .executor_stopped(request)
            .await
            .expect("Received error response")
            .into_inner();

        // executor should be registered
        let _stopped_executor = state
            .executor_manager
            .get_executor_metadata("abc")
            .await
            .expect("getting executor");

        let is_stopped = await_condition(Duration::from_millis(10), 5, || {
            futures::future::ready(Ok(state.executor_manager.is_dead_executor("abc")))
        })
        .await?;

        // executor should be marked to dead
        assert!(is_stopped, "Executor not marked dead after 50ms");

        let active_executors = state.executor_manager.get_alive_executors();
        assert!(active_executors.is_empty());

        let expired_executors = state.executor_manager.get_expired_executors();
        assert!(expired_executors.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_register_executor_in_heartbeat_service() -> Result<(), BallistaError> {
        let cluster = test_cluster_context();

        let config = SchedulerConfig::default();
        let scheduler = test_scheduler_server(cluster, config).await?;

        let exec_meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION);

        let request: Request<HeartBeatParams> = Request::new(HeartBeatParams {
            executor_id: exec_meta.id.clone(),
            metrics: vec![],
            status: Some(ExecutorStatus {
                status: Some(executor_status::Status::Active("".to_string())),
            }),
            metadata: Some(exec_meta.clone()),
        });
        scheduler
            .heart_beat_from_executor(request)
            .await
            .expect("Received error response");

        let state = scheduler.state.clone();
        // executor should be registered
        assert_registered(&state).await;

        Ok(())
    }

    /// A pull-based executor reports its status and metrics through
    /// heartbeats while it polls for work; its polls must not erase them.
    #[tokio::test]
    async fn test_pull_executor_heartbeats_survive_polls() -> Result<(), BallistaError> {
        let config = SchedulerConfig::default().with_scheduler_policy(
            ballista_core::config::TaskSchedulingPolicy::PullStaged,
        );
        let scheduler = test_scheduler_server(test_cluster_context(), config).await?;
        let exec_meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION);
        let memory = |bytes| ExecutorMetric {
            metric: Some(executor_metric::Metric::ProcPhysicalMemory(bytes)),
        };

        let active = executor_status::Status::Active("".to_string());
        let terminating = executor_status::Status::Terminating("".to_string());

        // The heartbeater can reach the scheduler before the first poll.
        for (bytes, status) in [(3000, active), (1000, terminating.clone())] {
            scheduler
                .heart_beat_from_executor(Request::new(HeartBeatParams {
                    executor_id: exec_meta.id.clone(),
                    metrics: vec![memory(bytes)],
                    status: Some(ExecutorStatus {
                        status: Some(status),
                    }),
                    metadata: Some(exec_meta.clone()),
                }))
                .await
                .expect("Received error response");
        }
        scheduler
            .poll_work(Request::new(PollWorkParams {
                metadata: Some(exec_meta.clone()),
                num_free_vcores: 0,
                task_status: vec![],
            }))
            .await
            .expect("Received error response");

        let heartbeat = scheduler
            .state
            .executor_manager
            .get_executor_hearbeat(&exec_meta.id)
            .expect("heartbeat");
        assert_eq!(
            heartbeat.status,
            Some(ExecutorStatus {
                status: Some(terminating)
            })
        );
        assert_eq!(heartbeat.metrics, vec![memory(1000)]);
        assert_eq!(heartbeat.peak_proc_physical_memory, 3000);
        Ok(())
    }

    /// Asserts that the executor "abc" of `executor_registration` is registered.
    async fn assert_registered(
        state: &SchedulerState<LogicalPlanNode, PhysicalPlanNode>,
    ) {
        let stored_executor = state
            .executor_manager
            .get_executor_metadata("abc")
            .await
            .expect("getting executor");

        assert_eq!(stored_executor.grpc_port, 0);
        assert_eq!(stored_executor.port, 0);
        assert_eq!(stored_executor.specification.vcores, 2);
        assert_eq!(stored_executor.host, "http://localhost:8080".to_owned());
    }

    #[tokio::test]
    async fn register_rejects_protocol_mismatch() -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;
        // Version 0 is what an old executor without the field defaults to;
        // the scheduler must reject it.
        let request = Request::new(RegisterExecutorParams {
            metadata: Some(executor_registration("abc", 0)),
        });

        let status = scheduler
            .register_executor(request)
            .await
            .expect_err("register with mismatched version should be rejected");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(
            status.message().contains("protocol version mismatch"),
            "unexpected message: {}",
            status.message()
        );
        Ok(())
    }

    #[tokio::test]
    async fn heartbeat_rejects_protocol_mismatch() -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;
        let meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION + 1);
        let request = Request::new(HeartBeatParams {
            executor_id: meta.id.clone(),
            metrics: vec![],
            status: Some(ExecutorStatus {
                status: Some(executor_status::Status::Active("".to_string())),
            }),
            metadata: Some(meta),
        });
        let status = scheduler
            .heart_beat_from_executor(request)
            .await
            .expect_err("heartbeat with mismatched version should be rejected");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(status.message().contains("protocol version mismatch"));
        Ok(())
    }

    #[tokio::test]
    async fn heartbeat_rejects_missing_metadata() -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;
        let request = Request::new(HeartBeatParams {
            executor_id: "abc".to_owned(),
            metrics: vec![],
            status: Some(ExecutorStatus {
                status: Some(executor_status::Status::Active("".to_string())),
            }),
            metadata: None,
        });
        let status = scheduler
            .heart_beat_from_executor(request)
            .await
            .expect_err("heartbeat with no metadata should be rejected");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(status.message().contains("missing registration metadata"));
        Ok(())
    }

    #[tokio::test]
    async fn poll_work_rejects_protocol_mismatch() -> Result<(), BallistaError> {
        let config = SchedulerConfig {
            scheduling_policy: ballista_core::config::TaskSchedulingPolicy::PullStaged,
            ..Default::default()
        };
        let scheduler = test_scheduler_server(test_cluster_context(), config).await?;

        let request = Request::new(PollWorkParams {
            metadata: Some(executor_registration("abc", 0)),
            num_free_vcores: 0,
            task_status: vec![],
        });
        let status = scheduler
            .poll_work(request)
            .await
            .expect_err("poll_work with mismatched version should be rejected");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        Ok(())
    }

    #[tokio::test]
    #[ignore]
    async fn test_expired_executor() -> Result<(), BallistaError> {
        let cluster = test_cluster_context();

        let config = SchedulerConfig::default();
        let scheduler = test_scheduler_server(cluster.clone(), config).await?;

        let exec_meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION);

        let request: Request<RegisterExecutorParams> =
            Request::new(RegisterExecutorParams {
                metadata: Some(exec_meta.clone()),
            });
        let response = scheduler
            .register_executor(request)
            .await
            .expect("Received error response")
            .into_inner();

        // registration should success
        assert!(response.success);

        let state = scheduler.state.clone();
        // executor should be registered
        assert_registered(&state).await;

        // heartbeat from the executor
        let request: Request<HeartBeatParams> = Request::new(HeartBeatParams {
            executor_id: "abc".to_owned(),
            metrics: vec![],
            status: Some(ExecutorStatus {
                status: Some(executor_status::Status::Active("".to_string())),
            }),
            metadata: Some(exec_meta.clone()),
        });

        let _response = scheduler
            .heart_beat_from_executor(request)
            .await
            .expect("Received error response")
            .into_inner();

        let active_executors = state.executor_manager.get_alive_executors();
        assert_eq!(active_executors.len(), 1);

        let expired_executors = state.executor_manager.get_expired_executors();
        assert!(expired_executors.is_empty());

        // simulate the heartbeat timeout
        tokio::time::sleep(Duration::from_secs(
            scheduler.config.executor_timeout_seconds,
        ))
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;

        // executor should be marked to dead
        assert!(state.executor_manager.is_dead_executor("abc"));

        let active_executors = state.executor_manager.get_alive_executors();
        assert!(active_executors.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn advertised_flight_endpoint_reflects_config() {
        let server = |config: SchedulerConfig| {
            test_scheduler_server_uninit(test_cluster_context(), config)
        };

        assert_eq!(
            server(SchedulerConfig::default()).advertised_flight_endpoint(),
            None,
            "nothing is advertised by default"
        );

        let cfg = SchedulerConfig::default()
            .with_advertise_flight_endpoint(Some("lb.example.com:50055".into()));
        assert_eq!(
            server(cfg).advertised_flight_endpoint().as_deref(),
            Some("lb.example.com:50055"),
            "an advertised endpoint is passed on to clients"
        );

        let cfg = SchedulerConfig {
            advertise_flight_endpoint: Some(String::new()),
            ..Default::default()
        };
        assert_eq!(
            server(cfg).advertised_flight_endpoint(),
            None,
            "an empty endpoint is not advertised"
        );
    }

    type PushStream = <SchedulerServer<LogicalPlanNode, PhysicalPlanNode> as SchedulerGrpc>::ExecuteQueryPushStream;

    /// Bytes that don't decode as a plan. A submission carrying them fails in
    /// plan parsing, unless the version check rejects it first.
    const UNPARSEABLE_PLAN: [u8; 4] = [0xFF; 4];

    async fn test_scheduler()
    -> Result<SchedulerServer<LogicalPlanNode, PhysicalPlanNode>, BallistaError> {
        let scheduler =
            test_scheduler_server(test_cluster_context(), SchedulerConfig::default())
                .await?;
        Ok(scheduler)
    }

    /// `SELECT 1`, encoded the way a client submits a logical plan.
    async fn select_one() -> Vec<u8> {
        let plan = SessionContext::new()
            .sql("SELECT 1")
            .await
            .unwrap()
            .into_unoptimized_plan();
        let mut buf = vec![];
        LogicalPlanNode::try_from_logical_plan(&plan, &DefaultLogicalExtensionCodec {})
            .unwrap()
            .try_encode(&mut buf)
            .unwrap();
        buf
    }

    /// A job submission for `plan` from a client reporting `client_version`.
    fn job_submission(
        plan: Vec<u8>,
        client_version: &str,
    ) -> Request<ExecuteQueryParams> {
        let mut request = Request::new(ExecuteQueryParams {
            query: Some(Query::LogicalPlan(plan)),
            settings: vec![],
            session_id: uuid::Uuid::new_v4().to_string(),
            operation_id: uuid::Uuid::now_v7().to_string(),
        });
        request
            .metadata_mut()
            .insert("ballista-version", client_version.parse().unwrap());
        request
    }

    fn reported_version<T>(response: &Response<T>) -> Option<&str> {
        response
            .metadata()
            .get("ballista-version")
            .and_then(|v| v.to_str().ok())
    }

    #[tokio::test]
    async fn execute_query_is_unavailable_while_the_scheduler_drains()
    -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;
        scheduler.start_draining();

        let request = job_submission(select_one().await, BALLISTA_VERSION);
        let status = scheduler.execute_query(request).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            status.message().contains("shutting down"),
            "{}",
            status.message()
        );
        Ok(())
    }

    #[tokio::test]
    async fn execute_query_rejects_client_with_different_major_version()
    -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;

        let request = job_submission(UNPARSEABLE_PLAN.to_vec(), "1.0.0");
        let status = scheduler.execute_query(request).await.unwrap_err();

        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(
            status.message().contains("client 1.0.0"),
            "{}",
            status.message()
        );
        Ok(())
    }

    #[tokio::test]
    async fn execute_query_push_rejects_client_with_different_major_version()
    -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;

        let request = job_submission(UNPARSEABLE_PLAN.to_vec(), "1.0.0");
        let Err(status) = scheduler.execute_query_push(request).await else {
            panic!("a client with a different major version should be rejected");
        };

        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(
            status.message().contains("client 1.0.0"),
            "{}",
            status.message()
        );
        Ok(())
    }

    #[tokio::test]
    async fn execute_query_reports_scheduler_version() -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;

        let request = job_submission(select_one().await, BALLISTA_VERSION);
        let response = scheduler.execute_query(request).await?;

        assert_eq!(reported_version(&response), Some(BALLISTA_VERSION));
        assert!(matches!(
            response.into_inner().result,
            Some(execute_query_result::Result::Success(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn execute_query_reports_scheduler_version_when_plan_fails_to_parse()
    -> Result<(), BallistaError> {
        // The client checks the version before it looks at the result.
        let scheduler = test_scheduler().await?;

        let request = job_submission(UNPARSEABLE_PLAN.to_vec(), BALLISTA_VERSION);
        let response = scheduler.execute_query(request).await?;

        assert_eq!(reported_version(&response), Some(BALLISTA_VERSION));
        assert!(matches!(
            response.into_inner().result,
            Some(execute_query_result::Result::Failure(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn execute_query_push_reports_scheduler_version() -> Result<(), BallistaError> {
        let scheduler = test_scheduler().await?;

        let request = job_submission(select_one().await, BALLISTA_VERSION);
        let Ok(response) = scheduler.execute_query_push(request).await else {
            panic!("a client with the same version should be accepted");
        };

        assert_eq!(reported_version(&response), Some(BALLISTA_VERSION));
        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "substrait")]
    async fn test_substrait_compatibility() -> Result<(), BallistaError> {
        let cluster = test_cluster_context();

        let config = SchedulerConfig::default();
        let scheduler = test_scheduler_server(cluster.clone(), config).await?;

        let exec_meta = executor_registration("abc", BALLISTA_PROTOCOL_VERSION);

        let request: Request<RegisterExecutorParams> =
            Request::new(RegisterExecutorParams {
                metadata: Some(exec_meta.clone()),
            });
        let response = scheduler
            .register_executor(request)
            .await
            .expect("Received error response")
            .into_inner();

        // registration should success
        assert!(response.success);

        let state = scheduler.state.clone();
        // executor should be registered
        assert_registered(&state).await;

        // Context strictly used for values-based query serialization to avoid
        // needing to register tables and keep them in sync with the scheduler instance.
        // We only truly desire to test proper reception of a Substrait plan, not explicit
        // SubstraitPlan -> LogicalPlan conversions.
        let config = SessionConfig::new();
        let ctx = SessionContext::new_with_config(config);
        let serialized_substrait_plan = serialize_bytes(
            "SELECT a, b, ABS(a) + ABS(b) FROM (VALUES (1, 2), (3, 4)) AS t(a, b)",
            &ctx,
        )
        .await?;

        let mut execute_query_request = Request::new(ExecuteQueryParams {
            session_id: uuid::Uuid::new_v4().to_string(),
            settings: vec![],
            operation_id: uuid::Uuid::now_v7().to_string(),
            query: Some(Query::SubstraitPlan(serialized_substrait_plan)),
        });
        insert_version_header(execute_query_request.metadata_mut());
        let response = scheduler.execute_query(execute_query_request).await?;
        response
            .into_inner()
            .result
            .expect("Received error response");

        Ok(())
    }

    /// A scheduler with no executors of its own, and the collector that
    /// records which jobs it cancels.
    async fn scheduler_with_metrics() -> Result<
        (
            SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
            TestMetricsCollector,
        ),
        BallistaError,
    > {
        let metrics = TestMetricsCollector::default();
        let mut scheduler = SchedulerServer::new(
            "localhost:50050".to_owned(),
            test_cluster_context(),
            BallistaCodec::default(),
            // Pull-staged, so that a test can act as the executor.
            Arc::new(SchedulerConfig::default().with_scheduler_policy(
                ballista_core::config::TaskSchedulingPolicy::PullStaged,
            )),
            Arc::new(metrics.clone()),
        );
        scheduler.init().await?;
        Ok((scheduler, metrics))
    }

    /// Submits `SELECT 1` in push mode, returning the job's status stream and
    /// its id.
    async fn submit_push(
        scheduler: &SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
    ) -> Result<(PushStream, JobId), BallistaError> {
        let request = job_submission(select_one().await, BALLISTA_VERSION);
        let stream = scheduler
            .execute_query_push(request)
            .await
            .unwrap()
            .into_inner();
        // The job is queued by the event loop, which may not have run yet.
        for _ in 0..100 {
            if let Some(job) = scheduler.state.task_manager.get_all_jobs().await?.pop() {
                return Ok((stream, job.job_id));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the job was never queued")
    }

    async fn job_status(
        scheduler: &SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
        job_id: &JobId,
    ) -> Option<job_status::Status> {
        scheduler
            .state
            .task_manager
            .get_job_status(job_id)
            .await
            .unwrap()
            .and_then(|job| job.status)
    }

    async fn await_cancelled(
        scheduler: &SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
        job_id: &JobId,
    ) {
        for _ in 0..200 {
            if let Some(job_status::Status::Failed(failed)) =
                job_status(scheduler, job_id).await
            {
                assert_eq!(failed.error, "Cancelled");
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "job {job_id} was not cancelled, it is {:?}",
            job_status(scheduler, job_id).await
        )
    }

    /// Acts as a polling executor that succeeds every task, until the job is
    /// successful.
    async fn run_to_success(
        scheduler: &SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
        job_id: &JobId,
    ) {
        let mut task_status = vec![];
        for _ in 0..200 {
            if matches!(
                job_status(scheduler, job_id).await,
                Some(job_status::Status::Successful(_))
            ) {
                return;
            }
            let tasks = scheduler
                .poll_work(Request::new(PollWorkParams {
                    metadata: Some(executor_registration(
                        "abc",
                        BALLISTA_PROTOCOL_VERSION,
                    )),
                    num_free_vcores: 1,
                    task_status: std::mem::take(&mut task_status),
                }))
                .await
                .unwrap()
                .into_inner()
                .tasks;
            task_status = tasks
                .iter()
                .map(|task| {
                    successful_task_status(
                        &task.job_id,
                        task.stage_id,
                        task.stage_attempt_num,
                        task.task_id,
                        "abc",
                        1,
                        1,
                    )
                })
                .collect();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("job {job_id} did not succeed")
    }

    #[tokio::test]
    async fn execute_query_push_cancels_job_when_client_drops_stream()
    -> Result<(), BallistaError> {
        let (scheduler, metrics) = scheduler_with_metrics().await?;
        let (stream, job_id) = submit_push(&scheduler).await?;

        drop(stream);

        await_cancelled(&scheduler, &job_id).await;
        assert_event("client gone", &job_id, &metrics, MetricEventKind::Cancelled);
        Ok(())
    }

    #[tokio::test]
    async fn execute_query_push_does_not_cancel_a_completed_job()
    -> Result<(), BallistaError> {
        let (scheduler, metrics) = scheduler_with_metrics().await?;
        // One client reads its stream to the end, the other never reads.
        let (mut read, read_id) = submit_push(&scheduler).await?;
        run_to_success(&scheduler, &read_id).await;
        let mut last = None;
        while let Some(update) = tokio::time::timeout(Duration::from_secs(5), read.next())
            .await
            .expect("the stream ends once the job has finished")
        {
            last = update.unwrap().status.and_then(|job| job.status);
        }
        assert!(matches!(last, Some(job_status::Status::Successful(_))));

        let request = job_submission(select_one().await, BALLISTA_VERSION);
        let unread = scheduler.execute_query_push(request).await.unwrap();
        let mut unread_id = None;
        for _ in 0..100 {
            unread_id = scheduler
                .state
                .task_manager
                .get_all_jobs()
                .await?
                .into_iter()
                .map(|job| job.job_id)
                .find(|id| *id != read_id);
            if unread_id.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let unread_id = unread_id.expect("the job was never queued");
        run_to_success(&scheduler, &unread_id).await;

        drop(read);
        drop(unread);
        // Longer than the scheduler waits before it cancels.
        tokio::time::sleep(Duration::from_secs(7)).await;

        for job_id in [&read_id, &unread_id] {
            assert_no_event("completed", job_id, &metrics, MetricEventKind::Cancelled);
            assert!(matches!(
                job_status(&scheduler, job_id).await,
                Some(job_status::Status::Successful(_))
            ));
        }
        Ok(())
    }

    /// A pipelined client can drop the stream as soon as it has read every
    /// result, just before the scheduler hears that the last task succeeded.
    #[tokio::test]
    async fn execute_query_push_lets_a_job_that_is_just_finishing_succeed()
    -> Result<(), BallistaError> {
        let (scheduler, metrics) = scheduler_with_metrics().await?;
        let (stream, job_id) = submit_push(&scheduler).await?;

        drop(stream);
        tokio::time::sleep(Duration::from_millis(500)).await;
        run_to_success(&scheduler, &job_id).await;

        assert_no_event("finishing", &job_id, &metrics, MetricEventKind::Cancelled);
        Ok(())
    }

    /// A cancel is lost on a job that is still being planned, which would then
    /// run with nobody waiting for it.
    #[tokio::test]
    async fn abandoned_job_is_cancelled_once_it_is_planned() -> Result<(), BallistaError>
    {
        let (scheduler, metrics) = scheduler_with_metrics().await?;
        let job_id: JobId = "slow-to-plan".to_owned().into();
        let task_manager = &scheduler.state.task_manager;
        task_manager.queue_job(&job_id, "", 0)?;

        let watcher = tokio::spawn(super::cancel_abandoned_job(
            scheduler.clone(),
            job_id.clone(),
        ));
        // Longer than the scheduler waits before it cancels.
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert!(!watcher.is_finished(), "gave up on a queued job");
        assert_no_event("queued", &job_id, &metrics, MetricEventKind::Cancelled);

        let ctx = Arc::new(SessionContext::new());
        let plan = ctx.sql("SELECT 1").await.unwrap().into_unoptimized_plan();
        task_manager
            .submit_plan(&job_id, "", ctx, &SubmitPlan::Logical(plan), 0, None)
            .await?;

        await_cancelled(&scheduler, &job_id).await;
        tokio::time::timeout(Duration::from_secs(5), watcher)
            .await
            .expect("the watcher ends once the job has")
            .unwrap();
        Ok(())
    }

    /// The watcher must not ask again while its cancel is still waiting in the
    /// event loop, or one job is counted as cancelled several times.
    #[tokio::test]
    async fn abandoned_job_is_cancelled_only_once_by_a_busy_scheduler()
    -> Result<(), BallistaError> {
        let (scheduler, metrics) = scheduler_with_metrics().await?;
        let task_manager = &scheduler.state.task_manager;
        let abandoned: JobId = "abandoned".to_owned().into();
        let other: JobId = "other".to_owned().into();
        for job_id in [&abandoned, &other] {
            let ctx = Arc::new(SessionContext::new());
            let plan = ctx.sql("SELECT 1").await.unwrap().into_unoptimized_plan();
            task_manager.queue_job(job_id, "", 0)?;
            task_manager
                .submit_plan(job_id, "", ctx, &SubmitPlan::Logical(plan), 0, None)
                .await?;
        }

        // The event loop stalls while it cancels `other`.
        let graph = task_manager.get_active_execution_graph(&other).unwrap();
        let stall = graph.read().await;
        scheduler.cancel_job(other.clone()).await?;

        let watcher = tokio::spawn(super::cancel_abandoned_job(
            scheduler.clone(),
            abandoned.clone(),
        ));
        // Longer than the scheduler waits before it cancels.
        tokio::time::sleep(Duration::from_secs(7)).await;
        drop(stall);

        await_cancelled(&scheduler, &abandoned).await;
        tokio::time::timeout(Duration::from_secs(5), watcher)
            .await
            .expect("the watcher ends once the job has")
            .unwrap();
        // Let the event loop drain anything queued behind the first cancel.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let cancels = metrics
            .job_events(&abandoned)
            .iter()
            .filter(|event| matches!(event, MetricEvent::Cancelled(_)))
            .count();
        assert_eq!(cancels, 1);
        Ok(())
    }

    /// Over a real connection, which closes without the client saying anything
    /// about the stream, as when its process is killed.
    #[tokio::test]
    async fn job_is_cancelled_when_the_client_connection_closes()
    -> Result<(), BallistaError> {
        let (scheduler, _) = scheduler_with_metrics().await?;
        let address = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(SchedulerGrpcServer::new(scheduler.clone()))
                .serve(address),
        );
        let request = job_submission(select_one().await, BALLISTA_VERSION);

        // The client has a runtime of its own. Dropping it closes the socket.
        tokio::task::spawn_blocking(move || {
            let client_runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            client_runtime.block_on(async move {
                let url = format!("http://{address}");
                let mut client = loop {
                    match SchedulerGrpcClient::connect(url.clone()).await {
                        Ok(client) => break client,
                        Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                    }
                };
                let stream = client.execute_query_push(request).await.unwrap();
                // Keeps the client from cancelling the stream itself.
                std::mem::forget(stream);
            });
        })
        .await
        .unwrap();

        let mut job_id = None;
        for _ in 0..100 {
            job_id = scheduler
                .state
                .task_manager
                .get_all_jobs()
                .await?
                .pop()
                .map(|job| job.job_id);
            if job_id.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        await_cancelled(&scheduler, &job_id.expect("the job was never queued")).await;
        Ok(())
    }
}
