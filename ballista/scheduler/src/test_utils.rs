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

use ballista_core::error::{BallistaError, Result};
use ballista_core::extension::SessionConfigExt;
use ballista_core::{JobId, JobStatusSubscriber};
use datafusion::catalog::Session;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use crate::config::SchedulerConfig;
use crate::metrics::SchedulerMetricsCollector;
use crate::planner::DefaultDistributedPlanner;
use crate::scheduler_server::{SchedulerServer, timestamp_millis};

use crate::state::executor_manager::ExecutorManager;
use crate::state::task_manager::TaskLauncher;

use ballista_core::serde::protobuf::job_status::Status;
use ballista_core::serde::protobuf::{
    ExecutionError, ExecutorRegistration, FailedTask, FetchPartitionError, JobStatus,
    MultiTaskDefinition, ShuffleWritePartition, SuccessfulTask, TaskId, TaskStatus,
    failed_task, task_status,
};
use ballista_core::serde::scheduler::{
    ExecutorData, ExecutorMetadata, ExecutorOperatingSystemSpecification,
    ExecutorSpecification,
};
use ballista_core::serde::{BallistaCodec, protobuf};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::DataFusionError;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::TaskContext;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::functions_aggregate::{count::count, sum::sum};
use datafusion::logical_expr::{Expr, LogicalPlan, SortExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion::prelude::{CsvReadOptions, JoinType, col};
use datafusion::test_util::scan_empty_with_partitions;

use crate::cluster::{BallistaCluster, CacheState, JobStateEventStream};
use crate::scheduler_server::event::QueryStageSchedulerEvent;

use crate::state::aqe::{AdaptiveExecutionGraph, SchedulerExtensions};
use crate::state::execution_graph::{
    ExecutionGraph, ExecutionStage, StaticExecutionGraph, TaskDescription,
    lowest_ready_stage_id,
};
use crate::state::pipelined_graph::PipelinedExecutionGraph;
use ballista_core::test_utils::tpch::{TPCH_TABLES, tpch_schema};
use ballista_core::utils::{default_config_producer, default_session_builder};
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
use parking_lot::Mutex;
use tokio::sync::mpsc::{Receiver, Sender, channel};

const TEST_SCHEDULER_ENDPOINT: &str = "localhost:50050";

/// Sometimes we need to construct logical plans that will produce errors
/// when we try and create physical plan. A scan using `ExplodingTableProvider`
/// will do the trick: it returns an error or, for planning that fails by
/// panicking rather than by returning an error, panics.
#[derive(Debug)]
pub enum ExplodingTableProvider {
    /// The scan returns an error.
    Error,
    /// The scan panics.
    Panic,
}

#[async_trait::async_trait]
impl TableProvider for ExplodingTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::empty())
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _ctx: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        match self {
            Self::Error => Err(DataFusionError::Plan(
                "ExplodingTableProvider just throws an error!".to_owned(),
            )),
            Self::Panic => panic!("ExplodingTableProvider just panics!"),
        }
    }
}

/// Utility for running some async check multiple times to verify a condition. It will run the check
/// at the specified interval up to a maximum of the specified iterations.
pub async fn await_condition<Fut: Future<Output = Result<bool>>, F: Fn() -> Fut>(
    interval: Duration,
    iterations: usize,
    cond: F,
) -> Result<bool> {
    let mut iteration = 0;

    while iteration < iterations {
        let check = cond().await?;

        if check {
            return Ok(true);
        } else {
            iteration += 1;
            tokio::time::sleep(interval).await;
        }
    }

    Ok(false)
}

/// Creates a test cluster context with in-memory state.
pub fn test_cluster_context() -> BallistaCluster {
    BallistaCluster::new_memory(
        TEST_SCHEDULER_ENDPOINT,
        Arc::new(default_session_builder),
        Arc::new(default_config_producer),
    )
}

/// Creates and initialises a scheduler server on `cluster`, reporting to the
/// default metrics collector.
pub async fn test_scheduler_server(
    cluster: BallistaCluster,
    config: SchedulerConfig,
) -> Result<SchedulerServer<LogicalPlanNode, PhysicalPlanNode>> {
    let mut scheduler = test_scheduler_server_uninit(cluster, config);
    scheduler.init().await?;
    Ok(scheduler)
}

/// Creates a scheduler server on `cluster`, reporting to the default metrics
/// collector, without initialising it.
pub fn test_scheduler_server_uninit(
    cluster: BallistaCluster,
    config: SchedulerConfig,
) -> SchedulerServer<LogicalPlanNode, PhysicalPlanNode> {
    SchedulerServer::new(
        TEST_SCHEDULER_ENDPOINT.to_owned(),
        cluster,
        BallistaCodec::default(),
        Arc::new(config),
        crate::metrics::default_metrics_collector()
            .expect("the default metrics collector"),
    )
}

/// The registration of a two-vcore executor called `id` at
/// `http://localhost:8080` with no ports, whose protocol version is `version`.
pub fn executor_registration(id: &str, version: u32) -> ExecutorRegistration {
    ExecutorRegistration {
        id: id.to_owned(),
        host: Some("http://localhost:8080".to_owned()),
        port: 0,
        grpc_port: 0,
        specification: Some(ExecutorSpecification::default().with_vcores(2).into()),
        os_info: Some(ExecutorOperatingSystemSpecification::default().into()),
        ballista_protocol_version: version,
    }
}

/// Creates a DataFusion session context with TPC-H tables registered from the given path.
pub async fn datafusion_test_context(path: &str) -> Result<SessionContext> {
    let default_shuffle_partitions = 2;
    let config = SessionConfig::new().with_target_partitions(default_shuffle_partitions);
    let ctx = SessionContext::new_with_config(config);
    for &table in TPCH_TABLES {
        let schema = tpch_schema(table);
        let options = CsvReadOptions::new()
            .schema(&schema)
            .delimiter(b'|')
            .has_header(false)
            .file_extension(".tbl");
        let dir = format!("{path}/{table}");
        ctx.register_csv(table, dir, options).await?;
    }
    Ok(ctx)
}

/// Trait for running tasks in tests.
pub trait TaskRunner: Send + Sync + 'static {
    /// Executes tasks and returns their status.
    fn run(&self, executor_id: String, tasks: MultiTaskDefinition) -> Vec<TaskStatus>;
}

/// A task runner that wraps a function.
#[derive(Clone)]
pub struct TaskRunnerFn<F> {
    f: F,
}

impl<F> TaskRunnerFn<F>
where
    F: Fn(String, MultiTaskDefinition) -> Vec<TaskStatus> + Send + Sync + 'static,
{
    /// Creates a new task runner from a function.
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<F> TaskRunner for TaskRunnerFn<F>
where
    F: Fn(String, MultiTaskDefinition) -> Vec<TaskStatus> + Send + Sync + 'static,
{
    fn run(&self, executor_id: String, tasks: MultiTaskDefinition) -> Vec<TaskStatus> {
        (self.f)(executor_id, tasks)
    }
}

/// Returns a default task runner that marks all tasks as successful.
pub fn default_task_runner() -> impl TaskRunner {
    TaskRunnerFn::new(|executor_id: String, task: MultiTaskDefinition| {
        task.task_ids
            .iter()
            .map(|TaskId { task_id, .. }| {
                successful_task_status(
                    &task.job_id,
                    task.stage_id,
                    task.stage_attempt_num,
                    *task_id,
                    &executor_id,
                    1,
                    timestamp_millis(),
                )
            })
            .collect()
    })
}

/// A task runner that fails every task with the failure `failure` makes from
/// the id of the executor that runs it.
pub fn failing_task_runner(
    failure: impl Fn(&str) -> FailedTask + Send + Sync + 'static,
) -> Arc<dyn TaskRunner> {
    Arc::new(TaskRunnerFn::new(
        move |executor_id: String, task: MultiTaskDefinition| {
            failed_statuses(task, failure(&executor_id))
        },
    ))
}

/// The output partitions `0..n` of a task, each with one batch of one row.
fn shuffle_write_partitions(n: usize) -> Vec<ShuffleWritePartition> {
    (0..n)
        .map(|partition_id| ShuffleWritePartition {
            partition_id: partition_id as u64,
            num_batches: 1,
            num_rows: 1,
            num_bytes: 1,
            file_id: None,
            is_sort_shuffle: false,
        })
        .collect()
}

/// The status of a task that succeeded on `executor_id` after writing
/// `partitions` output partitions, with `timestamp` as its launch, start and
/// end time.
pub fn successful_task_status(
    job_id: &str,
    stage_id: u32,
    stage_attempt_num: u32,
    task_id: u32,
    executor_id: &str,
    partitions: usize,
    timestamp: u64,
) -> TaskStatus {
    TaskStatus {
        task_id,
        job_id: job_id.to_owned(),
        stage_id,
        stage_attempt_num,
        launch_time: timestamp,
        start_exec_time: timestamp,
        end_exec_time: timestamp,
        metrics: vec![],
        status: Some(task_status::Status::Successful(SuccessfulTask {
            executor_id: executor_id.to_owned(),
            partitions: shuffle_write_partitions(partitions),
            runtime_stats: vec![],
            task_column_stats: vec![],
            runtime_filters: vec![],
            window_state: vec![],
        })),
    }
}

/// A failure of the task's own execution that is neither retried nor counted
/// towards the failure limit.
pub fn execution_failure(error: &str) -> FailedTask {
    FailedTask {
        error: error.to_owned(),
        retryable: false,
        count_to_failures: false,
        failed_reason: Some(failed_task::FailedReason::ExecutionError(ExecutionError {})),
    }
}

/// A failure to fetch partition `map_partition_id` of stage `map_stage_id`
/// from `executor_id`, which makes the scheduler rerun that map stage.
pub fn fetch_partition_failure(
    executor_id: &str,
    map_stage_id: u32,
    map_partition_id: u32,
) -> FailedTask {
    FailedTask {
        error: "FetchPartitionError".to_owned(),
        retryable: false,
        count_to_failures: false,
        failed_reason: Some(failed_task::FailedReason::FetchPartitionError(
            FetchPartitionError {
                executor_id: executor_id.to_owned(),
                map_stage_id,
                map_partition_id,
            },
        )),
    }
}

/// One failed status carrying `failure` for each task of `task`.
pub fn failed_statuses(
    task: MultiTaskDefinition,
    failure: FailedTask,
) -> Vec<TaskStatus> {
    let timestamp = timestamp_millis();
    task.task_ids
        .iter()
        .map(|TaskId { task_id, .. }| TaskStatus {
            task_id: *task_id,
            job_id: task.job_id.clone(),
            stage_id: task.stage_id,
            stage_attempt_num: task.stage_attempt_num,
            launch_time: timestamp,
            start_exec_time: timestamp,
            end_exec_time: timestamp,
            metrics: vec![],
            status: Some(task_status::Status::Failed(failure.clone())),
        })
        .collect()
}

#[derive(Clone)]
struct VirtualExecutor {
    executor_id: String,
    vcores: usize,
    runner: Arc<dyn TaskRunner>,
}

impl VirtualExecutor {
    pub fn run_tasks(&self, tasks: MultiTaskDefinition) -> Vec<TaskStatus> {
        self.runner.run(self.executor_id.clone(), tasks)
    }
}

/// Launcher which consumes tasks and never sends a status update
#[derive(Default)]
pub struct BlackholeTaskLauncher {}

#[async_trait::async_trait]
impl TaskLauncher for BlackholeTaskLauncher {
    async fn launch_tasks(
        &self,
        _executor: &ExecutorMetadata,
        _tasks: Vec<MultiTaskDefinition>,
        _executor_manager: &ExecutorManager,
    ) -> Result<HashSet<JobId>> {
        Ok(HashSet::new())
    }
}

/// A task launcher that sends tasks to virtual executors for testing.
pub struct VirtualTaskLauncher {
    sender: Sender<(String, Vec<TaskStatus>)>,
    executors: HashMap<String, VirtualExecutor>,
    /// Executors whose launches must fail, as if the process had died between
    /// binding and launch. Shared with the owning [`SchedulerTest`], which adds
    /// to it through [`SchedulerTest::make_launches_fail`].
    unreachable: Arc<Mutex<HashSet<String>>>,
}

#[async_trait::async_trait]
impl TaskLauncher for VirtualTaskLauncher {
    async fn launch_tasks(
        &self,
        executor: &ExecutorMetadata,
        tasks: Vec<MultiTaskDefinition>,
        _executor_manager: &ExecutorManager,
    ) -> Result<HashSet<JobId>> {
        if self.unreachable.lock().contains(&executor.id) {
            return Err(BallistaError::Internal(format!(
                "test: executor {} is unreachable",
                executor.id
            )));
        }

        let virtual_executor = self.executors.get(&executor.id).ok_or_else(|| {
            BallistaError::Internal(format!(
                "No virtual executor with ID {} found",
                executor.id
            ))
        })?;

        let status = tasks
            .into_iter()
            .flat_map(|t| virtual_executor.run_tasks(t))
            .collect();

        self.sender
            .send((executor.id.clone(), status))
            .await
            .map_err(|e| {
                BallistaError::Internal(format!("Error sending task status: {e:?}"))
            })?;
        Ok(HashSet::new())
    }
}

/// Launcher that reports jobs in the batch as rejected via the `failed_jobs`
/// channel, simulating an executor that cannot decode/validate the task (see
/// issue #1908). The RPC itself succeeds; the jobs are failed individually
/// rather than the whole batch.
///
/// By default every job in the batch is rejected. [`RejectingTaskLauncher::only`]
/// rejects the tasks of a single job and lets the others through.
#[derive(Default)]
pub struct RejectingTaskLauncher {
    only: Option<JobId>,
}

impl RejectingTaskLauncher {
    /// Rejects only the tasks of `job_id`.
    pub fn only(job_id: JobId) -> Self {
        Self { only: Some(job_id) }
    }
}

#[async_trait::async_trait]
impl TaskLauncher for RejectingTaskLauncher {
    async fn launch_tasks(
        &self,
        _executor: &ExecutorMetadata,
        tasks: Vec<MultiTaskDefinition>,
        _executor_manager: &ExecutorManager,
    ) -> Result<HashSet<JobId>> {
        Ok(tasks
            .iter()
            .map(|t| JobId::from(t.job_id.clone()))
            .filter(|job_id| self.only.as_ref().is_none_or(|only| only == job_id))
            .collect())
    }
}

/// Test harness for scheduler integration tests.
pub struct SchedulerTest {
    scheduler: SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
    session_config: SessionConfig,
    status_receiver: Option<Receiver<(String, Vec<TaskStatus>)>>,
    unreachable_executors: Arc<Mutex<HashSet<String>>>,
}

/// Registers an executor with `vcores` free vcores, host `""` and no ports.
pub(crate) async fn register_virtual_executor(
    executor_manager: &ExecutorManager,
    executor_id: String,
    vcores: u32,
) -> Result<()> {
    let metadata = ExecutorMetadata {
        id: executor_id.clone(),
        host: String::default(),
        port: 0,
        grpc_port: 0,
        specification: ExecutorSpecification::default().with_vcores(vcores),
        os_info: ExecutorOperatingSystemSpecification::default(),
    };
    let executor_data = ExecutorData {
        executor_id,
        total_vcores: vcores,
        available_vcores: vcores,
    };
    executor_manager
        .register_executor(metadata, executor_data)
        .await
}

/// A Ballista session configuration with `target_partitions` partitions that
/// plans with the static planner. Tests that assert the stage and partition
/// layout of the static planner use it rather than follow the default.
pub fn static_session_config(target_partitions: usize) -> SessionConfig {
    SessionConfig::new_with_ballista()
        .with_target_partitions(target_partitions)
        .with_ballista_adaptive_query_planner(false)
}

impl SchedulerTest {
    /// Creates a new scheduler test harness with the specified configuration.
    pub async fn new(
        config: SchedulerConfig,
        metrics_collector: Arc<dyn SchedulerMetricsCollector>,
        num_executors: usize,
        vcores_per_executor: usize,
        runner: Option<Arc<dyn TaskRunner>>,
    ) -> Result<Self> {
        Self::build(
            config,
            metrics_collector,
            num_executors,
            vcores_per_executor,
            runner,
            None,
        )
        .await
    }

    /// Like [`SchedulerTest::new`] but injects a custom [`TaskLauncher`]. The
    /// launcher does not report task statuses back, so
    /// [`SchedulerTest::tick`] has nothing to receive.
    pub async fn new_with_launcher(
        config: SchedulerConfig,
        metrics_collector: Arc<dyn SchedulerMetricsCollector>,
        num_executors: usize,
        task_slots_per_executor: usize,
        runner: Option<Arc<dyn TaskRunner>>,
        launcher: Arc<dyn TaskLauncher>,
    ) -> Result<Self> {
        Self::build(
            config,
            metrics_collector,
            num_executors,
            task_slots_per_executor,
            runner,
            Some(launcher),
        )
        .await
    }

    async fn build(
        config: SchedulerConfig,
        metrics_collector: Arc<dyn SchedulerMetricsCollector>,
        num_executors: usize,
        vcores_per_executor: usize,
        runner: Option<Arc<dyn TaskRunner>>,
        launcher: Option<Arc<dyn TaskLauncher>>,
    ) -> Result<Self> {
        let cluster = BallistaCluster::new_from_config(&config).await?;

        // These tests assert the static planner's stage and partition layout,
        // so pin it rather than follow the (now adaptive) default. AQE has its
        // own coverage in the TPC-DS suite.
        let session_config = if num_executors > 0 && vcores_per_executor > 0 {
            static_session_config(num_executors * vcores_per_executor)
        } else {
            SessionConfig::new_with_ballista().with_ballista_adaptive_query_planner(false)
        };

        let runner = runner.unwrap_or_else(|| Arc::new(default_task_runner()));

        let executors: HashMap<String, VirtualExecutor> = (0..num_executors)
            .map(|i| {
                let id = format!("virtual-executor-{i}");
                let executor = VirtualExecutor {
                    executor_id: id.clone(),
                    vcores: vcores_per_executor,
                    runner: runner.clone(),
                };
                (id, executor)
            })
            .collect();

        let (status_sender, status_receiver) = channel(1000);

        let unreachable_executors: Arc<Mutex<HashSet<String>>> = Arc::default();

        let launcher = launcher.unwrap_or_else(|| {
            Arc::new(VirtualTaskLauncher {
                sender: status_sender,
                executors: executors.clone(),
                unreachable: unreachable_executors.clone(),
            })
        });

        let mut scheduler: SchedulerServer<LogicalPlanNode, PhysicalPlanNode> =
            SchedulerServer::new_with_task_launcher(
                TEST_SCHEDULER_ENDPOINT.to_owned(),
                cluster,
                BallistaCodec::default(),
                Arc::new(config),
                metrics_collector,
                launcher,
            );
        scheduler.init().await?;

        for (executor_id, VirtualExecutor { vcores, .. }) in executors {
            register_virtual_executor(
                &scheduler.state.executor_manager,
                executor_id,
                vcores as u32,
            )
            .await?;
        }

        Ok(Self {
            scheduler,
            session_config,
            status_receiver: Some(status_receiver),
            unreachable_executors,
        })
    }

    /// Switches the session's adaptive query planner on or off. The harness pins
    /// it off; tests of behaviour that must hold under the default planner turn
    /// it back on.
    pub fn set_adaptive_planner(&mut self, enabled: bool) {
        self.session_config = self
            .session_config
            .clone()
            .with_ballista_adaptive_query_planner(enabled);
    }

    /// Whether `job`'s execution graph is active, which is when the
    /// scheduler's event handlers (for example, on executor loss) see it. A
    /// job's status turns `Running` just before this.
    pub fn is_active(&self, job_id: &JobId) -> bool {
        self.scheduler
            .state
            .task_manager
            .get_active_execution_graph(job_id)
            .is_some()
    }

    /// Whether `job`'s pipelined graph is placed: its tasks are bound, so it
    /// no longer waits for executors or for lost cache data.
    pub async fn is_pipelined_placed(&self, job_id: &JobId) -> bool {
        match self
            .scheduler
            .state
            .task_manager
            .get_active_execution_graph(job_id)
        {
            Some(graph) => graph
                .read()
                .await
                .as_pipelined()
                .is_some_and(|pipelined| !pipelined.awaits_placement()),
            None => false,
        }
    }

    /// Returns the scheduler's cache registry.
    pub fn cache_state(&self) -> Arc<dyn CacheState> {
        self.scheduler.state.cache_state.clone()
    }

    /// Returns the number of pending jobs.
    pub fn pending_job_number(&self) -> usize {
        self.scheduler.pending_job_number()
    }

    /// Sets a session option for the jobs submitted from now on.
    pub fn set_session_option(&mut self, key: &str, value: &str) -> Result<()> {
        self.session_config.options_mut().set(key, value)?;
        Ok(())
    }

    /// Free vcores, summed over the alive executors.
    pub async fn free_vcores(&self) -> Result<u32> {
        let (_, available) = self
            .scheduler
            .state
            .executor_manager
            .placement_candidates()
            .await?;
        Ok(available.iter().map(|a| a.vcores).sum())
    }

    /// Waits for up to five seconds until the free vcores satisfy `pred`, and
    /// returns whether they did.
    pub async fn await_free_vcores(&self, pred: impl Fn(u32) -> bool) -> Result<bool> {
        await_condition(Duration::from_millis(20), 250, || async {
            Ok(pred(self.free_vcores().await?))
        })
        .await
    }

    /// Waits for up to five seconds until the status of `job_id` satisfies
    /// `pred`, and returns whether it did.
    pub async fn await_job_status(
        &self,
        job_id: &JobId,
        pred: impl Fn(&Status) -> bool,
    ) -> Result<bool> {
        await_condition(Duration::from_millis(20), 250, || async {
            Ok(self
                .job_status(job_id)
                .await?
                .and_then(|job| job.status)
                .is_some_and(|status| pred(&status)))
        })
        .await
    }

    /// Returns the number of running jobs.
    pub fn running_job_number(&self) -> usize {
        self.scheduler.running_job_number()
    }

    /// Returns the number of jobs being submitted, pending or running.
    pub fn active_job_number(&self) -> usize {
        self.scheduler.active_job_number()
    }

    /// Returns job state events from the underlying scheduler.
    pub async fn job_state_events(&self) -> Result<JobStateEventStream> {
        self.scheduler.job_state_events().await
    }

    /// Returns the session context for tests.
    pub async fn ctx(&self) -> Result<Arc<SessionContext>> {
        self.scheduler
            .state
            .session_manager
            .create_or_update_session("session_id", &self.session_config)
            .await
    }

    /// Submits a job and returns its ID.
    pub async fn submit(&mut self, job_name: &str, plan: &LogicalPlan) -> Result<JobId> {
        println!("{:?}", self.session_config);
        let ctx = self.ctx().await?;

        let job_id = self.scheduler.submit_job(job_name, ctx, plan, None).await?;

        Ok(job_id)
    }

    /// Posts a scheduler event to the event loop.
    pub async fn post_scheduler_event(
        &self,
        event: QueryStageSchedulerEvent,
    ) -> Result<()> {
        self.scheduler
            .query_stage_event_loop
            .get_sender()?
            .post_event(event)
            .await
    }

    /// Processes the next task status update.
    pub async fn tick(&mut self) -> Result<()> {
        if let Some(receiver) = self.status_receiver.as_mut() {
            if let Some((executor_id, status)) = receiver.recv().await {
                self.scheduler
                    .update_task_status(&executor_id, status)
                    .await?;
            } else {
                return Err(BallistaError::Internal("Task sender dropped".to_owned()));
            }
        } else {
            return Err(BallistaError::Internal(
                "Status receiver was None".to_owned(),
            ));
        }

        Ok(())
    }

    /// Cancels a job by ID.
    pub async fn cancel(&self, job_id: &JobId) -> Result<()> {
        self.scheduler
            .query_stage_event_loop
            .get_sender()?
            .post_event(QueryStageSchedulerEvent::JobCancel(job_id.to_owned()))
            .await
    }

    /// Removes `session_id`, as a client's `RemoveSession` call does.
    pub async fn remove_session(&self, session_id: &str) -> Result<()> {
        self.scheduler.remove_session_and_caches(session_id).await
    }

    /// Simulates the loss of an executor. This mirrors the reaper's
    /// `remove_executor` path without waiting out the heartbeat timeout.
    pub async fn lose_executor(&self, executor_id: &str) -> Result<()> {
        self.scheduler
            .state
            .remove_executor(
                executor_id,
                Some("test: executor lost".to_owned()),
                &self.scheduler.query_stage_event_loop.get_sender()?,
            )
            .await;
        Ok(())
    }

    /// Registers `executor_id` again with `vcores` free vcores, as an executor
    /// removed while still alive does on its next heartbeat.
    pub async fn register_executor(&self, executor_id: &str, vcores: u32) -> Result<()> {
        register_virtual_executor(
            &self.scheduler.state.executor_manager,
            executor_id.to_owned(),
            vcores,
        )
        .await
    }

    /// Makes every subsequent task launch onto `executor_id` fail, as if the
    /// process had died after its tasks were bound to it. The scheduler then
    /// discovers the loss through the failing launch rather than through
    /// heartbeat expiry.
    pub fn make_launches_fail(&self, executor_id: &str) {
        self.unreachable_executors
            .lock()
            .insert(executor_id.to_owned());
    }

    /// Returns the current status of a job, if known.
    pub async fn job_status(&self, job_id: &JobId) -> Result<Option<JobStatus>> {
        self.scheduler
            .state
            .task_manager
            .get_job_status(job_id)
            .await
    }

    /// Submits a job and waits for it to finish. Returns job status and job_id.
    ///
    /// The first call hands the task status updates over to a background task
    /// that applies them to the scheduler, so later calls on the same harness
    /// run further jobs. [`SchedulerTest::tick`] cannot be used on a harness
    /// that has been run.
    pub async fn run(
        &mut self,
        job_name: &str,
        plan: &LogicalPlan,
    ) -> Result<(JobStatus, JobId)> {
        self.run_with_subscriber(job_name, plan, None).await
    }

    /// Returns job status and job_id, with provided subscriber
    pub async fn run_with_subscriber(
        &mut self,
        job_name: &str,
        plan: &LogicalPlan,
        subscriber: Option<JobStatusSubscriber>,
    ) -> Result<(JobStatus, JobId)> {
        let ctx = self.ctx().await?;

        let job_id = self
            .scheduler
            .submit_job(job_name, ctx, plan, subscriber)
            .await?;

        if let Some(mut receiver) = self.status_receiver.take() {
            let scheduler_clone = self.scheduler.clone();
            tokio::spawn(async move {
                while let Some((executor_id, status)) = receiver.recv().await {
                    scheduler_clone
                        .update_task_status(&executor_id, status)
                        .await
                        .unwrap();
                }
            });
        }

        let final_status: Result<JobStatus> = loop {
            let status = self
                .scheduler
                .state
                .task_manager
                .get_job_status(&job_id)
                .await?;

            if let Some(JobStatus {
                status: Some(Status::Failed(_) | Status::Successful(_)),
                ..
            }) = status.as_ref()
            {
                break Ok(status.unwrap());
            }

            tokio::time::sleep(Duration::from_millis(100)).await
        };

        final_status.map(|s| (s, job_id))
    }
}

/// Events recorded by the test metrics collector.
#[derive(Clone)]
pub enum MetricEvent {
    /// Job submitted event (job_id, queued_at, submitted_at).
    Submitted(JobId, u64, u64),
    /// Job completed event (job_id, queued_at, completed_at).
    Completed(JobId, u64, u64),
    /// Job cancelled event (job_id).
    Cancelled(JobId),
    /// Job failed event (job_id, queued_at, failed_at).
    Failed(JobId, u64, u64),
}

impl MetricEvent {
    /// Returns the job ID associated with this event.
    pub fn job_id(&self) -> &JobId {
        match self {
            MetricEvent::Submitted(job, _, _) => job,
            MetricEvent::Completed(job, _, _) => job,
            MetricEvent::Cancelled(job) => job,
            MetricEvent::Failed(job, _, _) => job,
        }
    }
}

/// A metrics collector that stores events for test assertions.
#[derive(Default, Clone)]
pub struct TestMetricsCollector {
    /// Collected metric events.
    pub events: Arc<Mutex<Vec<MetricEvent>>>,
}

impl TestMetricsCollector {
    /// Returns all events for the given job ID.
    pub fn job_events(&self, job_id: &JobId) -> Vec<MetricEvent> {
        let guard = self.events.lock();

        guard
            .iter()
            .filter_map(|event| {
                if event.job_id() == job_id {
                    Some(event.clone())
                } else {
                    None
                }
            })
            .collect()
    }
}

impl SchedulerMetricsCollector for TestMetricsCollector {
    fn record_submitted(&self, job_id: &JobId, queued_at: u64, submitted_at: u64) {
        let mut guard = self.events.lock();
        guard.push(MetricEvent::Submitted(
            job_id.to_owned(),
            queued_at,
            submitted_at,
        ));
    }

    fn record_completed(&self, job_id: &JobId, queued_at: u64, completed_at: u64) {
        let mut guard = self.events.lock();
        guard.push(MetricEvent::Completed(
            job_id.to_owned(),
            queued_at,
            completed_at,
        ));
    }

    fn record_failed(&self, job_id: &JobId, queued_at: u64, failed_at: u64) {
        let mut guard = self.events.lock();
        guard.push(MetricEvent::Failed(job_id.to_owned(), queued_at, failed_at));
    }

    fn record_cancelled(&self, job_id: &JobId) {
        let mut guard = self.events.lock();
        guard.push(MetricEvent::Cancelled(job_id.to_owned()));
    }

    fn set_pending_tasks_queue_size(&self, _value: u64) {}

    fn gather_metrics(&self) -> Result<Option<(Vec<u8>, String)>> {
        Ok(None)
    }
}

/// The kind of a [`MetricEvent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricEventKind {
    /// A job was submitted.
    Submitted,
    /// A job completed.
    Completed,
    /// A job was cancelled.
    Cancelled,
    /// A job failed.
    Failed,
}

impl MetricEvent {
    /// Returns the kind of this event.
    pub fn kind(&self) -> MetricEventKind {
        match self {
            MetricEvent::Submitted(..) => MetricEventKind::Submitted,
            MetricEvent::Completed(..) => MetricEventKind::Completed,
            MetricEvent::Cancelled(..) => MetricEventKind::Cancelled,
            MetricEvent::Failed(..) => MetricEventKind::Failed,
        }
    }
}

/// Asserts that an event of `kind` was recorded for the job. `case` names the
/// scenario in the failure message.
pub fn assert_event(
    case: &str,
    job_id: &JobId,
    collector: &TestMetricsCollector,
    kind: MetricEventKind,
) {
    let found = collector
        .job_events(job_id)
        .iter()
        .any(|ev| ev.kind() == kind);

    assert!(found, "{case}: expected a {kind:?} event for job {job_id}");
}

/// Asserts that no event of `kind` was recorded for the job. `case` names the
/// scenario in the failure message.
pub fn assert_no_event(
    case: &str,
    job_id: &JobId,
    collector: &TestMetricsCollector,
    kind: MetricEventKind,
) {
    let found = collector
        .job_events(job_id)
        .iter()
        .any(|ev| ev.kind() == kind);

    assert!(
        !found,
        "{case}: expected no {kind:?} event for job {job_id}"
    );
}

/// Asserts that the job failed. `case` names the scenario in the failure
/// message.
pub fn assert_job_failed(case: &str, status: &JobStatus) {
    assert!(
        matches!(status.status, Some(Status::Failed(_))),
        "{case}: expected job status to be failed but it was {status:?}"
    );
}

/// Asserts that the job succeeded and returns its result. `case` names the
/// scenario in the failure message.
pub fn assert_job_successful<'a>(
    case: &str,
    status: &'a JobStatus,
) -> &'a protobuf::SuccessfulJob {
    match &status.status {
        Some(Status::Successful(successful)) => successful,
        other => panic!("{case}: expected success status but found {other:?}"),
    }
}

/// Drains the statuses delivered to a job subscriber and asserts that they
/// include the job's terminal status and none of the opposite outcome: a
/// successful job when `success` is true, a failed one otherwise. `case` names
/// the scenario in the failure message.
pub async fn assert_subscriber_saw(
    case: &str,
    subscriber: &mut Receiver<JobStatus>,
    success: bool,
) {
    let mut buffer = vec![];
    subscriber.recv_many(&mut buffer, 16).await;
    assert!(!buffer.is_empty(), "{case}: the subscriber saw no status");

    let saw = |wanted_success: bool| {
        buffer.iter().any(|s| match s.status {
            Some(Status::Successful(_)) => wanted_success,
            Some(Status::Failed(_)) => !wanted_success,
            _ => false,
        })
    };
    let (expected, other) = if success {
        ("successful", "failed")
    } else {
        ("failed", "successful")
    };
    assert!(
        saw(success),
        "{case}: the subscriber saw no {expected} status in {buffer:?}"
    );
    assert!(
        !saw(!success),
        "{case}: the subscriber saw a {other} status in {buffer:?}"
    );
}

/// Revives the execution graph and completes all tasks in the next stage.
pub fn revive_graph_and_complete_next_stage(
    graph: &mut dyn ExecutionGraph,
) -> Result<usize> {
    let executor = mock_executor("executor-id1".to_string());
    revive_graph_and_complete_next_stage_with_executor(graph, &executor)
}

/// Revives the execution graph and completes all tasks in the next stage using the given executor.
pub fn revive_graph_and_complete_next_stage_with_executor(
    graph: &mut dyn ExecutionGraph,
    executor: &ExecutorMetadata,
) -> Result<usize> {
    graph.revive();

    let next_stage_id = lowest_ready_stage_id(graph.stages()).unwrap();
    let num_available_tasks = match &graph.stages()[&next_stage_id] {
        ExecutionStage::Running(stage) => stage.available_tasks(),
        _ => unreachable!("the lowest ready stage is a running stage"),
    };

    for _ in 0..num_available_tasks {
        if let Some(task) = graph.pop_next_task(&executor.id).unwrap() {
            let task_status = mock_completed_task(task, &executor.id);
            graph.update_task_status(executor, vec![task_status], 1, 1)?;
        }
    }

    Ok(num_available_tasks)
}

/// Completes every task the graph hands out, one executor "executor-id1"
/// reporting them all, until no task is available. Returns the stage and
/// input partitions of each task, in the order they were handed out.
pub fn drain_tasks(graph: &mut dyn ExecutionGraph) -> Result<Vec<(usize, Vec<usize>)>> {
    let executor = mock_executor("executor-id1".to_string());
    drain_tasks_with_executor(graph, &executor)
}

/// Completes every task the graph hands out to `executor` until no task is
/// available. Returns the stage and input partitions of each task, in the
/// order they were handed out.
pub fn drain_tasks_with_executor(
    graph: &mut dyn ExecutionGraph,
    executor: &ExecutorMetadata,
) -> Result<Vec<(usize, Vec<usize>)>> {
    let mut tasks = vec![];
    while let Some(task) = graph.pop_next_task(&executor.id)? {
        tasks.push((task.key.stage_id, task.global_input_partition_ids.clone()));
        let task_status = mock_completed_task(task, &executor.id);
        graph.update_task_status(executor, vec![task_status], 1, 1)?;
    }

    Ok(tasks)
}

/// The logical plan of `SELECT id, sum(gmv) FROM t GROUP BY id`, over a scan
/// of `partitions` partitions of `(id Utf8, gmv UInt64)`.
///
/// DataFusion's optimizer only inserts a repartition when the scan has more
/// than one partition (https://github.com/apache/datafusion/pull/11875).
pub fn aggregation_logical_plan(partitions: usize) -> LogicalPlan {
    scan_empty_with_partitions(None, &id_gmv_schema(), Some(vec![0, 1]), partitions)
        .unwrap()
        .aggregate(vec![col("id")], vec![sum(col("gmv"))])
        .unwrap()
        .build()
        .unwrap()
}

/// The `(id Utf8, gmv UInt64)` schema of the aggregation and join plans.
pub(crate) fn id_gmv_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("gmv", DataType::UInt64, false),
    ])
}

/// A DataFusion session with `partition` target partitions.
fn test_session(partition: usize) -> SessionContext {
    SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(partition),
    )
}

/// Builds a static execution graph of the physical `plan` for the job "job".
pub fn graph_from_physical(
    plan: Arc<dyn ExecutionPlan>,
    session_config: impl Into<Arc<SessionConfig>>,
) -> StaticExecutionGraph {
    static_graph(plan, &"job".into(), session_config.into())
}

/// Builds a pipelined execution graph of the physical `plan` for the job "job".
pub fn pipelined_graph_from_physical(
    plan: Arc<dyn ExecutionPlan>,
    session_config: impl Into<Arc<SessionConfig>>,
) -> PipelinedExecutionGraph {
    PipelinedExecutionGraph::new(
        TEST_SCHEDULER_ENDPOINT,
        &"job".into(),
        "",
        "session",
        plan,
        0,
        session_config.into(),
        &mut DefaultDistributedPlanner::new(),
        None,
    )
    .unwrap()
}

fn static_graph(
    plan: Arc<dyn ExecutionPlan>,
    job_id: &JobId,
    session_config: Arc<SessionConfig>,
) -> StaticExecutionGraph {
    StaticExecutionGraph::new(
        TEST_SCHEDULER_ENDPOINT,
        job_id,
        "",
        "session",
        plan,
        0,
        session_config,
        &mut DefaultDistributedPlanner::new(),
        None,
    )
    .unwrap()
}

/// Optimizes and plans `logical_plan` with `ctx` and builds a static
/// execution graph of it.
async fn graph_from_logical(
    ctx: &SessionContext,
    logical_plan: &LogicalPlan,
    job_id: &JobId,
    session_config: Arc<SessionConfig>,
) -> StaticExecutionGraph {
    let session_state = ctx.state();
    let optimized_plan = session_state.optimize(logical_plan).unwrap();
    let plan = session_state
        .create_physical_plan(&optimized_plan)
        .await
        .unwrap();

    println!(
        "{}",
        DisplayableExecutionPlan::new(plan.as_ref()).indent(false)
    );
    let graph = static_graph(plan, job_id, session_config);

    println!("{graph:?}");

    graph
}

/// Creates a test execution graph with a simple aggregation plan.
pub async fn test_aggregation_plan(partition: usize) -> StaticExecutionGraph {
    test_aggregation_plan_with_job_id(partition, &"job".into()).await
}

/// Creates a test execution graph with a simple aggregation plan and custom job ID.
pub async fn test_aggregation_plan_with_job_id(
    partition: usize,
    job_id: &JobId,
) -> StaticExecutionGraph {
    test_aggregation_plan_with_config(
        partition,
        job_id,
        Arc::new(SessionConfig::new_with_ballista()),
    )
    .await
}

/// Same as `test_aggregation_plan_with_job_id`, but the caller supplies the
/// Ballista `SessionConfig` used by the resulting graph. Use this when a test
/// needs to override a scheduler-side knob (e.g. `max_partitions_per_task`)
/// that changes how `bind_one` shapes tasks.
pub async fn test_aggregation_plan_with_config(
    partition: usize,
    job_id: &JobId,
    session_config: Arc<SessionConfig>,
) -> StaticExecutionGraph {
    graph_from_logical(
        &test_session(partition),
        &aggregation_logical_plan(2),
        job_id,
        session_config,
    )
    .await
}

/// Creates a test execution graph with two nested aggregations.
pub async fn test_two_aggregations_plan(partition: usize) -> StaticExecutionGraph {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("gmv", DataType::UInt64, false),
    ]);

    // we specify the input partitions to be > 1 because of https://github.com/apache/datafusion/issues/12611
    let logical_plan = scan_empty_with_partitions(None, &schema, Some(vec![0, 1, 2]), 2)
        .unwrap()
        .aggregate(vec![col("id"), col("name")], vec![sum(col("gmv"))])
        .unwrap()
        .aggregate(vec![col("id")], vec![count(col("id"))])
        .unwrap()
        .build()
        .unwrap();

    graph_from_logical(
        &test_session(partition),
        &logical_plan,
        &"job".into(),
        Arc::new(SessionConfig::new_with_ballista()),
    )
    .await
}

/// Creates a test execution graph with a coalesce (limit) operation.
pub async fn test_coalesce_plan(partition: usize) -> StaticExecutionGraph {
    // we specify the input partitions to be > 1 because of https://github.com/apache/datafusion/issues/12611
    let logical_plan =
        scan_empty_with_partitions(None, &id_gmv_schema(), Some(vec![0, 1]), 2)
            .unwrap()
            .limit(0, Some(1))
            .unwrap()
            .build()
            .unwrap();

    graph_from_logical(
        &test_session(partition),
        &logical_plan,
        &"job".into(),
        Arc::new(SessionConfig::new_with_ballista()),
    )
    .await
}

/// The logical plan of an inner join of two scans, `left` and `right`, on
/// `id`, followed by `sum(left.gmv)` grouped by `left.id` and a sort on `id`
/// (descending, nulls last). Both scans have two partitions of `(id Utf8, gmv
/// UInt64)`.
///
/// The scans have more than one partition because of
/// <https://github.com/apache/datafusion/issues/12611>.
pub fn join_aggregate_sort_logical_plan() -> LogicalPlan {
    let schema = id_gmv_schema();

    let left_plan = scan_empty_with_partitions(Some("left"), &schema, None, 2).unwrap();

    let right_plan = scan_empty_with_partitions(Some("right"), &schema, None, 2)
        .unwrap()
        .build()
        .unwrap();

    left_plan
        .join(right_plan, JoinType::Inner, (vec!["id"], vec!["id"]), None)
        .unwrap()
        .aggregate(vec![col("left.id")], vec![sum(col("left.gmv"))])
        .unwrap()
        .sort(vec![SortExpr::new(col("id"), false, false)])
        .unwrap()
        .build()
        .unwrap()
}

/// Creates a test execution graph with a join operation.
pub async fn test_join_plan(partition: usize) -> StaticExecutionGraph {
    let mut config = SessionConfig::new_with_ballista().with_target_partitions(partition);
    config
        .options_mut()
        .optimizer
        .enable_round_robin_repartition = false;
    let ctx = SessionContext::new_with_config(config);

    graph_from_logical(
        &ctx,
        &join_aggregate_sort_logical_plan(),
        &"job".into(),
        Arc::new(SessionConfig::new_with_ballista()),
    )
    .await
}

/// An adaptive graph of the join [`test_join_plan`] plans, whose two leaf
/// stages run at once.
pub(crate) async fn test_adaptive_join_plan(partition: usize) -> AdaptiveExecutionGraph {
    let mut config = SessionConfig::new().with_target_partitions(partition);
    config
        .options_mut()
        .optimizer
        .enable_round_robin_repartition = false;
    let ctx = SessionContext::new_with_config(config);

    AdaptiveExecutionGraph::try_new(
        "localhost:50050",
        &"job".into(),
        "",
        &ctx,
        &join_aggregate_sort_logical_plan(),
        0,
        SchedulerExtensions::default(),
    )
    .await
    .unwrap()
}

/// Creates a test execution graph with a UNION ALL operation.
pub async fn test_union_all_plan(partition: usize) -> StaticExecutionGraph {
    test_sql_plan(
        partition,
        "SELECT 1 as NUMBER union all SELECT 1 as NUMBER;",
    )
    .await
}

/// Creates a test execution graph with a UNION (distinct) operation.
pub async fn test_union_plan(partition: usize) -> StaticExecutionGraph {
    test_sql_plan(partition, "SELECT 1 as NUMBER union SELECT 1 as NUMBER;").await
}

async fn test_sql_plan(partition: usize, sql: &str) -> StaticExecutionGraph {
    let ctx = test_session(partition);
    let logical_plan = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap();

    graph_from_logical(
        &ctx,
        &logical_plan,
        &"job".into(),
        Arc::new(SessionConfig::new_with_ballista()),
    )
    .await
}

/// Creates a mock executor metadata with the given ID.
pub fn mock_executor(executor_id: String) -> ExecutorMetadata {
    ExecutorMetadata {
        id: executor_id,
        host: "localhost2".to_string(),
        port: 8080,
        grpc_port: 9090,
        specification: ExecutorSpecification::default().with_vcores(1),
        os_info: ExecutorOperatingSystemSpecification::default(),
    }
}

/// Creates a mock successful task status for the given task.
pub fn mock_completed_task(task: TaskDescription, executor_id: &str) -> TaskStatus {
    let mut status = successful_task_status(
        task.key.job_id.as_str(),
        task.key.stage_id as u32,
        task.stage_attempt_num as u32,
        task.key.task_id as u32,
        executor_id,
        task.get_output_partition_number(),
        0,
    );
    // A pass-through writer maps each input partition to the same output
    // partition, so it writes exactly the task's own input partitions.
    use ballista_core::execution_plans::ShuffleWriter;
    if let Some(writer) = task
        .plan
        .downcast_ref::<ballista_core::execution_plans::ShuffleWriterExec>()
        && writer.shuffle_output_partitioning().is_none()
        && let Some(task_status::Status::Successful(done)) = status.status.as_mut()
    {
        done.partitions = task
            .global_input_partition_ids
            .iter()
            .map(|&partition_id| ShuffleWritePartition {
                partition_id: partition_id as u64,
                ..shuffle_write_partitions(1).remove(0)
            })
            .collect();
    }
    status
}

/// Creates a mock failed task status for the given task.
pub fn mock_failed_task(task: TaskDescription, failed_task: FailedTask) -> TaskStatus {
    protobuf::TaskStatus {
        task_id: task.key.task_id as u32,
        job_id: task.key.job_id.clone().into(),
        stage_id: task.key.stage_id as u32,
        stage_attempt_num: task.stage_attempt_num as u32,
        launch_time: 0,
        start_exec_time: 0,
        end_exec_time: 0,
        metrics: vec![],
        status: Some(task_status::Status::Failed(failed_task)),
    }
}

/// A `DataSourceExec` over `n` single-file groups, so its output partition
/// count is `n` and each group is independently restrictable.
///
/// Shared by the planner and task-builder tests, both of which need a leaf
/// whose partitions per-task restriction can actually slice.
pub fn scan_with_file_groups(n: usize) -> Arc<dyn ExecutionPlan> {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{
        FileGroup, FileScanConfigBuilder, ParquetSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;

    let schema: SchemaRef =
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let source = Arc::new(ParquetSource::new(schema));
    let mut builder =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source);
    for i in 0..n {
        builder = builder.with_file_group(FileGroup::new(vec![PartitionedFile::new(
            format!("file{i}.parquet"),
            100,
        )]));
    }
    DataSourceExec::from_data_source(builder.build())
}

/// A `SortExec` on column `a` of `input` that merges it into one partition, as
/// DataFusion plans on each branch of a `UNION ALL ... ORDER BY`.
pub fn sorted_into_one_partition(
    input: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;

    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
        Column::new("a", 0),
    ))])
    .unwrap();
    Arc::new(SortExec::new(ordering, input))
}

/// An operator that passes its input through unchanged: its properties are the
/// input's, its only child is the input, and it executes by executing the
/// input. It declares nothing about what it needs from the input, like an
/// opaque fragment a planner cannot see into.
///
/// `name` is what the operator is called in plans and displays as, so that
/// plan snapshots can tell the stand-ins apart. When `rewrite_fails` is set,
/// `with_new_children` returns an error, which forces a failure in the plan
/// rewrites done by stage transitions (resolve, rollback). Otherwise it
/// rebuilds the operator over the new child.
#[derive(Debug)]
pub struct PassThroughExec {
    name: String,
    input: Arc<dyn ExecutionPlan>,
    rewrite_fails: bool,
}

impl PassThroughExec {
    /// Creates an operator called `name` over `input` that accepts new children.
    pub fn new(name: impl Into<String>, input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            name: name.into(),
            input,
            rewrite_fails: false,
        }
    }

    /// Creates an operator called `name` over `input` whose `with_new_children`
    /// fails.
    pub fn failing_rewrites(
        name: impl Into<String>,
        input: Arc<dyn ExecutionPlan>,
    ) -> Self {
        Self {
            rewrite_fails: true,
            ..Self::new(name, input)
        }
    }
}

impl DisplayAs for PassThroughExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "{}", self.name)
    }
}

impl ExecutionPlan for PassThroughExec {
    fn name(&self) -> &str {
        &self.name
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if self.rewrite_fails {
            return Err(DataFusionError::Internal(
                "forced plan rewrite failure".to_owned(),
            ));
        }
        Ok(Arc::new(Self {
            name: self.name.clone(),
            input: children.swap_remove(0),
            rewrite_fails: false,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

/// Wraps `plan` in a [`PassThroughExec`] that fails every attempt to rewrite
/// its children, in place, and returns the new plan.
pub fn fail_plan_rewrites(plan: &mut Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let failing_plan: Arc<dyn ExecutionPlan> = Arc::new(
        PassThroughExec::failing_rewrites("FailingPlanRewriteExec", Arc::clone(plan)),
    );
    *plan = Arc::clone(&failing_plan);
    failing_plan
}

/// A stand-in for a node defined outside Ballista that holds one payload per
/// partition. Only the node knows how to restrict them, so the scheduler needs
/// a resolver to find it.
pub mod payload {
    use std::fmt::Formatter;
    use std::sync::Arc;

    use ballista_core::execution_plans::plan_algebra::{
        PartitionSliceable, PartitionSliceableResolver, slice_by_global_partition,
    };
    use ballista_core::serde::BallistaPhysicalExtensionCodec;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{DataFusionError, Result, not_impl_err};
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::{
        Distribution, EquivalenceProperties, Partitioning, PhysicalExpr,
    };
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
        SendableRecordBatchStream,
    };
    use datafusion_proto::physical_plan::{
        PhysicalExtensionCodec, PhysicalProtoConverterExtension,
    };

    /// Prefix of a [`PayloadExec`] on the wire, ahead of its payloads.
    const WIRE_PREFIX: &[u8] = b"payload-exec:";

    /// One payload per partition. It reads `inputs` partition for partition,
    /// except those listed in `whole`, which it declares `SinglePartition`.
    #[derive(Debug)]
    pub struct PayloadExec {
        payloads: Vec<String>,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        whole: Vec<usize>,
        forgets_to_restrict: bool,
        properties: Arc<PlanProperties>,
    }

    impl PayloadExec {
        fn new(
            payloads: Vec<String>,
            inputs: Vec<Arc<dyn ExecutionPlan>>,
            whole: Vec<usize>,
            forgets_to_restrict: bool,
        ) -> Self {
            // The schema of `scan_with_file_groups`, so that the two can be
            // branches of one `UnionExec`.
            let schema =
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(payloads.len()),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                payloads,
                inputs,
                whole,
                forgets_to_restrict,
                properties,
            }
        }

        fn strings(payloads: &[&str]) -> Vec<String> {
            payloads.iter().map(|p| p.to_string()).collect()
        }

        /// A leaf with one partition per payload.
        pub fn leaf(payloads: &[&str]) -> Arc<dyn ExecutionPlan> {
            Arc::new(Self::new(Self::strings(payloads), vec![], vec![], false))
        }

        /// A node over `inputs`, with one partition per payload.
        pub fn over(
            payloads: &[&str],
            inputs: Vec<Arc<dyn ExecutionPlan>>,
            whole: &[usize],
        ) -> Arc<dyn ExecutionPlan> {
            Arc::new(Self::new(
                Self::strings(payloads),
                inputs,
                whole.to_vec(),
                false,
            ))
        }

        /// A leaf whose restriction hands back all of its payloads, as an
        /// implementation that forgets to restrict would.
        pub fn forgets_to_restrict(payloads: &[&str]) -> Arc<dyn ExecutionPlan> {
            Arc::new(Self::new(Self::strings(payloads), vec![], vec![], true))
        }
    }

    /// The payloads of a [`PayloadExec`], one per partition.
    pub fn payloads_of(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        plan.downcast_ref::<PayloadExec>()
            .expect("expected a PayloadExec")
            .payloads
            .clone()
    }

    impl DisplayAs for PayloadExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "PayloadExec: payloads={:?}", self.payloads)
        }
    }

    impl ExecutionPlan for PayloadExec {
        fn name(&self) -> &str {
            "PayloadExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            self.inputs.iter().collect()
        }

        fn required_input_distribution(&self) -> Vec<Distribution> {
            (0..self.inputs.len())
                .map(|i| {
                    if self.whole.contains(&i) {
                        Distribution::SinglePartition
                    } else {
                        Distribution::UnspecifiedDistribution
                    }
                })
                .collect()
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self::new(
                self.payloads.clone(),
                children,
                self.whole.clone(),
                self.forgets_to_restrict,
            )))
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            not_impl_err!("PayloadExec is only ever planned")
        }
    }

    impl PartitionSliceable for PayloadExec {
        fn restrict_to_partitions(
            &self,
            children: Vec<Arc<dyn ExecutionPlan>>,
            partitions: &[usize],
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let payloads = if self.forgets_to_restrict {
                self.payloads.clone()
            } else {
                slice_by_global_partition(
                    &self.payloads,
                    partitions,
                    "PayloadExec",
                    "payloads",
                )?
            };
            Ok(Arc::new(Self::new(
                payloads,
                children,
                self.whole.clone(),
                self.forgets_to_restrict,
            )))
        }
    }

    /// A resolver that finds a [`PayloadExec`].
    pub fn payload_resolver() -> Arc<dyn PartitionSliceableResolver> {
        fn_resolver(|plan, children, partitions| {
            plan.downcast_ref::<PayloadExec>()
                .map(|op| op.restrict_to_partitions(children, partitions))
        })
    }

    /// A [`PartitionSliceableResolver`] that calls `resolve`.
    pub fn fn_resolver<F>(resolve: F) -> Arc<dyn PartitionSliceableResolver>
    where
        F: Fn(
                &Arc<dyn ExecutionPlan>,
                Vec<Arc<dyn ExecutionPlan>>,
                &[usize],
            ) -> Option<Result<Arc<dyn ExecutionPlan>>>
            + Send
            + Sync
            + 'static,
    {
        Arc::new(FnResolver(resolve))
    }

    struct FnResolver<F>(F);

    impl<F> std::fmt::Debug for FnResolver<F> {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str("FnResolver")
        }
    }

    impl<F> PartitionSliceableResolver for FnResolver<F>
    where
        F: Fn(
                &Arc<dyn ExecutionPlan>,
                Vec<Arc<dyn ExecutionPlan>>,
                &[usize],
            ) -> Option<Result<Arc<dyn ExecutionPlan>>>
            + Send
            + Sync,
    {
        fn restrict_to_partitions(
            &self,
            plan: &Arc<dyn ExecutionPlan>,
            children: Vec<Arc<dyn ExecutionPlan>>,
            partitions: &[usize],
        ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
            (self.0)(plan, children, partitions)
        }
    }

    /// Carries a leaf [`PayloadExec`] and leaves the rest to Ballista's codec.
    #[derive(Debug, Default)]
    pub struct PayloadCodec {
        ballista: BallistaPhysicalExtensionCodec,
    }

    impl PhysicalExtensionCodec for PayloadCodec {
        fn try_decode(
            &self,
            buf: &[u8],
            inputs: &[Arc<dyn ExecutionPlan>],
            ctx: &TaskContext,
            proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let Some(payloads) = buf.strip_prefix(WIRE_PREFIX) else {
                return self.ballista.try_decode(buf, inputs, ctx, proto_converter);
            };
            let payloads = std::str::from_utf8(payloads)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            let payloads: Vec<&str> =
                payloads.split(',').filter(|p| !p.is_empty()).collect();
            Ok(PayloadExec::leaf(&payloads))
        }

        fn try_encode(
            &self,
            node: Arc<dyn ExecutionPlan>,
            buf: &mut Vec<u8>,
            proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<()> {
            let Some(exec) = node.downcast_ref::<PayloadExec>() else {
                return self.ballista.try_encode(node, buf, proto_converter);
            };
            buf.extend_from_slice(WIRE_PREFIX);
            buf.extend_from_slice(exec.payloads.join(",").as_bytes());
            Ok(())
        }
    }
}
