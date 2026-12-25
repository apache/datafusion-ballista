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

//! The execution graph of a job run with `ballista.execution.mode = native`,
//! [`NativeExecutionGraph`].
//!
//! A native job runs its DataFusion plan as it is, exchanges included, in one
//! task on one executor, as DataFusion would in a single process. So:
//!
//! - The job is one stage, planned by [`NativePlanner`]: a `ShuffleWriterExec`
//!   over the whole plan, which writes one shuffle file per output partition
//!   for the client to read.
//! - The stage has a single unit of work, whatever the plan's partition count
//!   (see `ResolvedStage::new`), so no task distribution policy can split it.
//!   Two tasks would each run the whole plan and return every row twice.
//! - The task gets the plan unrestricted, rather than cut down to a slice of
//!   its partitions.
//! - The job is planned with DataFusion's own optimizer defaults instead of
//!   the ones Ballista sets for plans it splits (see
//!   `native_session_context`).
//!
//! Everything else, such as retries and losing an executor, works as for any
//! other single stage job, so the graph wraps a [`StaticExecutionGraph`].

use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use ballista_core::JobId;
use ballista_core::config::ExecutionMode;
use ballista_core::error::{BallistaError, Result};
use ballista_core::execution_plans::{
    ShuffleWriter, compute_global_output_partition_ids,
};
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::protobuf::{JobStatus, TaskStatus};
use ballista_core::serde::scheduler::{ExecutorMetadata, PartitionLocation};
use datafusion::config::ConfigOptions;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::planner::{DistributedPlanner, create_shuffle_writer_with_config};
use crate::scheduler_server::event::QueryStageSchedulerEvent;
use crate::state::execution_graph::{
    ExecutionGraph, ExecutionGraphBox, ExecutionStage, RunningTaskInfo,
    StaticExecutionGraph, TaskDescription,
};
use crate::state::execution_stage::{RunningStage, stage_input_partitions};

/// The id of a native job's only stage.
const NATIVE_STAGE_ID: usize = 1;

/// Whether a job with `session_config` runs natively. Every stage and task
/// carries its job's configuration, so this also tells a native one apart.
pub(crate) fn is_native(session_config: &SessionConfig) -> bool {
    // An invalid mode is refused when the job is submitted.
    matches!(
        session_config.ballista_execution_mode(),
        Ok(ExecutionMode::Native)
    )
}

/// The most partitions any operator of `plan` has: how many vcores running the
/// whole plan at once can keep busy.
pub(crate) fn plan_width(plan: &Arc<dyn ExecutionPlan>) -> usize {
    plan.children()
        .into_iter()
        .map(plan_width)
        .fold(
            plan.properties().output_partitioning().partition_count(),
            usize::max,
        )
        .max(1)
}

/// The ids of the partitions the only task of a native job writes: all of the
/// output partitions of its `stage_plan`.
pub(crate) fn native_output_partition_ids(
    stage_plan: &Arc<dyn ExecutionPlan>,
) -> Vec<usize> {
    let partitions: Vec<usize> = (0..stage_input_partitions(stage_plan)).collect();
    compute_global_output_partition_ids(stage_plan, &partitions)
}

/// A copy of `ctx` that plans as DataFusion does by default.
///
/// Ballista changes some of DataFusion's optimizer defaults, mostly because it
/// splits plans into stages that run apart. A native job's plan is not split,
/// so they are reset here, including to replace values the session set itself.
///
/// Dynamic filter pushdown is left as the session has it, which is off by
/// default: a dynamic filter is state shared between two operators, and the
/// plan encoding sent to the executor does not keep it shared.
pub(crate) fn native_session_context(ctx: &SessionContext) -> SessionContext {
    let defaults = ConfigOptions::default().optimizer;
    let mut state = ctx.state();
    let optimizer = &mut state.config_mut().options_mut().optimizer;
    optimizer.enable_round_robin_repartition = defaults.enable_round_robin_repartition;
    optimizer.enable_physical_uncorrelated_scalar_subquery =
        defaults.enable_physical_uncorrelated_scalar_subquery;
    optimizer.prefer_hash_join = defaults.prefer_hash_join;
    optimizer.hash_join_single_partition_threshold =
        defaults.hash_join_single_partition_threshold;
    optimizer.hash_join_single_partition_threshold_rows =
        defaults.hash_join_single_partition_threshold_rows;
    SessionContext::new_with_state(state)
}

/// Plans a job as a single stage that runs its whole plan.
#[derive(Debug, Default)]
pub struct NativePlanner {}

impl DistributedPlanner for NativePlanner {
    fn plan_query_stages<'a>(
        &'a mut self,
        job_id: &'a JobId,
        execution_plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Vec<Arc<dyn ShuffleWriter>>> {
        Ok(vec![create_shuffle_writer_with_config(
            job_id,
            NATIVE_STAGE_ID,
            execution_plan,
            None,
            config,
        )?])
    }
}

/// The [`ExecutionGraph`] of a native job. See the
/// [module documentation](self).
#[derive(Clone)]
pub struct NativeExecutionGraph {
    inner: StaticExecutionGraph,
}

impl NativeExecutionGraph {
    /// Creates the graph of a job that runs `plan` in one task.
    ///
    /// `session_config` must select [`ExecutionMode::Native`]: the scheduler
    /// tells from it that the stage must not be split.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        scheduler_id: &str,
        job_id: &JobId,
        job_name: &str,
        session_id: &str,
        plan: Arc<dyn ExecutionPlan>,
        queued_at: u64,
        session_config: Arc<SessionConfig>,
        logical_plan: Option<String>,
    ) -> Result<Self> {
        if !is_native(&session_config) {
            return Err(BallistaError::Internal(format!(
                "job {job_id} has a native execution graph but its session does not \
                 select native execution"
            )));
        }
        Ok(Self {
            inner: StaticExecutionGraph::new(
                scheduler_id,
                job_id,
                job_name,
                session_id,
                plan,
                queued_at,
                session_config,
                &mut NativePlanner::default(),
                logical_plan,
            )?,
        })
    }
}

impl ExecutionGraph for NativeExecutionGraph {
    fn job_id(&self) -> &JobId {
        self.inner.job_id()
    }

    fn job_name(&self) -> &str {
        self.inner.job_name()
    }

    fn session_id(&self) -> &str {
        self.inner.session_id()
    }

    fn scheduler_id(&self) -> Option<&str> {
        self.inner.scheduler_id()
    }

    fn session_config(&self) -> Arc<SessionConfig> {
        self.inner.session_config()
    }

    fn status(&self) -> &JobStatus {
        self.inner.status()
    }

    fn logical_plan(&self) -> Option<&str> {
        self.inner.logical_plan()
    }

    fn physical_plan(&self) -> Arc<dyn ExecutionPlan> {
        self.inner.physical_plan()
    }

    fn start_time(&self) -> u64 {
        self.inner.start_time()
    }

    fn end_time(&self) -> u64 {
        self.inner.end_time()
    }

    fn completed_stages(&self) -> usize {
        self.inner.completed_stages()
    }

    fn is_successful(&self) -> bool {
        self.inner.is_successful()
    }

    fn revive(&mut self) -> bool {
        self.inner.revive()
    }

    fn update_task_status(
        &mut self,
        executor: &ExecutorMetadata,
        task_statuses: Vec<TaskStatus>,
        max_task_failures: usize,
        max_stage_failures: usize,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
        self.inner.update_task_status(
            executor,
            task_statuses,
            max_task_failures,
            max_stage_failures,
        )
    }

    fn running_stages(&self) -> Vec<usize> {
        self.inner.running_stages()
    }

    fn running_tasks(&self) -> Vec<RunningTaskInfo> {
        self.inner.running_tasks()
    }

    fn available_tasks(&self) -> usize {
        self.inner.available_tasks()
    }

    fn fetch_running_stage(&mut self, black_list: &[usize]) -> Option<&mut RunningStage> {
        self.inner.fetch_running_stage(black_list)
    }

    fn update_status(&mut self, status: JobStatus) {
        self.inner.update_status(status)
    }

    fn output_locations(&self) -> Vec<PartitionLocation> {
        self.inner.output_locations()
    }

    fn reset_stages_on_lost_executor(
        &mut self,
        executor_id: &str,
    ) -> Result<(HashSet<usize>, Vec<RunningTaskInfo>)> {
        self.inner.reset_stages_on_lost_executor(executor_id)
    }

    fn reset_unlaunched_task(
        &mut self,
        task: &TaskDescription,
        executor_id: &str,
    ) -> bool {
        self.inner.reset_unlaunched_task(task, executor_id)
    }

    fn recovers_external_inputs(&self) -> bool {
        self.inner.recovers_external_inputs()
    }

    fn resolve_external_input(
        &mut self,
        input_id: usize,
        locations: Vec<Vec<PartitionLocation>>,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
        self.inner.resolve_external_input(input_id, locations)
    }

    fn resolve_stage(&mut self, stage_id: usize) -> Result<bool> {
        self.inner.resolve_stage(stage_id)
    }

    fn succeed_stage(&mut self, stage_id: usize) -> bool {
        self.inner.succeed_stage(stage_id)
    }

    fn fail_stage(&mut self, stage_id: usize, err_msg: String) -> bool {
        self.inner.fail_stage(stage_id, err_msg)
    }

    fn rollback_running_stage(
        &mut self,
        stage_id: usize,
        failure_reasons: HashSet<String>,
    ) -> Result<Vec<RunningTaskInfo>> {
        self.inner.rollback_running_stage(stage_id, failure_reasons)
    }

    fn rollback_resolved_stage(&mut self, stage_id: usize) -> Result<bool> {
        self.inner.rollback_resolved_stage(stage_id)
    }

    fn rerun_successful_stage(&mut self, stage_id: usize) -> bool {
        self.inner.rerun_successful_stage(stage_id)
    }

    fn fail_job(&mut self, error: String) {
        self.inner.fail_job(error)
    }

    fn succeed_job(&mut self) -> Result<()> {
        self.inner.succeed_job()
    }

    fn stages(&self) -> &HashMap<usize, ExecutionStage> {
        self.inner.stages()
    }

    #[cfg(test)]
    fn pop_next_task(&mut self, executor_id: &str) -> Result<Option<TaskDescription>> {
        self.inner.pop_next_task(executor_id)
    }

    fn stage_count(&self) -> usize {
        self.inner.stage_count()
    }

    fn cloned(&self) -> ExecutionGraphBox {
        Box::new(self.clone())
    }
}

impl Debug for NativeExecutionGraph {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Native{:?}", self.inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{BoundTask, bind_task_bias, bind_task_round_robin};
    use crate::config::SchedulerConfig;
    use crate::scheduler_server::timestamp_millis;
    use crate::state::SchedulerState;
    use crate::state::task_manager::JobInfoCache;
    use crate::test_utils::{
        BlackholeTaskLauncher, execution_failure, join_aggregate_sort_logical_plan,
        mock_executor, mock_failed_task, register_virtual_executor,
        scan_with_file_groups, successful_task_status, test_cluster_context,
    };
    use ballista_core::config::BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK;
    use ballista_core::execution_plans::{ShuffleWriterExec, UnresolvedShuffleExec};
    use ballista_core::serde::BallistaCodec;
    use ballista_core::serde::protobuf::failed_task::FailedReason;
    use ballista_core::serde::protobuf::{
        AvailableVcores, FailedTask, IoError, TaskDefinition, job_status,
    };
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::{Partitioning, displayable};
    use datafusion_proto::physical_plan::AsExecutionPlan;
    use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};

    fn native_config() -> SessionConfig {
        SessionConfig::new_with_ballista()
            .with_target_partitions(4)
            .with_ballista_execution_mode(ExecutionMode::Native)
    }

    fn native_graph(
        plan: Arc<dyn ExecutionPlan>,
        config: SessionConfig,
    ) -> NativeExecutionGraph {
        let mut graph = NativeExecutionGraph::new(
            "localhost:50050",
            &"job".into(),
            "",
            "session",
            plan,
            0,
            Arc::new(config),
            None,
        )
        .unwrap();
        graph.revive();
        graph
    }

    /// Five file groups dealt over three partitions: the plan's leaf has more
    /// partitions than its output.
    fn wide_scan() -> Arc<dyn ExecutionPlan> {
        Arc::new(
            RepartitionExec::try_new(
                scan_with_file_groups(5),
                Partitioning::RoundRobinBatch(3),
            )
            .unwrap(),
        )
    }

    fn nodes_of<T: ExecutionPlan>(plan: &Arc<dyn ExecutionPlan>) -> usize {
        usize::from(plan.is::<T>())
            + plan
                .children()
                .into_iter()
                .map(nodes_of::<T>)
                .sum::<usize>()
    }

    fn retryable_failure() -> FailedTask {
        FailedTask {
            error: "io".to_owned(),
            retryable: true,
            count_to_failures: true,
            failed_reason: Some(FailedReason::IoError(IoError {})),
        }
    }

    #[tokio::test]
    async fn a_job_with_exchanges_is_one_stage_with_one_task() -> Result<()> {
        let config = native_config();
        let ctx = native_session_context(&SessionContext::new_with_config(config));
        let plan = ctx
            .state()
            .create_physical_plan(&join_aggregate_sort_logical_plan())
            .await?;
        let exchanges = nodes_of::<RepartitionExec>(&plan);
        assert!(
            exchanges > 0,
            "{}",
            displayable(plan.as_ref()).indent(false)
        );

        let mut graph = native_graph(plan, ctx.copied_config());
        assert_eq!(graph.stage_count(), 1);
        assert_eq!(graph.available_tasks(), 1);
        let stage_plan = graph.stages()[&NATIVE_STAGE_ID].plan_arc();
        assert!(stage_plan.is::<ShuffleWriterExec>());
        assert_eq!(nodes_of::<ShuffleWriterExec>(&stage_plan), 1);
        assert_eq!(nodes_of::<UnresolvedShuffleExec>(&stage_plan), 0);
        assert_eq!(nodes_of::<RepartitionExec>(&stage_plan), exchanges);

        assert!(graph.pop_next_task("executor-1")?.is_some());
        assert!(graph.pop_next_task("executor-1")?.is_none());
        Ok(())
    }

    #[test]
    fn the_task_succeeding_finishes_the_job_with_every_partition() -> Result<()> {
        let mut graph = native_graph(wide_scan(), native_config());
        let executor = mock_executor("executor-1".to_owned());
        let task = graph.pop_next_task(&executor.id)?.unwrap();
        let status = successful_task_status(
            task.key.job_id.as_str(),
            task.key.stage_id as u32,
            task.stage_attempt_num as u32,
            task.key.task_id as u32,
            &executor.id,
            3,
            0,
        );
        graph.update_task_status(&executor, vec![status], 4, 4)?;

        assert!(graph.is_successful());
        assert!(matches!(
            graph.status().status,
            Some(job_status::Status::Successful(_))
        ));
        let mut partitions: Vec<usize> = graph
            .output_locations()
            .iter()
            .map(|location| location.partition_id.partition_id)
            .collect();
        partitions.sort_unstable();
        assert_eq!(partitions, vec![0, 1, 2]);
        Ok(())
    }

    #[test]
    fn a_retryable_failure_reruns_the_plan_until_the_limit() -> Result<()> {
        let mut graph = native_graph(wide_scan(), native_config());
        let executor = mock_executor("executor-1".to_owned());

        let task = graph.pop_next_task(&executor.id)?.unwrap();
        let failed = mock_failed_task(task, retryable_failure());
        graph.update_task_status(&executor, vec![failed], 2, 4)?;
        assert_eq!(graph.available_tasks(), 1);

        let task = graph.pop_next_task(&executor.id)?.unwrap();
        assert_eq!(task.task_attempt, 1);
        let failed = mock_failed_task(task, retryable_failure());
        graph.update_task_status(&executor, vec![failed], 2, 4)?;
        assert!(matches!(
            graph.status().status,
            Some(job_status::Status::Failed(_))
        ));
        Ok(())
    }

    #[test]
    fn a_query_error_fails_the_job() -> Result<()> {
        let mut graph = native_graph(wide_scan(), native_config());
        let executor = mock_executor("executor-1".to_owned());
        let task = graph.pop_next_task(&executor.id)?.unwrap();
        let failed = mock_failed_task(task, execution_failure("bad query"));
        graph.update_task_status(&executor, vec![failed], 4, 4)?;
        assert!(matches!(
            graph.status().status,
            Some(job_status::Status::Failed(_))
        ));
        Ok(())
    }

    #[test]
    fn losing_the_executor_reruns_the_plan() -> Result<()> {
        let mut graph = native_graph(wide_scan(), native_config());
        graph.pop_next_task("executor-1")?.unwrap();
        assert_eq!(graph.available_tasks(), 0);

        graph.reset_stages_on_lost_executor("executor-2")?;
        assert_eq!(graph.available_tasks(), 0);
        graph.reset_stages_on_lost_executor("executor-1")?;
        assert_eq!(graph.available_tasks(), 1);
        assert!(graph.pop_next_task("executor-2")?.is_some());
        Ok(())
    }

    #[test]
    fn a_session_in_another_mode_is_refused() {
        let result = NativeExecutionGraph::new(
            "localhost:50050",
            &"job".into(),
            "",
            "session",
            wide_scan(),
            0,
            Arc::new(SessionConfig::new_with_ballista()),
            None,
        );
        assert!(result.is_err());
    }

    async fn bind(config: SessionConfig, vcores: [u32; 2], bias: bool) -> Vec<BoundTask> {
        let graph = native_graph(wide_scan(), config);
        let jobs = Arc::new(HashMap::from([(
            graph.job_id().clone(),
            JobInfoCache::new(Box::new(graph)),
        )]));
        let mut budgets: Vec<AvailableVcores> = vcores
            .into_iter()
            .enumerate()
            .map(|(i, vcores)| AvailableVcores {
                executor_id: format!("executor-{i}"),
                vcores,
            })
            .collect();
        let refs = budgets.iter_mut().collect();
        let bound = if bias {
            bind_task_bias(refs, jobs, |_| false).await
        } else {
            bind_task_round_robin(refs, jobs, |_| false).await
        };
        let free: u32 = budgets.iter().map(|budget| budget.vcores).sum();
        let charged: u32 = bound.iter().map(|(_, task)| task.vcores_consumed).sum();
        assert_eq!(free + charged, vcores.iter().sum::<u32>());
        bound
    }

    #[tokio::test]
    async fn one_task_is_bound_and_charged_for_the_plans_width() {
        let capped =
            native_config().set_usize(BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, 1);
        for config in [native_config(), capped] {
            for bias in [true, false] {
                // The scan's five partitions are the plan's widest point.
                for (vcores, charged) in [([4, 8], 5), ([1, 2], 2)] {
                    let bound = bind(config.clone(), vcores, bias).await;
                    assert_eq!(bound.len(), 1);
                    let (executor_id, task) = &bound[0];
                    assert_eq!(executor_id, "executor-1");
                    assert_eq!(task.vcores_consumed, charged);
                }
            }
        }
    }

    #[test]
    fn native_planning_uses_datafusion_defaults() {
        let config = native_config()
            .with_round_robin_repartition(false)
            .set_bool("datafusion.optimizer.prefer_hash_join", false);
        let ctx = SessionContext::new_with_config(config);
        let native = native_session_context(&ctx);
        assert_eq!(native.session_id(), ctx.session_id());

        let native = native.copied_config();
        // Setting this turns off the options for each kind of dynamic filter.
        let mut expected = ConfigOptions::default();
        expected
            .set(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                "false",
            )
            .unwrap();
        assert_eq!(
            format!("{:?}", native.options().optimizer),
            format!("{:?}", expected.optimizer)
        );
        assert_eq!(native.target_partitions(), 4);
        assert!(is_native(&native));
    }

    /// The task runs the stage's plan as it is: restricting it to the stage's
    /// one unit of work would leave a single file group.
    #[tokio::test]
    async fn the_task_gets_the_whole_plan() -> Result<()> {
        let codec = BallistaCodec::default();
        let state: SchedulerState<LogicalPlanNode, PhysicalPlanNode> =
            SchedulerState::new_with_task_launcher(
                test_cluster_context(),
                codec.clone(),
                "localhost:50050".to_owned(),
                Arc::new(SchedulerConfig::default()),
                Arc::new(BlackholeTaskLauncher::default()),
            );
        register_virtual_executor(&state.executor_manager, "executor-1".to_owned(), 8)
            .await?;
        let ctx = state
            .session_manager
            .create_or_update_session("session", &native_config())
            .await?;
        let job_id = JobId::from("job");
        state
            .task_manager
            .queue_job(&job_id, "", timestamp_millis())?;
        state
            .task_manager
            .submit_physical_plan(&job_id, "", ctx.clone(), wide_scan(), 0, None)
            .await?;

        let bound = state
            .executor_manager
            .bind_schedulable_tasks(state.task_manager.get_running_job_cache())
            .await?;
        let [(_, task)] = bound.as_slice() else {
            panic!("expected one task, got {}", bound.len());
        };
        let TaskDefinition {
            plan,
            global_output_partition_ids,
            vcores_consumed,
            ..
        } = state.task_manager.prepare_task_definition(task.clone())?;
        assert_eq!(global_output_partition_ids, vec![0, 1, 2]);
        assert_eq!(vcores_consumed, 5);

        let sent = PhysicalPlanNode::try_decode(&plan)?
            .try_into_physical_plan(&ctx.task_ctx(), codec.physical_extension_codec())?;
        assert_eq!(plan_width(&sent), 5);
        assert_eq!(stage_input_partitions(&sent), 3);
        Ok(())
    }
}
