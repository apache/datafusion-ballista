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
use crate::cache::is_external_stage_id;
use crate::physical_optimizer::file_group_balance::BalanceAndPruneFileGroups;
use crate::physical_optimizer::filter_pushdown::FilterPushdown;
use crate::state::aqe::adapter::BallistaAdapter;
use crate::state::aqe::adaptive_rules::AdaptiveRules;
use crate::state::aqe::execution_plan::{
    AdaptiveDatafusionExec, DetachedState, ExchangeExec, RangeRepartitionRouting,
};
use crate::state::aqe::optimizer_rule::chaos_exec::ChaosCreatingRule;
use crate::state::aqe::optimizer_rule::{
    CoalescePartitionsRule, DelayJoinSelectionRule, DemoteUnsafeBroadcastJoinRule,
    DistributedExchangeRule, NormalizeInterleaveRule, OptimizeSkewedJoinRule,
    ParallelWindowRule, PinSubmittedShufflesRule, PrefixWindowRule,
    PropagateEmptyExecRule, SelectJoinRule,
};
use crate::state::aqe::plan_change_log::{Pass, PlanChangeLog};
use crate::state::aqe::reuse_exchange::{ReuseKey, reuse_key};
use crate::state::distributed_explain::handle_explain_plan;
use crate::state::execution_stage::StageOutput;
use ballista_core::JobId;
use ballista_core::execution_plans::ShuffleWriter;
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::scheduler::PartitionLocation;
use datafusion::common;
use datafusion::common::hash_map::Entry;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{ColumnStatistics, HashMap, exec_err, internal_err};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use datafusion::physical_planner::DefaultPhysicalPlanner;
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use log::debug;
use std::collections::HashSet;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::time::Instant;

type PhysicalOptimizerRuleRef =
    Arc<dyn datafusion::physical_optimizer::PhysicalOptimizerRule + Send + Sync>;

pub(super) type RunnableStages = Option<Vec<AdaptiveStageInfo>>;
type CancellableStageIds = HashSet<usize>;

/// Keep the boundary for completion updates and the adapted writer's output width.
#[derive(Clone)]
struct CachedStage {
    boundary: Arc<dyn ExecutionPlan>,
    output_partition_count: usize,
    /// Whether the stage's plan has been adapted, and `output_partition_count`
    /// read from it. Not yet for a stage about to launch, and not any more for
    /// one that starts over when it runs again.
    adapted: bool,
    /// The executors a finished stage has lost output with.
    lost_on: HashSet<String>,
}

impl CachedStage {
    fn new(boundary: Arc<dyn ExecutionPlan>) -> Self {
        let output_partition_count = boundary.output_partitioning().partition_count();
        Self {
            boundary,
            output_partition_count,
            adapted: false,
            lost_on: HashSet::new(),
        }
    }
}

/// The `AdaptivePlanner` struct is responsible for managing the execution of distributed
/// physical plans in an adaptive manner. It handles the optimization, selection, and
/// cancellation of stages within a distributed query execution plan.
#[derive(Clone)]
pub struct AdaptivePlanner {
    /// Generates the next stage ID.
    /// Stage IDs are incremental and unique for each job.
    stage_id_generator: usize,
    /// The session state needed for optimizer calls.
    /// This also freezes the session configuration for a given job.
    session_state: SessionState,
    /// Physical planner used for this job
    physical_planner: Arc<DefaultPhysicalPlanner>,
    /// physical plan representing given job
    pub(crate) plan: Arc<dyn ExecutionPlan>,
    /// Stage boundaries and their executable shuffle output widths. AQE may
    /// change the width without changing the original boundary properties.
    runnable_stage_cache: HashMap<usize, CachedStage>,
    /// Stages whose exchange has their output. One goes back to
    /// `runnable_stage_cache` to rerun output it lost, see
    /// [`Self::reopen_stage`].
    finished_stages: HashMap<usize, CachedStage>,
    /// Unique identifier for the job, used to key this job's shuffle output.
    job_id: JobId,

    runnable_stage_output: HashMap<usize, StageOutput>,

    /// The exchange that launched each stage a later exchange may read
    /// instead of running a stage of its own, by its key (see
    /// [`crate::state::aqe::reuse_exchange`]). Spark's AQE `stageCache`.
    pub(super) reusable_stages: HashMap<ReuseKey, Arc<dyn ExecutionPlan>>,
    /// The codec stages are encoded with to ship to executors, which
    /// [`reuse_key`] encodes them with too. The session's codec unless
    /// [`Self::with_physical_codec`] sets the scheduler's.
    pub(super) physical_codec: Arc<dyn PhysicalExtensionCodec>,
    /// The scheduler embedder's rules, if any, which partition coalescing
    /// asks about operators of their own.
    adaptive_rules: Option<Arc<dyn AdaptiveRules>>,
    runtime_filters: Option<super::runtime_filter_planner::RuntimeFilterPlanner>,
    /// The plan id generator of the default rules and the embedder's, or
    /// `None` for a planner given its rules by
    /// [`Self::try_new_with_optimizers`].
    pub(super) plan_id_generator: Option<Arc<AtomicUsize>>,
}

impl Debug for AdaptivePlanner {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdaptivePlanner")
            .field("job_id", &self.job_id)
            .finish()
    }
}

impl AdaptivePlanner {
    pub(super) fn probe_bindings(
        &self,
        stage: usize,
        writer: &dyn ExecutionPlan,
    ) -> Vec<super::runtime_filter_planner::ProbeBinding> {
        self.runtime_filters
            .as_ref()
            .map(|planner| planner.probe_bindings(stage, writer))
            .unwrap_or_default()
    }

    /// Creates a new `AdaptivePlanner` with the specified physical optimizer rules.
    ///
    /// # Arguments:
    /// * `state_builder` -  Session state builder,
    /// * `plan` - The physical execution plan for the job.
    /// * `job_id` - The unique identifier for the job.
    /// * `physical_optimizer_rules` - A list of physical optimizer rules to apply.
    ///
    /// # Returns
    /// A new instance of `AdaptivePlanner` or an error if the initialization fails.
    pub fn try_new_with_optimizers(
        state_builder: SessionStateBuilder,
        plan: Arc<dyn ExecutionPlan>,
        job_id: JobId,
        physical_optimizer_rules: Vec<PhysicalOptimizerRuleRef>,
    ) -> common::Result<Self> {
        let session_state =
            Self::create_session_state(state_builder, physical_optimizer_rules);
        let runtime_filters = session_state
            .config()
            .options()
            .extensions
            .get::<ballista_core::config::BallistaConfig>()
            .is_some_and(|c| c.runtime_filter_enabled())
            .then(super::runtime_filter_planner::RuntimeFilterPlanner::default);
        let physical_codec = session_state.config().ballista_physical_extension_codec();
        let mut planner = Self {
            runtime_filters,
            physical_codec,
            adaptive_rules: None,
            stage_id_generator: 0, // FIXME: compatibility issue with static where stages start from 1
            session_state,
            physical_planner: DefaultPhysicalPlanner::default().into(),
            plan,
            runnable_stage_cache: HashMap::new(),
            finished_stages: HashMap::new(),
            job_id,
            runnable_stage_output: HashMap::new(),
            reusable_stages: HashMap::new(),
            plan_id_generator: None,
        };
        planner.replan_stages(Pass::Initial)?;
        Ok(planner)
    }

    /// Creates a new `AdaptivePlanner` with default physical optimizer rules,
    /// and an embedder's `rules` added to them (see [`AdaptiveRules`]).
    ///
    /// # Arguments
    ///
    /// * `ctx` - The session context
    /// * `logical_plan` - The logical plan for the job.
    /// * `job_id` - The unique identifier for the job.
    /// * `rules` - Rules of the embedder's own, if any.
    ///
    /// # Returns
    /// A new instance of `AdaptivePlanner` or an error if the initialization fails.
    pub async fn try_new(
        ctx: &SessionContext,
        logical_plan: &LogicalPlan,
        job_id: JobId,
        rules: Option<Arc<dyn AdaptiveRules>>,
    ) -> common::Result<Self> {
        // session state with very limited set of optimizers.
        // this optimizer set will be executed only once, before
        // running standard set of optimizers, which will
        // after each stage.
        let plan_id_generator = Arc::new(AtomicUsize::new(0));

        let mut preparation_optimizers =
            Self::plan_preparation_optimizers(plan_id_generator.clone());
        let mut replan_optimizers = vec![];
        if let Some(rules) = &rules {
            preparation_optimizers
                .extend(rules.preparation_rules(plan_id_generator.clone()));
            replan_optimizers = rules.replan_rules(plan_id_generator.clone());
        }
        // DataFusion checks the final plan of every physical pipeline, and a
        // plan straight from the logical planner has no repartitions or sorts
        // yet. Enforce them last, so the rules above still see the loose plan.
        // The full chain runs `EnsureRequirements` again later. A submitted
        // physical plan skips this: the client placed its repartitions on
        // purpose, and `EnsureRequirements` would drop the ones it finds
        // unnecessary.
        preparation_optimizers.push(Arc::new(EnsureRequirements::default()));
        let plan_preparation_state_builder = SessionStateBuilder::from(ctx.state());
        let plan_preparation_state = Self::create_session_state(
            plan_preparation_state_builder,
            preparation_optimizers,
        );

        let plan = plan_preparation_state
            .create_physical_plan(logical_plan)
            .await?;

        let plan = handle_explain_plan(&job_id, ctx, logical_plan, plan)
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

        let state_builder = SessionStateBuilder::from(ctx.state());
        let mut planner = Self::try_new_with_optimizers(
            state_builder,
            plan,
            job_id,
            Self::default_optimizers_with(plan_id_generator.clone(), replan_optimizers),
        )?;
        planner.adaptive_rules = rules;
        planner.plan_id_generator = Some(plan_id_generator);
        Ok(planner)
    }

    /// Creates a new `AdaptivePlanner` over an already-built physical plan,
    /// with the default physical optimizer rules, and an embedder's `rules`
    /// added to them (see [`AdaptiveRules`]).
    ///
    /// This is the physical-plan counterpart of [`Self::try_new`]: the
    /// plan-preparation rules that `try_new` runs while planning the logical
    /// plan are applied to `plan` once here, then the plan is handed to the
    /// adaptive optimizer chain. There is no logical plan, so `EXPLAIN` is not
    /// handled on this path.
    ///
    /// The submitter placed the plan's hash repartitions deliberately, so they
    /// are pinned as stage boundaries ([`PinSubmittedShufflesRule`]) as the
    /// last preparation rule, before the adaptive chain runs; otherwise
    /// DataFusion's `EnforceDistribution` would drop any that no operator
    /// requirement asks for, such as one feeding an extension node.
    ///
    /// # Arguments
    ///
    /// * `ctx` - The session context
    /// * `plan` - The physical plan for the job.
    /// * `job_id` - The unique identifier for the job.
    /// * `rules` - Rules of the embedder's own, if any.
    pub fn try_new_from_physical(
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        job_id: JobId,
        rules: Option<Arc<dyn AdaptiveRules>>,
    ) -> common::Result<Self> {
        let plan_id_generator = Arc::new(AtomicUsize::new(0));

        let mut preparation_optimizers =
            Self::plan_preparation_optimizers(plan_id_generator.clone());
        let mut replan_optimizers = vec![];
        if let Some(rules) = &rules {
            preparation_optimizers
                .extend(rules.preparation_rules(plan_id_generator.clone()));
            replan_optimizers = rules.replan_rules(plan_id_generator.clone());
        }
        // After the embedder's preparation rules, which run before the job's
        // stage boundaries are placed (see `AdaptiveRules::preparation_rules`).
        preparation_optimizers.push(Arc::new(PinSubmittedShufflesRule::new(
            plan_id_generator.clone(),
        )));
        let plan_preparation_state = Self::create_session_state(
            SessionStateBuilder::from(ctx.state()),
            preparation_optimizers,
        );
        let plan = DefaultPhysicalPlanner::default().optimize_physical_plan(
            plan,
            &plan_preparation_state,
            |_, _| {},
        )?;

        let mut planner = Self::try_new_with_optimizers(
            SessionStateBuilder::from(ctx.state()),
            plan,
            job_id,
            Self::default_optimizers_with(plan_id_generator.clone(), replan_optimizers),
        )?;
        planner.adaptive_rules = rules;
        planner.plan_id_generator = Some(plan_id_generator);
        Ok(planner)
    }

    /// Matches stages for exchange reuse on their encoding under `codec`, the
    /// codec the scheduler ships stages with, instead of the session's.
    ///
    /// An embedder that registers its codec only with the scheduler
    /// (`SchedulerConfig::override_physical_codec`) leaves the session with
    /// Ballista's default codec, which cannot encode the embedder's
    /// operators, so none of its stages would be shared.
    pub(crate) fn with_physical_codec(
        mut self,
        codec: Arc<dyn PhysicalExtensionCodec>,
    ) -> Self {
        self.physical_codec = codec;
        self
    }

    /// A copy of this planner that shares no state with it.
    ///
    /// The exchanges of a plan hold their stage's id and output in state they
    /// share with the exchanges a replan rebuilds, so a clone's plan would
    /// change the original's. The copy's plan, runnable, finished and reusable
    /// stages hold copies of that state instead, linked to each other as the
    /// original's are. Its rules draw plan ids from a generator of their own,
    /// unless the planner was given its rules by
    /// [`Self::try_new_with_optimizers`], whose generator is shared.
    pub(crate) fn detached(&self) -> common::Result<Self> {
        let mut state = DetachedState::default();
        let mut copy = self.clone();
        copy.plan = state.detach(&self.plan)?;
        for stage in copy
            .runnable_stage_cache
            .values_mut()
            .chain(copy.finished_stages.values_mut())
        {
            stage.boundary = state.detach(&stage.boundary)?;
        }
        for exchange in copy.reusable_stages.values_mut() {
            *exchange = state.detach(exchange)?;
        }
        if let Some(plan_ids) = &self.plan_id_generator {
            let plan_ids = Arc::new(AtomicUsize::new(plan_ids.load(Ordering::Relaxed)));
            let replan_rules = self
                .adaptive_rules
                .as_ref()
                .map(|rules| rules.replan_rules(Arc::clone(&plan_ids)))
                .unwrap_or_default();
            copy.session_state = Self::create_session_state(
                SessionStateBuilder::from(self.session_state.clone()),
                Self::default_optimizers_with(Arc::clone(&plan_ids), replan_rules),
            );
            copy.plan_id_generator = Some(plan_ids);
        }
        Ok(copy)
    }

    /// Cancels a stage by its ID.
    ///
    /// # Arguments
    /// * `stage_id` - The ID of the stage to cancel.
    ///
    /// # Returns
    /// A `Result` indicating success or failure.
    pub fn cancel_stage(&mut self, stage_id: usize) -> common::Result<()> {
        // TODO consider marking cancelled stage
        if let Some(stage) = self.runnable_stage_cache.remove(&stage_id)
            && let Some(exchange) = stage.boundary.downcast_ref::<ExchangeExec>()
        {
            // A finished stage may read this one's output, and need it again
            // if it reruns. The exchange then launches a new stage.
            exchange.clear_stage_id();
        }
        Ok(())
    }

    /// Whether `stage_id` is still part of the current plan. A replan can drop
    /// a stage that already has tasks in flight; their completions arrive after
    /// the stage has left the cache.
    pub fn is_stage_active(&self, stage_id: usize) -> bool {
        self.runnable_stage_cache.contains_key(&stage_id)
    }

    /// Attaches range-repartition-recovered range boundaries to the
    /// boundary `ExchangeExec` for `stage_id`. Called right after the
    /// completed range-repartition stage's partition mapping is resolved;
    /// the routing carries the cuts + routing expression that downstream
    /// task specialization needs to build per-partition range filters.
    ///
    /// Errors if `stage_id` has no `ExchangeExec` to park on — the caller
    /// is responsible for ensuring the stage boundary is an `ExchangeExec`,
    /// so downstream read-side filter injection has something to hook into.
    pub(super) fn set_repartition_routing(
        &mut self,
        stage_id: usize,
        routing: RangeRepartitionRouting,
    ) -> common::Result<()> {
        let CachedStage { boundary, .. } =
            self.runnable_stage_cache.get(&stage_id).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "set_repartition_routing: stage {stage_id} not in runnable cache"
                ))
            })?;
        let exchange = boundary.downcast_ref::<ExchangeExec>().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "set_repartition_routing: stage {stage_id} boundary is {}, \
                 not ExchangeExec — nowhere to park cuts for downstream filter",
                boundary.name()
            ))
        })?;
        exchange.resolve_range_repartition_routing(routing);
        Ok(())
    }

    /// The boundaries `stage_id` was given by [`Self::set_repartition_routing`]
    /// when it finished before, if it runs again since it lost output.
    pub(super) fn repartition_routing(
        &self,
        stage_id: usize,
    ) -> Option<RangeRepartitionRouting> {
        let CachedStage { boundary, .. } = self.runnable_stage_cache.get(&stage_id)?;
        boundary
            .downcast_ref::<ExchangeExec>()?
            .range_repartition_routing()
    }

    /// Resolves a finished stage's exchange with its partitions and, when
    /// given, the per-column statistics of its output, then replans. The final
    /// stage is only resolved: nothing is left to plan after it.
    pub(super) fn finalise_stage(
        &mut self,
        stage_id: usize,
        partitions: Vec<Vec<PartitionLocation>>,
        column_statistics: Option<Vec<ColumnStatistics>>,
    ) -> common::Result<()> {
        // stage has finished, stage partitions should be resolved,
        // and it has to be removed from active stages cache.
        // Removing stage is important as this will help us to
        // identify stages to cancel.
        let cached = self.runnable_stage_cache.remove(&stage_id);

        match cached.as_ref().map(|stage| {
            (
                stage.boundary.downcast_ref::<ExchangeExec>(),
                stage.boundary.downcast_ref::<AdaptiveDatafusionExec>(),
            )
        }) {
            Some((Some(stage), None)) => {
                if let Some(column_statistics) = column_statistics {
                    stage.resolve_column_statistics(column_statistics);
                }
                stage.resolve_shuffle_partitions(partitions);
                self.finished_stages
                    .extend(cached.map(|stage| (stage_id, stage)));
                self.replan_stages(Pass::StageFinished(stage_id))?;
                Ok(())
            }
            // The final stage has the job's output, so there is nothing left
            // to replan. A replan here could still change the plan below it
            // and add a stage, whose output would then replace the job's.
            Some((None, Some(stage))) => {
                stage.resolve_shuffle_partitions(partitions);
                Ok(())
            }
            _ => exec_err!(
                "cant find stage_id {} or stage root node is incorrect ",
                stage_id
            ),
        }
    }
    /// update stage outputs for a given stage id.
    /// this method to be called for each task completed,
    /// in order to track exchange location
    pub fn update_exchange_locations(
        &mut self,
        stage_id: usize,
        partitions: Vec<PartitionLocation>,
    ) -> common::Result<()> {
        if let Some(stage_output) = self.runnable_stage_output.get_mut(&stage_id) {
            for partition in partitions {
                stage_output.add_partition(partition)
            }
            Ok(())
        } else {
            exec_err!("Can't find active stage to update stage outputs")
        }
    }

    pub fn remove_exchange_locations(&mut self, stage_id: usize, executor_id: &str) {
        if let Some(stage_output) = self.runnable_stage_output.get_mut(&stage_id) {
            stage_output
                .partition_locations
                .iter_mut()
                .for_each(|(_partition, locs)| {
                    locs.retain(|loc| loc.executor_meta.id != executor_id);
                });
        }
    }

    /// Notes that a finished stage has lost the output it has on `executor_id`.
    pub(super) fn lose_output(&mut self, stage_id: usize, executor_id: &str) {
        if let Some(stage) = self.finished_stages.get_mut(&stage_id) {
            stage.lost_on.insert(executor_id.to_owned());
        }
    }

    /// Whether the stage of `exchange` has finished, and lost no output since.
    fn has_output(&self, exchange: &Arc<dyn ExecutionPlan>) -> bool {
        as_exchange(exchange).shuffle_created()
            && launched_stage_id(exchange)
                .and_then(|stage_id| self.finished_stages.get(&stage_id))
                .is_none_or(|stage| stage.lost_on.is_empty())
    }

    /// The exchanges whose output the rest of the job needs. Nothing below an
    /// exchange that has its output is needed any more, and nothing at all once
    /// the job has its own.
    fn needed_exchanges(&self) -> Vec<Arc<dyn ExecutionPlan>> {
        let mut needed = vec![];
        let _ = self.plan.apply(|node| {
            let has_output = if node.is::<ExchangeExec>() {
                needed.push(Arc::clone(node));
                self.has_output(node)
            } else {
                node.downcast_ref::<AdaptiveDatafusionExec>()
                    .is_some_and(|root| root.shuffle_created())
            };
            Ok(if has_output {
                TreeNodeRecursion::Jump
            } else {
                TreeNodeRecursion::Continue
            })
        });
        needed
    }

    /// The finished stages that have lost output which the rest of the job
    /// needs, be it only for another of these stages to rerun its own.
    pub(super) fn stages_to_rerun(&self) -> HashSet<usize> {
        self.needed_exchanges()
            .iter()
            .filter(|exchange| {
                as_exchange(exchange).shuffle_created() && !self.has_output(exchange)
            })
            .filter_map(launched_stage_id)
            .collect()
    }

    /// The launched stages that can't go on, and have to start over: those that
    /// wait for input, and those that were reopened after their input changed.
    pub(super) fn stages_to_restart(&self) -> HashSet<usize> {
        let mut stages = self.blocked_stages();
        stages.extend(
            self.runnable_stage_cache
                .iter()
                .filter(|(_, stage)| !stage.adapted)
                .map(|(stage_id, _)| *stage_id),
        );
        stages
    }

    /// The launched stages that can't run, as an exchange below them has lost
    /// its output. They launch again once it has all of it.
    fn blocked_stages(&self) -> HashSet<usize> {
        let runnable = self.runnable_exchanges();
        if runnable.is_empty() {
            // Every exchange has its output, so the final stage can run.
            return HashSet::new();
        }
        let runnable: HashSet<usize> =
            runnable.iter().filter_map(launched_stage_id).collect();
        self.needed_exchanges()
            .iter()
            .filter(|exchange| {
                let exchange = as_exchange(exchange);
                !exchange.shuffle_created() && !exchange.inactive_stage
            })
            .chain([&self.plan])
            .filter_map(launched_stage_id)
            .filter(|stage_id| !runnable.contains(stage_id))
            .collect()
    }

    /// Takes the output of a finished stage back, for the stage to finish again
    /// once it has rerun what it lost. Returns the executors it lost it with.
    pub(super) fn reopen_stage(
        &mut self,
        stage_id: usize,
    ) -> common::Result<HashSet<String>> {
        let Some(mut stage) = self.finished_stages.remove(&stage_id) else {
            return internal_err!(
                "job {}: stage {stage_id} to rerun is not in the planner's finished \
                 stages",
                self.job_id
            );
        };
        let lost_on = std::mem::take(&mut stage.lost_on);
        let partitions = as_exchange(&stage.boundary).take_shuffle_partitions()?;
        let mut remaining = StageOutput::new();
        // A range-repartitioned file is in every partition whose range it
        // overlaps, and the tasks reported it once.
        let mut files = HashSet::new();
        for location in partitions.into_iter().flatten() {
            if !lost_on.contains(&location.executor_meta.id)
                && files.insert((
                    location.map_partition_id,
                    location.partition_id.partition_id,
                    location.file_id,
                ))
            {
                remaining.add_partition(location);
            }
        }
        self.runnable_stage_output.insert(stage_id, remaining);
        self.runnable_stage_cache.insert(stage_id, stage);
        // The plans of the stages that have read this output name files that are
        // gone, and may split partitions by them.
        for reader in self.finished_stages.values_mut() {
            let mut inputs = stage_inputs(&reader.boundary).into_iter();
            if inputs.any(|input| launched_stage_id(&input) == Some(stage_id)) {
                reader.adapted = false;
            }
        }
        Ok(lost_on)
    }

    /// Makes a launched stage start over when it can run again, dropping the
    /// output it has so far.
    pub(super) fn restart_stage(&mut self, stage_id: usize) -> common::Result<()> {
        let Some(stage) = self.runnable_stage_cache.get_mut(&stage_id) else {
            return internal_err!(
                "job {}: stage {stage_id} to restart is not in the planner's \
                 runnable stages",
                self.job_id
            );
        };
        stage.adapted = false;
        self.runnable_stage_output
            .insert(stage_id, StageOutput::new());
        Ok(())
    }

    /// Once all tasks have completed, pop the accumulated stage output as a
    /// K-shaped `Vec<Vec<PartitionLocation>>` (or the broadcast-shape variant)
    /// *without* parking it on the ExchangeExec. Caller can post-process
    /// (e.g. range-repartition overlap remap) before calling
    /// [`resolve_stage_partitions`](Self::resolve_stage_partitions).
    pub fn take_stage_output_partitions(
        &mut self,
        stage_id: usize,
    ) -> common::Result<Vec<Vec<PartitionLocation>>> {
        let CachedStage {
            boundary,
            output_partition_count,
            ..
        } = self.runnable_stage_cache.get(&stage_id).ok_or(
            datafusion::error::DataFusionError::Execution(
                "Can't find active cache resolve".into(),
            ),
        )?;
        let is_broadcast = boundary
            .downcast_ref::<ExchangeExec>()
            .is_some_and(|exchange| exchange.broadcast);

        let stage_output = self.runnable_stage_output.remove(&stage_id).ok_or(
            datafusion::error::DataFusionError::Execution(
                "Can't find active stage to resolve".into(),
            ),
        )?;
        Ok(if is_broadcast {
            stage_output.partition_locations_broadcast()
        } else {
            // A passthrough stage whose input was coalesced writes fewer
            // partitions than its boundary declares, and the next stage reads
            // it with a reader planned for the declared count, so keep every
            // declared partition, empty or not.
            let declared = boundary.output_partitioning().partition_count();
            stage_output.partition_locations((*output_partition_count).max(declared))
        })
    }

    /// Save the given partition list and the stage's per-column output
    /// statistics on the stage's ExchangeExec, and trigger a replan unless
    /// it is the final stage.
    pub fn resolve_stage_partitions(
        &mut self,
        stage_id: usize,
        partitions: Vec<Vec<PartitionLocation>>,
        column_statistics: Vec<ColumnStatistics>,
    ) -> common::Result<()> {
        self.finalise_stage(stage_id, partitions, Some(column_statistics))
    }

    /// Replans the stages by applying physical optimizations, logging each
    /// rule that changes the plan (see [`PlanChangeLog`]).
    ///
    /// # Returns
    /// A `Result` indicating success or failure.
    fn replan_stages(&mut self, pass: Pass) -> common::Result<()> {
        let interval = Instant::now();
        let mut changes = PlanChangeLog::new(&self.job_id, pass, self.plan.as_ref());
        let plan = self.physical_planner.optimize_physical_plan(
            Arc::clone(&self.plan),
            &self.session_state,
            |plan, rule| changes.record(rule.name(), plan),
        )?;
        // Leave out the time the plan change log took, which is only spent
        // while it is enabled, and log the changes before the timing.
        let elapsed = interval.elapsed();
        let overhead = changes.overhead();
        drop(changes);
        self.plan = plan;

        if overhead.is_zero() {
            debug!("Job {}: {pass} took {elapsed:?}", self.job_id);
        } else {
            debug!(
                "Job {}: {pass} took {:?}, not counting {overhead:?} logging plan changes",
                self.job_id,
                elapsed.saturating_sub(overhead)
            );
        }

        Ok(())
    }

    /// Returns a tuple of `(RunnableStages, CancellableStageIds)`:
    /// - `RunnableStages`: A list of executable stages, or `None` if no more stages can run
    /// - `CancellableStageIds`: Stage IDs that should be canceled
    ///
    /// Stages are derived from the current physical plan on each call.
    pub fn actionable_stages(
        &mut self,
    ) -> common::Result<(RunnableStages, CancellableStageIds)> {
        match self.identify_runnable_stages()? {
            None => {
                let stages_to_cancel = self
                    .runnable_stage_cache
                    .keys()
                    .cloned()
                    .collect::<HashSet<_>>();
                Ok((None, stages_to_cancel))
            }
            Some(stages) => {
                if let Some(filters) = &mut self.runtime_filters {
                    filters.discover(&self.plan)?;
                    // Stages narrowed for a single probe cannot be reused by a
                    // different consumer discovered in a later AQE pass.
                    self.reusable_stages.retain(|_, exchange| {
                        !as_exchange(exchange)
                            .stage_id()
                            .is_some_and(|id| filters.filters_shuffle_output(id))
                    });
                }
                let config = self.session_state.config().options();
                let coalesce = CoalescePartitionsRule::new(self.adaptive_rules.clone());
                let (stage_ids, shuffle_writers) = stages
                    .into_iter()
                    .map(|mut plan| {
                        let mut changes = PlanChangeLog::new(
                            &self.job_id,
                            Pass::Stage(launched_stage_id(&plan)),
                            plan.as_ref(),
                        );
                        // Run the coalesce rule per-stage: the root of `plan` is
                        // the stage's wrapper exchange, so the rule's walker sees
                        // only this stage's input exchanges as the alignment
                        // group. This avoids cross-stage gluing and stale state
                        // that would arise if the rule walked the entire residual
                        // plan in `default_optimizers()`.
                        let stage_rules: [&dyn PhysicalOptimizerRule; 2] =
                            [&coalesce, &OptimizeSkewedJoinRule];
                        for rule in stage_rules {
                            plan = rule.optimize(plan, config)?;
                            changes.record(rule.name(), plan.as_ref());
                        }
                        if let Some(filters) = &mut self.runtime_filters {
                            plan = filters.instrument(plan)?;
                            changes.record("RuntimeFilterPlanner", plan.as_ref());
                        }
                        drop(changes);
                        BallistaAdapter::adapt_to_ballista(
                            plan,
                            &self.job_id,
                            config,
                            self.adaptive_rules.clone(),
                        )
                        .map(|w| (w.plan.stage_id(), w))
                    })
                    .collect::<common::Result<(HashSet<_>, Vec<_>)>>()?;

                for stage in &shuffle_writers {
                    let output_count = stage
                        .plan
                        .shuffle_output_partitioning()
                        .map(|partitioning| partitioning.partition_count())
                        .unwrap_or_else(|| stage.plan.input_partition_count());
                    let stage_id = stage.plan.stage_id();
                    let Some(cached) = self.runnable_stage_cache.get_mut(&stage_id)
                    else {
                        return internal_err!(
                            "job {}: runnable stage {stage_id} is not in the planner's \
                             runnable stages",
                            self.job_id
                        );
                    };
                    // Launched stages are adapted again on every call, but
                    // their tasks keep the plan they launched with.
                    if !cached.adapted {
                        cached.output_partition_count = output_count;
                        cached.adapted = true;
                    }
                }

                let blocked = self.blocked_stages();
                let stages_to_cancel = self
                    .runnable_stage_cache
                    .keys()
                    .filter(|s| !stage_ids.contains(s) && !blocked.contains(s))
                    .cloned()
                    .collect::<HashSet<_>>();

                Ok((Some(shuffle_writers), stages_to_cancel))
            }
        }
    }
    /// The runnable exchanges of the plan, once every exchange about to launch
    /// a stage that repeats an earlier one has become a reader of that stage
    /// (see [`crate::state::aqe::reuse_exchange`]).
    ///
    /// A repeat of a stage that already finished is resolved by sharing it,
    /// which the rules reacting to a resolved exchange, such as join
    /// selection, have to see, so the plan is replanned and searched again,
    /// as when a stage finishes. Each pass resolves at least one exchange.
    fn find_runnable_exchanges_reusing_stages(
        &mut self,
    ) -> common::Result<Vec<Arc<dyn ExecutionPlan>>> {
        let config = self.session_state.config();
        if !config.ballista_reuse_exchange_enabled() {
            return Ok(self.runnable_exchanges());
        }
        let codec = Arc::clone(&self.physical_codec);

        // A pass that doesn't resolve an exchange ends the loop, and each
        // pass that does resolves a pending one, so the plan's exchanges
        // bound it. Running past them means a rule undid a resolution.
        let mut passes = 0;
        let mut max_passes = None;
        loop {
            let runnable = self.runnable_exchanges();
            // Repeats of finished stages resolve in this pass and trigger a
            // replan before anything launches. Repeats of running stages and
            // twins launching together wait until the final pass, so a rule in
            // that replan cannot rewrite an exchange after it has shared a
            // stage.
            let mut finished_readers = HashMap::new();
            let mut deferred_readers = HashMap::new();
            // The first exchange of each key launching now. Repeats among
            // them read its stage, which launches below.
            let mut launching: HashMap<ReuseKey, Arc<dyn ExecutionPlan>> = HashMap::new();
            for exec in &runnable {
                let Some(exchange) = exec.downcast_ref::<ExchangeExec>() else {
                    continue;
                };
                if exchange.inactive_stage || exchange.stage_id().is_some() {
                    continue;
                }
                let key = match reuse_key(exec, exchange, &codec) {
                    Ok(key) => key,
                    Err(reason) => {
                        debug!(
                            "Job {}: exchange {} can't share a stage: {reason}",
                            self.job_id,
                            exchange.plan_id()
                        );
                        continue;
                    }
                };
                match self.reusable_stages.get(&key) {
                    Some(earlier) if self.stage_is_readable(earlier) => {
                        let readers = if as_exchange(earlier).shuffle_created() {
                            &mut finished_readers
                        } else {
                            &mut deferred_readers
                        };
                        readers.insert(reader_key(exchange), Arc::clone(earlier));
                    }
                    _ => match launching.entry(key) {
                        Entry::Vacant(entry) => {
                            entry.insert(Arc::clone(exec));
                        }
                        Entry::Occupied(entry) => {
                            deferred_readers
                                .insert(reader_key(exchange), Arc::clone(entry.get()));
                        }
                    },
                }
            }

            if !finished_readers.is_empty() {
                passes += 1;
                let max = *max_passes.get_or_insert_with(|| count_exchanges(&self.plan));
                if passes > max {
                    return internal_err!(
                        "exchange reuse kept resolving exchanges after {passes} replans"
                    );
                }
                self.share_stages(&finished_readers)?;
                self.replan_stages(Pass::StageReused)?;
                continue;
            }

            self.reusable_stages.extend(launching);
            if deferred_readers.is_empty() {
                return Ok(runnable);
            }
            self.share_stages(&deferred_readers)?;
            return Ok(self.runnable_exchanges());
        }
    }

    /// The exchanges of the plan that can run, by [`Self::find_runnable_exchanges`].
    fn runnable_exchanges(&self) -> Vec<Arc<dyn ExecutionPlan>> {
        let mut runnable = Vec::new();
        Self::find_runnable_exchanges(&self.plan, &mut runnable);
        runnable
    }

    /// Whether `exchange`, recorded in `reusable_stages`, launched a stage
    /// that is still running or has finished, rather than one a replan
    /// dropped. A recorded exchange without a stage launches in this call.
    fn stage_is_readable(&self, exchange: &Arc<dyn ExecutionPlan>) -> bool {
        self.has_output(exchange)
            || launched_stage_id(exchange)
                .is_some_and(|id| self.runnable_stage_cache.contains_key(&id))
    }

    /// Makes each exchange of `readers`, keyed by plan id and stage handle, a
    /// reader of the stage of the exchange it maps to.
    fn share_stages(
        &mut self,
        readers: &HashMap<(usize, *const ()), Arc<dyn ExecutionPlan>>,
    ) -> common::Result<()> {
        self.plan = Arc::clone(&self.plan)
            .transform_up(|node| {
                let Some(exchange) = node.downcast_ref::<ExchangeExec>() else {
                    return Ok(Transformed::no(node));
                };
                let Some(earlier) = readers.get(&reader_key(exchange)) else {
                    return Ok(Transformed::no(node));
                };
                debug!(
                    "Job {}: exchange {} reads the stage of exchange {}",
                    self.job_id,
                    exchange.plan_id(),
                    as_exchange(earlier).plan_id()
                );
                let reader: Arc<dyn ExecutionPlan> =
                    Arc::new(exchange.share_stage_of(as_exchange(earlier)));
                Ok(Transformed::yes(reader))
            })?
            .data;
        Ok(())
    }

    /// Finds and returns the runnable stages from the current plan.
    ///
    /// # Returns
    /// A `Result` containing the runnable stages or `None` if no stages are runnable.
    pub(crate) fn identify_runnable_stages(
        &mut self,
    ) -> common::Result<Option<Vec<Arc<dyn ExecutionPlan>>>> {
        let runnable_stages = self.find_runnable_exchanges_reusing_stages()?;
        if !runnable_stages.is_empty() {
            let mut runnable = Vec::new();
            // Every reader of a shared stage is found, and the stage runs once.
            let mut claimed = HashSet::with_capacity(runnable_stages.len());
            for exec in runnable_stages.into_iter() {
                match exec.downcast_ref::<ExchangeExec>() {
                    Some(exchange) if exchange.inactive_stage => continue,
                    Some(exchange) if !claimed.insert(exchange.stage_handle()) => {
                        continue;
                    }
                    Some(exchange) if exchange.stage_id().is_none() => {
                        debug_assert!(!is_external_stage_id(self.stage_id_generator));
                        exchange.set_stage_id(self.stage_id_generator);
                        // keeping stage in stage cache
                        // so we can process updates
                        self.runnable_stage_cache.insert(
                            self.stage_id_generator,
                            CachedStage::new(exec.clone()),
                        );
                        // keeping track of stage outputs
                        self.runnable_stage_output
                            .insert(self.stage_id_generator, Default::default());
                        // incrementing stage id
                        self.stage_id_generator += 1;
                        runnable.push(exec);
                    }
                    Some(_) => {
                        runnable.push(self.relaunch(exec)?);
                    }
                    None => exec_err!("It is not a exchange")?,
                }
            }

            Ok(Some(runnable))
        } else if let Some(root) = self.plan.downcast_ref::<AdaptiveDatafusionExec>() {
            // shuffle writer has finished
            // there is no more runnable stages
            if root.shuffle_created() {
                Ok(None)
            } else if root.stage_id().is_some() {
                // root schema has stage id attached
                // previously
                Ok(Some(vec![self.relaunch(self.plan.clone())?]))
            } else {
                debug_assert!(!is_external_stage_id(self.stage_id_generator));
                root.set_stage_id(self.stage_id_generator);
                root.set_final_plan();
                // keeping stage in stage cache
                // so we can process updates
                self.runnable_stage_cache
                    .insert(self.stage_id_generator, CachedStage::new(self.plan.clone()));
                // keeping track of stage outputs
                self.runnable_stage_output
                    .insert(self.stage_id_generator, Default::default());
                // incrementing stage id
                self.stage_id_generator += 1;

                Ok(Some(vec![self.plan.clone()]))
            }
        } else {
            exec_err!("Plan root is not a AdaptiveDatafusionExec")
        }
    }

    /// The plan to run the launched stage that `node`, from the current plan,
    /// ends. It is `node` itself, except for a stage that starts over
    /// ([`Self::restart_stage`]): it runs the current input under the node it
    /// first launched, as `node` may broadcast what that one partitions.
    fn relaunch(
        &mut self,
        node: Arc<dyn ExecutionPlan>,
    ) -> common::Result<Arc<dyn ExecutionPlan>> {
        let Some(stage) = launched_stage_id(&node)
            .and_then(|stage_id| self.runnable_stage_cache.get_mut(&stage_id))
            .filter(|stage| !stage.adapted)
        else {
            return Ok(node);
        };
        let input = node.children().into_iter().cloned().collect();
        let boundary = replace_children_if_necessary(Arc::clone(&stage.boundary), input)?;
        for input in stage_inputs(&boundary) {
            as_exchange(&input).clear_read_decisions();
        }
        *stage = CachedStage::new(Arc::clone(&boundary));
        Ok(boundary)
    }

    /// Returns the default set of physical optimizer rules.
    ///
    /// # Returns
    /// A vector of default physical optimizer rules.
    #[cfg(test)]
    pub(super) fn default_optimizers(
        plan_id_generator: Arc<AtomicUsize>,
    ) -> Vec<PhysicalOptimizerRuleRef> {
        Self::default_optimizers_with(plan_id_generator, vec![])
    }

    /// The default rules, followed by an embedder's `replan_rules`.
    fn default_optimizers_with(
        plan_id_generator: Arc<AtomicUsize>,
        replan_rules: Vec<PhysicalOptimizerRuleRef>,
    ) -> Vec<PhysicalOptimizerRuleRef> {
        let mut physical_optimizers: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> =
            vec![];

        // Must run first: the rules below rewrite union branches independently,
        // which an InterleaveExec cannot survive. EnforceDistribution re-forms
        // the interleave later in this same chain when it is still valid.
        physical_optimizers.push(Arc::new(NormalizeInterleaveRule::default()));

        // changing plan before other built in optimizers kick in
        physical_optimizers.push(Arc::new(PropagateEmptyExecRule::default()));

        // select actual join implementation based on current runtime information
        physical_optimizers
            .push(Arc::new(SelectJoinRule::new(plan_id_generator.clone())));

        // add default datafusion set of optimizers
        // physical_optimizers.extend(
        //     datafusion::physical_optimizer::optimizer::PhysicalOptimizer::new().rules,
        // );
        //
        physical_optimizers.extend(Self::datafusion_optimizers());

        // Rewrite bounded RANGE-frame windows into a range-shuffle so BWAG's
        // single-partition constraint is not a serial bottleneck. Runs AFTER
        // DataFusion's optimizer chain (EnforceSorting, RepartitionFileScans,
        // …) so we see the fully-materialized SortExec placement — placement
        // we peel and re-plant so RSE#1 sits *below* the pipeline-break Sort,
        // letting the sketch fully report before ORRE routes. Must still run
        // before DistributedExchangeRule — the rule emits an ORRE that DE
        // picks up as the shuffle-boundary K-space source.
        physical_optimizers.push(Arc::new(ParallelWindowRule));

        // Sibling of ParallelWindowRule for UNBOUNDED PRECEDING frames. Same
        // chain position: the two gate on complementary frame shapes, so
        // their relative order is irrelevant. Shares the plan-id generator
        // because it plants its own state-sync ExchangeExec.
        physical_optimizers
            .push(Arc::new(PrefixWindowRule::new(plan_id_generator.clone())));

        // `DistributedExchangeRule` should be the last of Ballista's plan mutator rules
        physical_optimizers
            .push(Arc::new(DistributedExchangeRule::new(plan_id_generator)));

        // An embedder's rules for nodes of its own run last, so they see each
        // stage boundary, including the one placed in this pass for a stage
        // whose inputs just finished, before that stage can start.
        physical_optimizers.extend(replan_rules);

        physical_optimizers
    }

    // at the moment we create default set of optimizers
    // ```
    // physical_optimizers.extend(PhysicalOptimizer::new().rules);
    // ```
    // as there are issues with some of them
    // TODO: replace this once we update to datafusion 55
    fn datafusion_optimizers() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        datafusion::physical_optimizer::optimizer::PhysicalOptimizer::new()
            .rules
            .into_iter()
            .flat_map(|r| match r.name() {
                // Pushdown runs once, from `plan_preparation_optimizers`. AQE
                // re-optimizes after every stage completion, and pushing an
                // already-pushed filter appends it to the scan again: TPC-H
                // scans accumulated one copy per replan — six of
                // `r_name = EUROPE` in q2 — and every copy is evaluated per row
                // and again in the row-group pruning predicate.
                "FilterPushdown" => vec![],
                // `join_selection` promotes a small build side to `CollectLeft`
                // without restricting by join type -- safe in one process, but
                // Ballista runs one task per probe partition. Demote the unsafe
                // ones straight after, while `EnsureRequirements` can still add
                // the repartitions a `Partitioned` join needs.
                "join_selection" => {
                    vec![r, Arc::new(DemoteUnsafeBroadcastJoinRule::default())]
                }
                _ => vec![r],
            })
            .collect()
    }

    /// set of rules which will be executed ONCE before
    /// running standard set of physical optimizers
    fn plan_preparation_optimizers(
        plan_id_generator: Arc<AtomicUsize>,
    ) -> Vec<PhysicalOptimizerRuleRef> {
        vec![
            Arc::new(FilterPushdown::new()),
            // Needs the predicate `FilterPushdown` leaves on each scan. Runs
            // before DataFusion's own chain so its file-scan repartitioning
            // sees the pruned files.
            Arc::new(BalanceAndPruneFileGroups::new()),
            Arc::new(DelayJoinSelectionRule::new(plan_id_generator)),
            Arc::new(ChaosCreatingRule::default()),
        ]
    }

    /// Creates a session state with the given configuration and optimizer rules.
    ///
    /// # Arguments
    /// * `session_builder` - The session builder.
    /// * `physical_optimizers` - A list of physical optimizer rules.
    ///
    /// # Returns
    /// A new `SessionState` instance.
    fn create_session_state(
        builder: SessionStateBuilder,
        physical_optimizers: Vec<PhysicalOptimizerRuleRef>,
    ) -> SessionState {
        builder
            .with_physical_optimizer_rules(physical_optimizers)
            .build()
    }

    /// Recursively finds runnable exchanges in the execution plan.
    ///
    /// # Arguments
    /// * `node` - The current execution plan node.
    /// * `runnable_stages` - A mutable reference to the list of runnable stages.
    ///
    /// # Returns
    /// A boolean indicating whether the current node or its children are runnable.
    pub(super) fn find_runnable_exchanges(
        node: &Arc<dyn ExecutionPlan>,
        runnable_stages: &mut Vec<Arc<dyn ExecutionPlan>>,
    ) -> bool {
        if let Some(exchange) = node.downcast_ref::<ExchangeExec>()
            && exchange.shuffle_created()
        {
            // we found exchange which has partitions resolved or this stage is not
            // there is no need to progress any further as
            // all runnable children has been run

            false
        } else if let Some(exchange) = node.downcast_ref::<ExchangeExec>()
            && !exchange.shuffle_created()
        {
            // we found exchange which has not been resolved (run)
            // it is candidate to run if none of children is runnable

            let has_runnable_children = node
                .children()
                .into_iter()
                .any(|child| Self::find_runnable_exchanges(child, runnable_stages));

            // this exchange has NO runnable children
            // thus it can RUN
            if !has_runnable_children {
                runnable_stages.push(node.clone());
            }

            // if it had no runnable children now it is
            // runnable and has to indicate to parent
            true
        } else {
            #[allow(clippy::unnecessary_fold)]
            node.children()
                .into_iter()
                .map(|child| Self::find_runnable_exchanges(child, runnable_stages))
                .fold(false, |acc, s| acc || s) // NOTE: this one can not be changed to `any(|s| s)`
            // it has to iterate through all of them
        }
    }
}

/// Wraps stage plan with addition of references to previous stages
pub(crate) struct AdaptiveStageInfo {
    pub(crate) plan: Arc<dyn ShuffleWriter>,
    pub(crate) inputs: std::collections::HashMap<usize, StageOutput>,
}

/// Identifies a reader of a stage in the plan: its plan id and stage handle.
fn reader_key(exchange: &ExchangeExec) -> (usize, *const ()) {
    (exchange.plan_id(), exchange.stage_handle())
}

/// How many exchanges `plan` has.
fn count_exchanges(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut exchanges = 0;
    let _ = plan.apply(|node| {
        exchanges += usize::from(node.is::<ExchangeExec>());
        Ok(TreeNodeRecursion::Continue)
    });
    exchanges
}

/// The stage id of `root`, the exchange or `AdaptiveDatafusionExec` a stage's
/// plan starts at, if it has one.
fn launched_stage_id(root: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    match root.downcast_ref::<ExchangeExec>() {
        Some(exchange) => exchange.stage_id(),
        None => root
            .downcast_ref::<AdaptiveDatafusionExec>()
            .and_then(|adaptive| adaptive.stage_id()),
    }
}

/// The exchanges read by the stage whose plan starts at `root`.
fn stage_inputs(root: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    let mut inputs = vec![];
    for child in root.children() {
        let _ = child.apply(|node| {
            Ok(if node.is::<ExchangeExec>() {
                inputs.push(Arc::clone(node));
                TreeNodeRecursion::Jump
            } else {
                TreeNodeRecursion::Continue
            })
        });
    }
    inputs
}

fn as_exchange(plan: &Arc<dyn ExecutionPlan>) -> &ExchangeExec {
    plan.downcast_ref::<ExchangeExec>()
        .expect("only exchanges are reused")
}
