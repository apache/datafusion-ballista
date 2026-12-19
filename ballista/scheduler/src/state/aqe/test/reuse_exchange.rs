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

//! A subplan read more than once runs its stage once (see
//! `crate::state::aqe::reuse_exchange`).

use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::aqe::SchedulerExtensions;
use crate::state::aqe::adaptive_rules::{AdaptiveRule, AdaptiveRules};
use crate::state::aqe::execution_plan::{AdaptiveDatafusionExec, ExchangeExec};
use crate::state::aqe::planner::AdaptivePlanner;
use crate::state::aqe::reuse_exchange::{Unshareable, reuse_key};
use crate::state::aqe::test::{
    mock_batch, mock_context, mock_partitions_with_statistics,
};
use crate::state::execution_graph::ExecutionGraph;
use crate::test_utils::payload::{PayloadCodec, PayloadExec};
use crate::test_utils::{
    mock_executor, revive_graph_and_complete_next_stage,
    revive_graph_and_complete_next_stage_with_executor,
};
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::protobuf::job_status;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_expr::expressions::lit;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, Partitioning, PhysicalExpr, displayable, expressions::Column,
    replace_children_if_necessary,
};
use datafusion::prelude::SessionConfig;
use datafusion::prelude::SessionContext;
use parking_lot::Mutex;
use rstest::rstest;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A common table expression read twice by a union.
const UNION: &str = "with v as (select c, sum(a) as s from t group by c) \
    select c, s from v union all select c, s from v";
/// A common table expression joined to itself.
const SELF_JOIN: &str = "with v as (select c, sum(a) as s from t group by c) \
    select x.c, x.s, y.s from v x join v y on x.c = y.c";
/// An aggregate compared with its own maximum, as TPC-H q15 does.
const Q15_SHAPE: &str = "with v as (select c, sum(a) as s from t group by c) \
    select c, s from v where s = (select max(s) from v)";
/// `random()` below the shuffle, where reading one stage would give both
/// readers the same values.
const VOLATILE: &str = "with v as (select c, sum(a * random()) as s from t group by c) \
    select c, s from v union all select c, s from v";

fn context(reuse: bool) -> SessionContext {
    let config = mock_context()
        .copied_config()
        .with_ballista_reuse_exchange_enabled(reuse);
    let ctx = SessionContext::new_with_config(config);
    ctx.register_batch("t", mock_batch().unwrap()).unwrap();
    ctx
}

async fn planner(ctx: &SessionContext, sql: &str) -> AdaptivePlanner {
    AdaptivePlanner::from_physical_sql(ctx, sql).await.unwrap()
}

async fn graph(ctx: &SessionContext, sql: &str) -> AdaptiveExecutionGraph {
    graph_with(ctx, sql, SchedulerExtensions::default()).await
}

async fn graph_with(
    ctx: &SessionContext,
    sql: &str,
    extensions: SchedulerExtensions,
) -> AdaptiveExecutionGraph {
    let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
    AdaptiveExecutionGraph::try_new(
        "scheduler",
        &"job".into(),
        "",
        ctx,
        &plan,
        0,
        extensions,
    )
    .await
    .unwrap()
}

/// Takes a plan id each time it runs, as a rule that places an exchange does.
#[derive(Debug)]
struct TakePlanId(Arc<AtomicUsize>);

impl PhysicalOptimizerRule for TakePlanId {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(plan)
    }

    fn name(&self) -> &str {
        "TakePlanId"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// An embedder whose replan rule is [`TakePlanId`].
#[derive(Debug)]
struct TakesPlanIds;

impl AdaptiveRules for TakesPlanIds {
    fn replan_rules(&self, plan_ids: Arc<AtomicUsize>) -> Vec<AdaptiveRule> {
        vec![Arc::new(TakePlanId(plan_ids))]
    }
}

/// Runs every stage of `graph` and returns how many stages ran.
fn run_to_completion(graph: &mut AdaptiveExecutionGraph) -> usize {
    let mut stages = 0;
    while !graph.is_successful() {
        revive_graph_and_complete_next_stage(graph).unwrap();
        stages += 1;
    }
    stages
}

#[rstest]
#[tokio::test]
async fn a_repeated_aggregate_runs_once(
    #[values(UNION, SELF_JOIN, Q15_SHAPE)] sql: &str,
    #[values(true, false)] reuse: bool,
) {
    let mut planner = planner(&context(reuse), sql).await;

    let stages = planner.identify_runnable_stages().unwrap().unwrap();
    assert_eq!(stages.len(), if reuse { 1 } else { 2 });
    planner
        .finalise_stage_internal(0, mock_partitions_with_statistics())
        .unwrap();

    // With reuse, both readers are resolved by the one stage, and what runs
    // next reads the aggregate, as the final stage or a broadcast of its
    // output. Without, the second copy of the aggregate is still running.
    let stages = planner.identify_runnable_stages().unwrap().unwrap();
    assert_eq!(stages.iter().any(aggregates_the_table), !reuse);
}

/// Whether `stage` is a stage of the `v` aggregate, rather than one reading it.
fn aggregates_the_table(stage: &Arc<dyn ExecutionPlan>) -> bool {
    stage
        .downcast_ref::<ExchangeExec>()
        .is_some_and(|exchange| {
            !exchange.input().children().is_empty()
                && exchange.input().children()[0].name() == "DataSourceExec"
        })
}

#[tokio::test]
async fn a_volatile_subplan_runs_for_each_reader() {
    let ctx = context(true);
    let mut planner = planner(&ctx, VOLATILE).await;
    let codec = ctx.state().config().ballista_physical_extension_codec();

    // Neither exchange can share a stage, because of its volatile expression.
    let mut runnable = Vec::new();
    AdaptivePlanner::find_runnable_exchanges(&planner.plan, &mut runnable);
    assert_eq!(runnable.len(), 2);
    for node in &runnable {
        let exchange = node.downcast_ref::<ExchangeExec>().unwrap();
        let reason = reuse_key(node, exchange, &codec).unwrap_err();
        assert!(matches!(reason, Unshareable::Volatile(_)), "{reason}");
    }

    let stages = planner.identify_runnable_stages().unwrap().unwrap();
    assert_eq!(stages.len(), 2);
}

#[rstest]
#[tokio::test]
async fn a_job_reading_an_aggregate_twice_runs_one_stage_fewer(
    #[values(UNION, SELF_JOIN, Q15_SHAPE)] sql: &str,
) {
    let without = run_to_completion(&mut graph(&context(false), sql).await);
    let with = run_to_completion(&mut graph(&context(true), sql).await);

    assert_eq!(with, without - 1);
}

#[rstest]
#[tokio::test]
async fn a_copy_of_a_job_sharing_a_stage_runs_apart_from_it(
    #[values(UNION, SELF_JOIN, Q15_SHAPE)] sql: &str,
) {
    let extensions = SchedulerExtensions {
        adaptive_rules: Some(Arc::new(TakesPlanIds)),
        ..SchedulerExtensions::default()
    };
    let mut graph = graph_with(&context(true), sql, extensions).await;
    revive_graph_and_complete_next_stage(&mut graph).unwrap();
    let plan = |graph: &AdaptiveExecutionGraph| {
        displayable(graph.planner.plan.as_ref())
            .indent(true)
            .to_string()
    };
    let stages = |graph: &dyn ExecutionGraph| {
        graph
            .stages()
            .iter()
            .map(|(stage_id, stage)| (*stage_id, stage.variant_name().to_string()))
            .collect::<BTreeMap<_, _>>()
    };
    let output_partitions = |graph: &dyn ExecutionGraph| {
        let mut partitions: Vec<_> = graph
            .output_locations()
            .into_iter()
            .map(|location| location.partition_id.partition_id)
            .collect();
        partitions.sort_unstable();
        partitions
    };
    let plan_ids = |graph: &AdaptiveExecutionGraph| {
        graph
            .planner
            .plan_id_generator
            .as_ref()
            .expect("the planner has a plan id generator")
            .load(Ordering::Relaxed)
    };
    let plan_before = plan(&graph);
    let stages_before = stages(&graph);
    let plan_ids_before = plan_ids(&graph);
    assert!(
        !graph.planner.reusable_stages.is_empty(),
        "the job shares a stage between the readers of its subquery"
    );

    let mut copy = graph.cloned();
    while !copy.is_successful() {
        revive_graph_and_complete_next_stage(copy.as_mut()).unwrap();
    }

    assert_eq!(
        plan(&graph),
        plan_before,
        "the job's plan after its copy ran"
    );
    assert_eq!(
        stages(&graph),
        stages_before,
        "the job's stages after its copy ran"
    );
    assert_eq!(
        plan_ids(&graph),
        plan_ids_before,
        "the job's plan id generator after its copy ran"
    );
    run_to_completion(&mut graph);
    assert_eq!(
        stages(&graph),
        stages(copy.as_ref()),
        "the stages of the job and its copy"
    );
    assert_eq!(
        output_partitions(&graph),
        output_partitions(copy.as_ref()),
        "the output partitions of the job and its copy"
    );

    assert!(
        matches!(
            graph.status().status,
            Some(job_status::Status::Successful(_))
        ),
        "the job succeeded"
    );
    let finished_copy = graph.cloned();
    assert_eq!(
        finished_copy.status(),
        graph.status(),
        "the status of the finished job and its copy"
    );
    assert_eq!(
        stages(finished_copy.as_ref()),
        stages(&graph),
        "the stages of the finished job and its copy"
    );
    assert_eq!(
        output_partitions(finished_copy.as_ref()),
        output_partitions(&graph),
        "the output partitions of the finished job and its copy"
    );
}

// AQE does not yet rerun a finished stage whose output was lost (#1986,
// #2539), with or without reuse, and fails the job instead. What reuse adds
// is a stage with more than one reader; losing its output fails the same way.
#[tokio::test]
async fn losing_a_shared_stage_output_fails_the_rollback() {
    let mut graph = graph(&context(true), UNION).await;
    revive_graph_and_complete_next_stage_with_executor(
        &mut graph,
        &mock_executor("a".into()),
    )
    .unwrap();
    graph.revive();

    let err = graph.reset_stages_on_lost_executor("a").unwrap_err();

    assert!(
        err.to_string().contains(
            "finished stage 0 was lost, and adaptive query execution cannot rerun"
        ),
        "{err}"
    );
}

fn exchange(plan_id: usize) -> ExchangeExec {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    exchange_over(Arc::new(EmptyExec::new(schema)), plan_id)
}

/// An exchange hash partitioning `input` on its first column.
fn exchange_over(input: Arc<dyn ExecutionPlan>, plan_id: usize) -> ExchangeExec {
    let name = input.schema().field(0).name().clone();
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&name, 0));
    ExchangeExec::new(input, Some(Partitioning::Hash(vec![key], 2)), plan_id)
}

/// A planner over a union of `exchanges`, whose only rules are `rules`.
fn planner_over(
    exchanges: Vec<ExchangeExec>,
    rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
) -> AdaptivePlanner {
    let children = exchanges
        .into_iter()
        .map(|exchange| Arc::new(exchange) as Arc<dyn ExecutionPlan>)
        .collect();
    let union = UnionExec::try_new(children).unwrap();
    let plan = Arc::new(AdaptiveDatafusionExec::new(2, union));
    let state =
        SessionStateBuilder::new().with_config(SessionConfig::new_with_ballista());
    AdaptivePlanner::try_new_with_optimizers(state, plan, "job".into(), rules).unwrap()
}

/// Counts, on each pass of the optimizer chain, the resolved exchanges it
/// sees, as the rules that react to a resolved exchange, such as join
/// selection, see them.
#[derive(Debug, Default)]
struct CountResolvedExchanges {
    passes: Mutex<Vec<usize>>,
}

impl PhysicalOptimizerRule for CountResolvedExchanges {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let mut resolved = 0;
        plan.apply(|node| {
            if node
                .downcast_ref::<ExchangeExec>()
                .is_some_and(ExchangeExec::shuffle_created)
            {
                resolved += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        self.passes.lock().push(resolved);
        Ok(plan)
    }

    fn name(&self) -> &str {
        "CountResolvedExchanges"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A planner over two identical exchanges, the second held back, so the
/// first launches on its own and the second becomes runnable later, as a
/// rule releasing a held-back stage does. Its only rule is `counter`.
fn planner_with_a_late_repeat(counter: Arc<CountResolvedExchanges>) -> AdaptivePlanner {
    planner_over(
        vec![exchange(0), exchange(1).with_inactive_stage(true)],
        vec![counter],
    )
}

/// Releases every held-back exchange of `planner`'s plan.
fn release_held_back_exchanges(planner: &mut AdaptivePlanner) {
    planner.plan = Arc::clone(&planner.plan)
        .transform_up(|node| match node.downcast_ref::<ExchangeExec>() {
            Some(exchange) if exchange.is_inactive_stage() => Ok(Transformed::yes(
                Arc::new(exchange.with_inactive_stage(false)) as Arc<dyn ExecutionPlan>,
            )),
            _ => Ok(Transformed::no(node)),
        })
        .unwrap()
        .data;
}

fn stage_ids(stages: &[Arc<dyn ExecutionPlan>]) -> Vec<Option<usize>> {
    stages
        .iter()
        .map(|stage| match stage.downcast_ref::<ExchangeExec>() {
            Some(exchange) => exchange.stage_id(),
            None => stage
                .downcast_ref::<AdaptiveDatafusionExec>()
                .and_then(AdaptiveDatafusionExec::stage_id),
        })
        .collect()
}

#[test]
fn a_repeat_launched_while_the_stage_runs_reads_it() {
    let mut planner = planner_with_a_late_repeat(Arc::default());
    let stages = planner.identify_runnable_stages().unwrap().unwrap();
    assert_eq!(stage_ids(&stages), vec![Some(0)]);

    release_held_back_exchanges(&mut planner);
    let stages = planner.identify_runnable_stages().unwrap().unwrap();

    // Stage 0 is reported once, for both readers, and no stage 1 launches.
    assert_eq!(stage_ids(&stages), vec![Some(0)]);
}

// A repeat that reads a finished stage is resolved when it would launch,
// after the rules that react to a resolved exchange, such as join selection,
// have run. The plan must be replanned, as for a stage finishing, or a stage
// can launch with a join still undecided above the repeat (TPC-DS q25, q64
// and q74).
#[test]
fn a_repeat_launched_after_the_stage_finished_reads_its_output() {
    let counter = Arc::new(CountResolvedExchanges::default());
    let mut planner = planner_with_a_late_repeat(counter.clone());
    planner.identify_runnable_stages().unwrap().unwrap();
    planner
        .finalise_stage_internal(0, mock_partitions_with_statistics())
        .unwrap();

    release_held_back_exchanges(&mut planner);
    let stages = planner.identify_runnable_stages().unwrap().unwrap();

    // Both readers are resolved, so the final stage runs next, and the rules
    // saw both resolved before it did.
    assert!(stages[0].is::<AdaptiveDatafusionExec>());
    assert_eq!(stage_ids(&stages), vec![Some(1)]);
    assert_eq!(counter.passes.lock().last(), Some(&2));
}

#[test]
fn a_repeat_of_a_dropped_stage_runs_its_own() {
    let mut planner = planner_with_a_late_repeat(Arc::default());
    planner.identify_runnable_stages().unwrap().unwrap();
    // A replan dropped stage 0 before it finished.
    planner.cancel_stage(0).unwrap();
    planner.plan = Arc::new(AdaptiveDatafusionExec::new(
        2,
        Arc::new(exchange(1).with_inactive_stage(true)),
    ));

    release_held_back_exchanges(&mut planner);
    let stages = planner.identify_runnable_stages().unwrap().unwrap();

    assert_eq!(stage_ids(&stages), vec![Some(1)]);
}

/// A planner over two identical exchanges of an embedder's operator, a
/// [`PayloadExec`] that only [`PayloadCodec`] can encode, as a client that
/// registers its codec with the scheduler and not with its session plans.
fn planner_over_an_embedders_operator() -> AdaptivePlanner {
    let exchange = |plan_id| exchange_over(PayloadExec::leaf(&["p0", "p1"]), plan_id);
    planner_over(vec![exchange(0), exchange(1)], vec![])
}

/// Stages are matched on the codec the scheduler ships them with, so an
/// embedder's stages are shared although its session has Ballista's default
/// codec, which cannot encode them.
#[rstest]
#[case::session_codec(false, 2)]
#[case::scheduler_codec(true, 1)]
fn an_embedders_stages_are_matched_with_the_scheduler_codec(
    #[case] scheduler_codec: bool,
    #[case] expected_stages: usize,
) {
    let mut planner = planner_over_an_embedders_operator();
    if scheduler_codec {
        planner = planner.with_physical_codec(Arc::new(PayloadCodec::default()));
    }

    let stages = planner.identify_runnable_stages().unwrap().unwrap();
    assert_eq!(stages.len(), expected_stages);
}

/// Stands in for an embedder's replan rule that rewrites one unstarted stage
/// (`plan_id`) by inserting a filter below its exchange.
#[derive(Debug)]
struct FilterPendingExchange(usize);

impl PhysicalOptimizerRule for FilterPendingExchange {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| match node.downcast_ref::<ExchangeExec>() {
            Some(exchange)
                if exchange.plan_id() == self.0
                    && !exchange.is_inactive_stage()
                    && exchange.stage_id().is_none()
                    && !exchange.input().is::<FilterExec>() =>
            {
                let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
                    lit(true),
                    Arc::clone(exchange.input()),
                )?);
                Ok(Transformed::yes(replace_children_if_necessary(
                    Arc::clone(&node),
                    vec![filter],
                )?))
            }
            _ => Ok(Transformed::no(node)),
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "FilterPendingExchange"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// An exchange with a distinct partition count (3 vs 2 in [`exchange`]), so it
/// does not match [`exchange`]'s reuse key.
fn twin(plan_id: usize) -> ExchangeExec {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
    ExchangeExec::new(
        Arc::new(EmptyExec::new(schema)),
        Some(Partitioning::Hash(vec![key], 3)),
        plan_id,
    )
}

// Per `reuse_exchange` module invariants (and issue 2939), matching at launch
// keys each stage after every rule of the replan chain runs. When a repeat of
// a finished stage triggers `Pass::StageReused`, twins about to launch must not
// share a stage before that replan: if a rule rewrites one twin, both must
// launch their own stages; if neither changes, they still share one stage on
// the final pass.
#[rstest]
#[case::rewritten(true, vec![Some(1), Some(2)])]
#[case::unchanged(false, vec![Some(1)])]
fn twins_found_while_sharing_a_finished_stage_match_after_the_replan(
    #[case] rewrite_second: bool,
    #[case] expected_stage_ids: Vec<Option<usize>>,
) {
    let rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = if rewrite_second {
        vec![Arc::new(FilterPendingExchange(3))]
    } else {
        vec![]
    };
    let mut planner = planner_over(
        vec![
            exchange(0),
            exchange(1).with_inactive_stage(true),
            twin(2).with_inactive_stage(true),
            twin(3).with_inactive_stage(true),
        ],
        rules,
    );
    planner.identify_runnable_stages().unwrap().unwrap();
    planner
        .finalise_stage_internal(0, mock_partitions_with_statistics())
        .unwrap();

    release_held_back_exchanges(&mut planner);
    let stages = planner.identify_runnable_stages().unwrap().unwrap();

    assert_eq!(stage_ids(&stages), expected_stage_ids);
    if rewrite_second {
        assert!(
            !stages[0]
                .downcast_ref::<ExchangeExec>()
                .unwrap()
                .input()
                .is::<FilterExec>()
        );
        assert!(
            stages[1]
                .downcast_ref::<ExchangeExec>()
                .unwrap()
                .input()
                .is::<FilterExec>()
        );
    }
}

// Per `reuse_exchange` module invariants (and `AdaptiveRules::replan_rules`),
// a repeat of a still-running stage found in the same pass as a repeat of a
// finished stage must also wait until after `Pass::StageReused` to share: if a
// replan rule rewrites the pending exchange, it must launch its own stage
// instead of inheriting the running stage's id; if unchanged, it still shares
// the running stage on the final pass.
#[rstest]
#[case::rewritten(true, vec![Some(1), Some(2)])]
#[case::unchanged(false, vec![Some(1)])]
fn a_repeat_of_a_running_stage_matches_after_the_replan(
    #[case] rewrite_repeat: bool,
    #[case] expected_stage_ids: Vec<Option<usize>>,
) {
    let rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = if rewrite_repeat {
        vec![Arc::new(FilterPendingExchange(3))]
    } else {
        vec![]
    };
    let mut planner = planner_over(
        vec![
            exchange(0),
            exchange(1).with_inactive_stage(true),
            twin(2),
            twin(3).with_inactive_stage(true),
        ],
        rules,
    );
    let initial = planner.identify_runnable_stages().unwrap().unwrap();
    assert_eq!(stage_ids(&initial), vec![Some(0), Some(1)]);
    // Stage 0 finishes while stage 1 is still running.
    planner
        .finalise_stage_internal(0, mock_partitions_with_statistics())
        .unwrap();

    release_held_back_exchanges(&mut planner);
    let stages = planner.identify_runnable_stages().unwrap().unwrap();

    assert_eq!(stage_ids(&stages), expected_stage_ids);
    if rewrite_repeat {
        assert!(
            !stages[0]
                .downcast_ref::<ExchangeExec>()
                .unwrap()
                .input()
                .is::<FilterExec>()
        );
        assert!(
            stages[1]
                .downcast_ref::<ExchangeExec>()
                .unwrap()
                .input()
                .is::<FilterExec>()
        );
    }
}
