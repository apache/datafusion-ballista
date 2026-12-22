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

//! Hooks that rewrite a query's logical plan each time it's submitted.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DFSchemaRef, Result, plan_err};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore,
};

use crate::extension::{BallistaCacheNode, SessionConfigExt};

/// Rewrites a query's logical plan each time it's submitted for distributed
/// execution.
///
/// A reused `DataFrame` or Flight SQL prepared statement runs it again on every
/// run, so it is the place to decide what should be decided when a query runs
/// rather than when it's planned, such as the version of a table to read.
/// DataFusion decides that in `TableProvider::scan`, but a Ballista job is
/// physically planned on the scheduler, possibly more than once.
///
/// Register hooks with [`SessionConfigExt::with_ballista_logical_plan_hook`].
/// They run in the order they were added.
///
/// # When it runs
///
/// Once per run, on the node that planned the query, before the plan is encoded
/// or physically planned:
///
/// - On a client, in [`BallistaQueryPlanner`], after DataFusion has optimized
///   the plan.
/// - On the scheduler, for a Flight SQL query or a Substrait plan, before the
///   scheduler optimizes the plan.
///
/// For `EXPLAIN` and `EXPLAIN ANALYZE`, hooks are given the query being
/// explained, so the output describes the plan they return.
///
/// Hooks don't run for:
///
/// - A plan the client runs itself, such as `SHOW` or a query of
///   `information_schema` alone, or a statement Flight SQL runs on the
///   scheduler itself, such as DDL, `SET`, `SHOW` or a query of
///   `information_schema` alone.
/// - A session whose query planner is replaced with
///   [`SessionConfigExt::with_ballista_query_planner`], unless that planner
///   delegates to [`BallistaQueryPlanner`] or calls
///   [`run_logical_plan_hooks`] itself.
/// - A query from a Python client. Its planner doesn't run hooks, and the
///   scheduler doesn't hook the logical plan it's sent.
/// - A physical plan submitted with [`execute_physical_plan`].
///
/// # Caches
///
/// By default `DataFrame::cache()` does nothing, so a cached frame's subplan is
/// hooked on every run like the rest of the plan. With `ballista.cache.noop` set
/// to `false`, a cache is computed once and then reused, so its subplan is
/// hooked once too:
///
/// - The first run that reaches a cache hooks its subplan as part of the plan,
///   and the cache keeps the result. If the hooks fail, it keeps nothing.
/// - Later runs submit the kept subplan, so a cache rebuilt after its data is
///   lost reads the same tables as the first build. Hooks see a childless
///   `HiddenCache` node in the cache's place, and should leave it there.
///
/// A cache keeps its subplan when the plan is hooked, even if the job then fails
/// or the physical plan is never run. `EXPLAIN` doesn't build a cache, so it
/// doesn't decide what one keeps.
///
/// A later run hooks only what is outside its caches, so a table read both
/// inside and outside a cache, or in caches first reached by different runs, can
/// be read at different versions.
///
/// # Contract
///
/// The returned plan, and each cache's subplan in it, must have the schema it had
/// before: the same columns in the same order, with the same qualifiers, names
/// and logical types. Otherwise the query fails, and the cache keeps nothing. A
/// table's schema may have changed since the query was planned, so a hook that
/// moves a scan to a newer version must have it return the columns the scan was
/// planned with, or return an error.
///
/// A client's plan is already optimized, so a `TableScan` may hold pushed-down
/// filters, a projection and a fetch, and a filter its source accepted as
/// [`TableProviderFilterPushDown::Exact`] is applied nowhere else. A hook that
/// replaces a scan's source must replace it with one that applies them the same
/// way, or the query returns wrong rows.
///
/// A plan may hold subqueries in its expressions, such as `IN`, `EXISTS` or a
/// scalar subquery. A Flight SQL plan isn't optimized yet, so it keeps every
/// one, and the optimizer can leave some in a client's plan too. A hook that
/// rewrites tables must look inside them as well, for example with
/// [`LogicalPlan::transform_up_with_subqueries`], as `transform` and `apply`
/// don't.
///
/// [`BallistaQueryPlanner`]: crate::planner::BallistaQueryPlanner
/// [`execute_physical_plan`]: crate::execution_plans::execute_physical_plan
/// [`TableProviderFilterPushDown::Exact`]: datafusion::logical_expr::TableProviderFilterPushDown::Exact
#[async_trait]
pub trait LogicalPlanHook: Debug + Send + Sync {
    /// Returns `plan` rewritten for this run. An error fails the query with it.
    async fn before_submit(
        &self,
        plan: LogicalPlan,
        session: &dyn Session,
    ) -> Result<LogicalPlan>;
}

/// Runs the [`LogicalPlanHook`]s registered in `session`'s config on `plan`, in
/// the order they were added. For `EXPLAIN` and `EXPLAIN ANALYZE`, they run on
/// the query being explained.
///
/// [`BallistaQueryPlanner`](crate::planner::BallistaQueryPlanner) and the
/// scheduler's Flight SQL backend call it on each plan they submit, and the
/// scheduler on each Substrait plan it receives. A query planner that replaces
/// `BallistaQueryPlanner` can call it the same way, so that the session's hooks
/// still run.
pub async fn run_logical_plan_hooks(
    plan: LogicalPlan,
    session: &dyn Session,
) -> Result<LogicalPlan> {
    let hooks = session.config().ballista_logical_plan_hooks();
    if hooks.is_empty() {
        return Ok(plan);
    }
    match plan {
        LogicalPlan::Explain(mut explain) => {
            let query = Arc::unwrap_or_clone(explain.plan);
            explain.plan = Arc::new(run_hooks(&hooks, query, session, false).await?);
            Ok(LogicalPlan::Explain(explain))
        }
        LogicalPlan::Analyze(mut analyze) => {
            let query = Arc::unwrap_or_clone(analyze.input);
            analyze.input = Arc::new(run_hooks(&hooks, query, session, true).await?);
            Ok(LogicalPlan::Analyze(analyze))
        }
        plan => run_hooks(&hooks, plan, session, true).await,
    }
}

/// Runs `hooks` on `plan`, hiding the caches that already keep a hooked subplan.
/// The other caches keep the subplan the hooks return if `keep` is set.
async fn run_hooks(
    hooks: &[Arc<dyn LogicalPlanHook>],
    plan: LogicalPlan,
    session: &dyn Session,
    keep: bool,
) -> Result<LogicalPlan> {
    let schema = Arc::clone(plan.schema());
    let mut cache_schemas = HashMap::new();
    let mut plan = plan
        .transform_down_with_subqueries(|node| {
            let Some(cache) = extension_node::<BallistaCacheNode>(&node) else {
                return Ok(Transformed::no(node));
            };
            if let Some(cache) = cache.with_hooked_input() {
                return Ok(Transformed::yes(extension(HiddenCache(cache))));
            }
            cache_schemas.insert(cache.cache_id().to_owned(), Arc::clone(node.schema()));
            Ok(Transformed::no(node))
        })?
        .data;

    for hook in hooks {
        plan = hook.before_submit(plan, session).await?;
    }
    check_schema(&schema, plan.schema())?;

    // Bottom-up, so that a cache's subplan is kept with the caches in it
    // already restored.
    let plan = plan.transform_up_with_subqueries(|node| {
        if let Some(HiddenCache(cache)) = extension_node(&node) {
            return Ok(Transformed::yes(extension(cache.clone())));
        }
        let Some(cache) = extension_node::<BallistaCacheNode>(&node) else {
            return Ok(Transformed::no(node));
        };
        if let Some(schema) = cache_schemas.get(cache.cache_id()) {
            check_schema(schema, node.schema())?;
        }
        if !keep {
            return Ok(Transformed::no(node));
        }
        Ok(Transformed::yes(extension(cache.keep_hooked_input())))
    })?;
    Ok(plan.data)
}

/// Fails if the hooks changed a schema's columns, by the same rule DataFusion
/// holds its optimizer to.
fn check_schema(before: &DFSchema, after: &DFSchema) -> Result<()> {
    if before.logically_equivalent_names_and_types(after) {
        return Ok(());
    }
    plan_err!("a logical plan hook changed the schema from {before:?} to {after:?}")
}

fn extension(node: impl UserDefinedLogicalNodeCore) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    })
}

/// `node` as an extension node of type `T`, if it is one.
fn extension_node<T: 'static>(node: &LogicalPlan) -> Option<&T> {
    match node {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

/// A cache that keeps a hooked subplan, standing in for it while hooks run so
/// that they don't hook the subplan again.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
struct HiddenCache(BallistaCacheNode);

impl UserDefinedLogicalNodeCore for HiddenCache {
    fn name(&self) -> &str {
        "HiddenCache"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.0.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HiddenCache: {}", self.0.cache_id())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        _inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        Ok(Self(self.0.clone()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::common::exec_err;
    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion::logical_expr::{LogicalPlanBuilder, exists, lit};
    use datafusion::prelude::{SessionConfig, col};

    use super::*;
    use crate::test_utils::logical_plan_hook::{AlwaysFail, CountCalls};

    /// Limits the plan to `self.0` rows, so the plan shows which hooks ran and
    /// in what order.
    #[derive(Debug)]
    struct Limit(usize);

    #[async_trait]
    impl LogicalPlanHook for Limit {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            LogicalPlanBuilder::from(plan)
                .limit(0, Some(self.0))?
                .build()
        }
    }

    /// Records each plan it's given, unchanged.
    #[derive(Debug, Default)]
    struct Record(Mutex<Vec<String>>);

    #[async_trait]
    impl LogicalPlanHook for Record {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            let seen = plan.display_indent().to_string();
            self.0.lock().unwrap().push(seen);
            Ok(plan)
        }
    }

    /// Fails its `self.0`th call, counting from 1, and passes every other plan
    /// through unchanged.
    #[derive(Debug)]
    struct FailCall(usize, AtomicUsize);

    impl FailCall {
        fn new(call: usize) -> Self {
            Self(call, AtomicUsize::new(0))
        }
    }

    #[async_trait]
    impl LogicalPlanHook for FailCall {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            let call = self.1.fetch_add(1, Ordering::SeqCst) + 1;
            if call == self.0 {
                return exec_err!("rejected call {call}");
            }
            Ok(plan)
        }
    }

    /// Returns `plan` from its `on_call`th call, counting from 1, and passes
    /// every other plan through unchanged.
    struct ReplaceCall {
        on_call: usize,
        plan: LogicalPlan,
        calls: AtomicUsize,
    }

    impl ReplaceCall {
        fn new(on_call: usize, plan: LogicalPlan) -> Self {
            Self {
                on_call,
                plan,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl Debug for ReplaceCall {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "ReplaceCall")
        }
    }

    #[async_trait]
    impl LogicalPlanHook for ReplaceCall {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(if call == self.on_call {
                self.plan.clone()
            } else {
                plan
            })
        }
    }

    /// Yields once, so that runs polled together interleave.
    #[derive(Debug)]
    struct Yield;

    #[async_trait]
    impl LogicalPlanHook for Yield {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            tokio::task::yield_now().await;
            Ok(plan)
        }
    }

    /// A session whose config holds `hooks`, added in order.
    fn session(hooks: Vec<Arc<dyn LogicalPlanHook>>) -> SessionState {
        let config = hooks
            .into_iter()
            .fold(SessionConfig::new(), |config, hook| {
                config.with_ballista_logical_plan_hook(hook)
            });
        SessionStateBuilder::new().with_config(config).build()
    }

    /// Runs the hooks of `session` on `plan` and returns the result.
    async fn hook(plan: &LogicalPlan, session: &SessionState) -> Result<String> {
        let plan = run_logical_plan_hooks(plan.clone(), session).await?;
        Ok(plan.display_indent().to_string())
    }

    /// Adds `hooks` to a session's config in order, then runs them on an empty
    /// plan and returns the result.
    async fn hook_empty_plan(hooks: Vec<Arc<dyn LogicalPlanHook>>) -> Result<String> {
        let plan = LogicalPlanBuilder::empty(true).build()?;
        hook(&plan, &session(hooks)).await
    }

    /// The error for hooks that change the schema of `before` to that of `after`.
    fn schema_error(before: &LogicalPlan, after: &LogicalPlan) -> String {
        format!(
            "Error during planning: a logical plan hook changed the schema from {:?} to {:?}",
            before.schema(),
            after.schema()
        )
    }

    /// `VALUES (0)`.
    fn values() -> Result<LogicalPlan> {
        LogicalPlanBuilder::values(vec![vec![lit(0i64)]])?.build()
    }

    /// `input`, cached as `cache_id`.
    fn cache(cache_id: &str, input: LogicalPlan) -> LogicalPlan {
        let node = BallistaCacheNode::new(cache_id.into(), "session".into(), input);
        LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })
    }

    /// `VALUES (0)` cached, unioned with `VALUES (0)` uncached.
    fn cached_union_uncached() -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(cache("c1", values()?))
            .union(values()?)?
            .build()
    }

    #[tokio::test]
    async fn should_leave_the_plan_alone_without_hooks() -> Result<()> {
        assert_eq!(hook_empty_plan(vec![]).await?, "EmptyRelation: rows=1");
        Ok(())
    }

    #[tokio::test]
    async fn should_run_hooks_in_the_order_they_were_added() -> Result<()> {
        let hooks: Vec<Arc<dyn LogicalPlanHook>> =
            vec![Arc::new(Limit(2)), Arc::new(Limit(1))];
        assert_eq!(
            hook_empty_plan(hooks).await?,
            "Limit: skip=0, fetch=1\n  \
             Limit: skip=0, fetch=2\n    \
             EmptyRelation: rows=1"
        );
        Ok(())
    }

    /// Hooks run on the query under `EXPLAIN` and `EXPLAIN ANALYZE`, which stay
    /// at the root of the plan.
    #[tokio::test]
    async fn should_hook_the_query_being_explained() -> Result<()> {
        let session = session(vec![Arc::new(Limit(1))]);

        for (analyze, root) in [(false, "Explain"), (true, "Analyze")] {
            let plan = LogicalPlanBuilder::empty(true)
                .explain(false, analyze)?
                .build()?;
            assert_eq!(
                hook(&plan, &session).await?,
                format!("{root}\n  Limit: skip=0, fetch=1\n    EmptyRelation: rows=1")
            );
        }
        Ok(())
    }

    /// A hook's error fails the run with that error, and the hooks after it
    /// don't run.
    #[tokio::test]
    async fn should_fail_with_a_hooks_error() {
        let record = Arc::new(Record::default());
        let hooks: Vec<Arc<dyn LogicalPlanHook>> =
            vec![Arc::new(AlwaysFail), record.clone()];
        assert_eq!(
            hook_empty_plan(hooks).await.unwrap_err().to_string(),
            "Execution error: rejected by AlwaysFail"
        );
        assert_eq!(*record.0.lock().unwrap(), Vec::<String>::new());
    }

    /// A hook must return a plan with the same columns, so one that adds or
    /// renames a column, or changes its type or qualifier, fails the run.
    #[tokio::test]
    async fn should_fail_when_a_hook_changes_the_schema() -> Result<()> {
        let select =
            |exprs: Vec<Expr>| LogicalPlanBuilder::empty(true).project(exprs)?.build();
        let plan = select(vec![lit(0i64).alias("a")])?;
        for returned in [
            select(vec![lit(0i64).alias("a"), lit(0i64).alias("b")])?,
            select(vec![lit(0i64).alias("b")])?,
            select(vec![lit(0i32).alias("a")])?,
            select(vec![lit(0i64).alias_qualified(Some("t"), "a")])?,
        ] {
            let expected = schema_error(&plan, &returned);
            let session = session(vec![Arc::new(ReplaceCall::new(1, returned))]);
            assert_eq!(
                hook(&plan, &session).await.unwrap_err().to_string(),
                expected
            );
        }
        Ok(())
    }

    /// A cache doesn't keep a subplan whose schema a hook changed, even if the
    /// whole plan's schema is the same: run 1 fails, and run 2 hooks it again.
    #[tokio::test]
    async fn should_not_keep_a_subplan_whose_schema_a_hook_changed() -> Result<()> {
        let evolved =
            LogicalPlanBuilder::values(vec![vec![lit(0i64), lit(0i64)]])?.build()?;
        let expected = schema_error(&values()?, &evolved);
        let first_column = |input| {
            LogicalPlanBuilder::from(cache("c1", input))
                .project(vec![col("column1")])?
                .build()
        };
        let session = session(vec![
            Arc::new(CountCalls::default()),
            Arc::new(ReplaceCall::new(1, first_column(evolved)?)),
        ]);
        let plan = first_column(values()?)?;

        assert_eq!(
            hook(&plan, &session).await.unwrap_err().to_string(),
            expected
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "Projection: column1\
             \n  BallistaCacheNode\
             \n    Values: (Int64(2))"
        );
        Ok(())
    }

    /// If two runs reach a cache at the same time, both hook its subplan, and
    /// both read the one kept first.
    #[tokio::test]
    async fn should_keep_one_subplan_for_concurrent_runs() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default()), Arc::new(Yield)]);
        let plan = cached_union_uncached()?;

        let (first, second) =
            tokio::join!(biased; hook(&plan, &session), hook(&plan, &session));

        assert_eq!(
            [first?, second?],
            [
                "Union\
                 \n  BallistaCacheNode\
                 \n    Values: (Int64(1))\
                 \n  Values: (Int64(1))",
                "Union\
                 \n  BallistaCacheNode\
                 \n    Values: (Int64(1))\
                 \n  Values: (Int64(2))",
            ]
        );
        Ok(())
    }

    /// The first run hooks the whole plan in one call, so a table read inside and
    /// outside a cache gets one version. The second hooks only what is outside.
    #[tokio::test]
    async fn should_hook_a_caches_subplan_on_the_first_run_only() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = cached_union_uncached()?;

        for run in [1, 2] {
            assert_eq!(
                hook(&plan, &session).await?,
                format!(
                    "Union\
                     \n  BallistaCacheNode\
                     \n    Values: (Int64(1))\
                     \n  Values: (Int64({run}))"
                )
            );
        }
        Ok(())
    }

    /// A hook sees a cache's subplan on the first run, and a `HiddenCache` in its
    /// place after that.
    #[tokio::test]
    async fn should_hide_a_cache_that_keeps_a_hooked_subplan() -> Result<()> {
        let record = Arc::new(Record::default());
        let session = session(vec![record.clone()]);
        let plan = cached_union_uncached()?;

        hook(&plan, &session).await?;
        hook(&plan, &session).await?;

        assert_eq!(
            *record.0.lock().unwrap(),
            [
                "Union\
                 \n  BallistaCacheNode\
                 \n    Values: (Int64(0))\
                 \n  Values: (Int64(0))",
                "Union\n  HiddenCache: c1\n  Values: (Int64(0))",
            ]
        );
        Ok(())
    }

    /// A cache built on one that was already hooked (1) keeps it as it was, and
    /// only the rest of its own subplan is hooked (2).
    #[tokio::test]
    async fn should_not_hook_a_nested_cache_again() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let inner = cache("inner", values()?);
        let outer_input = LogicalPlanBuilder::from(inner.clone())
            .union(values()?)?
            .build()?;
        let outer = cache("outer", outer_input);

        assert_eq!(
            hook(&inner, &session).await?,
            "BallistaCacheNode\n  Values: (Int64(1))"
        );
        for _ in 0..2 {
            assert_eq!(
                hook(&outer, &session).await?,
                "BallistaCacheNode\
                 \n  Union\
                 \n    BallistaCacheNode\
                 \n      Values: (Int64(1))\
                 \n    Values: (Int64(2))"
            );
        }
        Ok(())
    }

    /// Caches first reached inside another cache keep what they were hooked with
    /// when they are read on their own.
    #[tokio::test]
    async fn should_keep_a_nested_cache_hooked_with_the_outer_one() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let inner = cache("inner", values()?);

        assert_eq!(
            hook(&cache("outer", inner.clone()), &session).await?,
            "BallistaCacheNode\
             \n  BallistaCacheNode\
             \n    Values: (Int64(1))"
        );
        assert_eq!(
            hook(&inner, &session).await?,
            "BallistaCacheNode\n  Values: (Int64(1))"
        );
        Ok(())
    }

    /// `EXPLAIN` hooks a cache that keeps nothing yet for its own output only (1),
    /// so the first run hooks it again (2). `EXPLAIN` then shows what it keeps.
    #[tokio::test]
    async fn should_not_keep_a_subplan_hooked_for_explain() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = cache("c1", values()?);
        let explain = LogicalPlanBuilder::from(plan.clone())
            .explain(false, false)?
            .build()?;

        assert_eq!(
            hook(&explain, &session).await?,
            "Explain\n  BallistaCacheNode\n    Values: (Int64(1))"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "BallistaCacheNode\n  Values: (Int64(2))"
        );
        assert_eq!(
            hook(&explain, &session).await?,
            "Explain\n  BallistaCacheNode\n    Values: (Int64(2))"
        );
        Ok(())
    }

    /// `EXPLAIN ANALYZE` runs the query, so it decides what a cache keeps.
    #[tokio::test]
    async fn should_keep_a_subplan_hooked_for_explain_analyze() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = cache("c1", values()?);
        let analyze = LogicalPlanBuilder::from(plan.clone())
            .explain(false, true)?
            .build()?;

        assert_eq!(
            hook(&analyze, &session).await?,
            "Analyze\n  BallistaCacheNode\n    Values: (Int64(1))"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "BallistaCacheNode\n  Values: (Int64(1))"
        );
        Ok(())
    }

    /// A cache in a subquery is hooked once like any other.
    #[tokio::test]
    async fn should_hook_a_cache_in_a_subquery_once() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = LogicalPlanBuilder::from(values()?)
            .filter(exists(Arc::new(cache("c1", values()?))))?
            .build()?;

        for run in [1, 2] {
            assert_eq!(
                hook(&plan, &session).await?,
                format!(
                    "Filter: EXISTS (<subquery>)\
                     \n  Subquery:\
                     \n    BallistaCacheNode\
                     \n      Values: (Int64(1))\
                     \n  Values: (Int64({run}))"
                )
            );
        }
        Ok(())
    }

    /// A run whose hooks fail keeps nothing, so the next run hooks the cache
    /// again (2), and the one after keeps that.
    #[tokio::test]
    async fn should_hook_a_cache_again_after_its_hooks_fail() -> Result<()> {
        let session = session(vec![
            Arc::new(CountCalls::default()),
            Arc::new(FailCall::new(1)),
        ]);
        let plan = cache("c1", values()?);

        assert_eq!(
            hook(&plan, &session).await.unwrap_err().to_string(),
            "Execution error: rejected call 1"
        );
        let expected = "BallistaCacheNode\n  Values: (Int64(2))";
        assert_eq!(hook(&plan, &session).await?, expected);
        assert_eq!(hook(&plan, &session).await?, expected);
        Ok(())
    }
}
