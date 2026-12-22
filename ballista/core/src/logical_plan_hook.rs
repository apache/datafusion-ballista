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
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{
    DFSchema, DFSchemaRef, Result, internal_datafusion_err, plan_err,
};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore,
};
use futures::future::BoxFuture;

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
/// Once on each run's plan, plus once on a cache's subplan the first time a
/// run reaches the cache (see [Caches](#caches)). Hooks run on the node that
/// planned the query, before the plan is encoded or physically planned:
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
/// part of the plan and hooked on every run. With `ballista.cache.noop` set to
/// `false`, a cache is computed once and then reused, so its subplan is hooked
/// once, not on every run. The first run that reaches a cache passes the
/// cache's subplan to the hooks on its own, and the cache keeps what they
/// return. That run and every later one submit the kept subplan, so a cache
/// rebuilt after its data is lost reads the same tables as the first build. A
/// cache in a cache's subplan is hooked once in the same way, after the
/// subplan that holds it.
///
/// Each cache keeps its subplan on its own. If the hooks fail on a cache's
/// subplan, that cache keeps nothing, so the next run hooks it again. A cache
/// whose subplan was hooked keeps it even if the run fails afterwards, for
/// example because the hooks fail on another cache or the job fails. Later
/// runs then read the tables the failed run's hooks chose. The same goes for a
/// physical plan that is created but never run.
///
/// Because a cache's subplan is hooked apart from the rest of the plan, and only
/// once, one query can read a table at two versions: if it reads the table both
/// inside and outside a cache, or in two caches. The versions can differ from
/// the first run on, and drift further apart as later runs hook only what is
/// outside the caches.
///
/// `EXPLAIN` doesn't build a cache, so it doesn't decide what one keeps. It
/// shows the subplan a cache keeps, or if there is none yet, hooks the subplan
/// for its own output only.
///
/// Hooks never see inside a cache. Where a plan holds one, a hook sees a
/// childless `HiddenCache` node with the cache's schema, and the cache takes
/// its place again once every hook has run. A hook should leave that node in
/// place; if a hook drops it, the run doesn't read the cache, and the cache's
/// subplan isn't hooked.
///
/// # Contract
///
/// The returned plan must have the same schema as `plan`: the same columns in
/// the same order, with the same qualifiers, names and types. Nullability and
/// metadata may differ. A query whose hook returns any other schema fails, and
/// a cache doesn't keep such a subplan. A table's schema may have changed since
/// the query was planned, so a hook that moves a scan to a newer version must
/// have it return the columns the scan was planned with, or return an error.
///
/// A client's plan is already optimized, so a `TableScan` may hold pushed-down filters, a
/// projection and a fetch, and a filter its source accepted as
/// [`TableProviderFilterPushDown::Exact`] is applied nowhere else. A hook that
/// replaces a scan's source must replace it with one that applies them the
/// same way, or the query returns wrong rows.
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
/// the order they were added. Each cache's subplan is hooked once, as described
/// in [Caches](LogicalPlanHook#caches). For `EXPLAIN` and `EXPLAIN ANALYZE`,
/// the hooks run on the query being explained.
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
            let query = detach_caches(Arc::unwrap_or_clone(explain.plan))?;
            explain.plan = Arc::new(run_hooks(&hooks, query, session).await?);
            Ok(LogicalPlan::Explain(explain))
        }
        LogicalPlan::Analyze(mut analyze) => {
            let query = Arc::unwrap_or_clone(analyze.input);
            analyze.input = Arc::new(run_hooks(&hooks, query, session).await?);
            Ok(LogicalPlan::Analyze(analyze))
        }
        plan => run_hooks(&hooks, plan, session).await,
    }
}

/// Runs `hooks` on `plan` with each cache in it hidden. Then, for each cache
/// still in the plan, hooks the cache's input if no run has yet, and puts the
/// cache back, reading its hooked input. Boxed, as it calls itself to hook a
/// cache's input.
fn run_hooks<'a>(
    hooks: &'a [Arc<dyn LogicalPlanHook>],
    plan: LogicalPlan,
    session: &'a dyn Session,
) -> BoxFuture<'a, Result<LogicalPlan>> {
    Box::pin(async move {
        let hidden = hide_caches(plan)?;
        let mut plan = hidden.data;
        for hook in hooks {
            let schema = Arc::clone(plan.schema());
            plan = hook.before_submit(plan, session).await?;
            check_schema(hook.as_ref(), &schema, plan.schema())?;
        }
        if !hidden.transformed {
            return Ok(plan);
        }

        for cache in hidden_caches(&plan)? {
            cache
                .hook_input(|input| run_hooks(hooks, input, session))
                .await?;
        }
        restore_caches(plan)
    })
}

/// Fails if `hook` returned a plan whose columns differ from those of the plan
/// it was given in number, order, qualifier, name or type.
fn check_schema(
    hook: &dyn LogicalPlanHook,
    given: &DFSchema,
    returned: &DFSchema,
) -> Result<()> {
    let same = given.fields().len() == returned.fields().len()
        && given.iter().zip(returned.iter()).all(
            |((given_qualifier, given), (qualifier, returned))| {
                given_qualifier == qualifier
                    && given.name() == returned.name()
                    && DFSchema::datatype_is_semantically_equal(
                        given.data_type(),
                        returned.data_type(),
                    )
            },
        );
    if same {
        return Ok(());
    }
    plan_err!(
        "logical plan hook {hook:?} changed the plan's schema from [{}] to [{}]",
        describe_columns(given),
        describe_columns(returned)
    )
}

/// The qualified name and type of each column in `schema`.
fn describe_columns(schema: &DFSchema) -> String {
    schema
        .iter()
        .map(|(qualifier, field)| {
            let name = match qualifier {
                Some(qualifier) => format!("{qualifier}.{}", field.name()),
                None => field.name().clone(),
            };
            format!("{name}: {}", field.data_type())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Detaches each cache in `plan`, subqueries and other caches' inputs included,
/// so that hooking `plan` doesn't change what the original caches keep. Copies
/// of one cache still share what they keep, so they read the same input.
fn detach_caches(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut detached = HashMap::new();
    let plan = plan.transform_down_with_subqueries(|node| {
        let Some(cache) = extension_node::<BallistaCacheNode>(&node) else {
            return Ok(Transformed::no(node));
        };
        let cache = detached
            .entry(cache.cache_id().to_owned())
            .or_insert_with(|| cache.detached());
        Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(cache.clone()),
        })))
    })?;
    Ok(plan.data)
}

/// Replaces each outermost cache in `plan`, subqueries included, with a
/// [`HiddenCache`]. The result is transformed if `plan` holds a cache. A
/// `HiddenCache` has no children, so the caches inside a cache's input are
/// left for when that input is hooked.
fn hide_caches(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    plan.transform_down_with_subqueries(|node| {
        let Some(cache) = extension_node::<BallistaCacheNode>(&node) else {
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(HiddenCache(cache.clone())),
        })))
    })
}

/// Returns the caches hidden in `plan`, subqueries included. Each is a copy
/// that shares what the cache keeps.
fn hidden_caches(plan: &LogicalPlan) -> Result<Vec<BallistaCacheNode>> {
    let mut caches = vec![];
    plan.apply_with_subqueries(|node| {
        if let Some(HiddenCache(cache)) = extension_node(node) {
            caches.push(cache.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(caches)
}

/// Replaces each [`HiddenCache`] in `plan`, subqueries included, with its
/// cache, reading its hooked input.
fn restore_caches(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let Some(HiddenCache(cache)) = extension_node(&node) else {
            return Ok(Transformed::no(node));
        };
        let cache = cache.with_hooked_input().ok_or_else(|| {
            internal_datafusion_err!("cache {} was not hooked", cache.cache_id())
        })?;
        Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(cache),
        })))
    })?;
    Ok(plan.data)
}

/// `node` as an extension node of type `T`, if it is one.
fn extension_node<T: 'static>(node: &LogicalPlan) -> Option<&T> {
    match node {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

/// A cache with its input hidden, standing in for it while hooks run so that
/// they never see inside it.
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
    use datafusion::logical_expr::{EmptyRelation, LogicalPlanBuilder, exists, lit};
    use datafusion::prelude::SessionConfig;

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

    /// Replaces each `HiddenCache` with an empty relation of the same schema,
    /// so the plan no longer reads the cache.
    #[derive(Debug)]
    struct DropCaches;

    #[async_trait]
    impl LogicalPlanHook for DropCaches {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            let plan = plan.transform_up_with_subqueries(|node| {
                if extension_node::<HiddenCache>(&node).is_none() {
                    return Ok(Transformed::no(node));
                }
                Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                    EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::clone(node.schema()),
                    },
                )))
            })?;
            Ok(plan.data)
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
        for (returned, columns) in [
            (
                select(vec![lit(0i64).alias("a"), lit(0i64).alias("b")])?,
                "a: Int64, b: Int64",
            ),
            (select(vec![lit(0i64).alias("b")])?, "b: Int64"),
            (select(vec![lit(0i32).alias("a")])?, "a: Int32"),
            (
                select(vec![lit(0i64).alias_qualified(Some("t"), "a")])?,
                "t.a: Int64",
            ),
        ] {
            let session = session(vec![Arc::new(ReplaceCall::new(1, returned))]);
            let plan = select(vec![lit(0i64).alias("a")])?;
            assert_eq!(
                hook(&plan, &session).await.unwrap_err().to_string(),
                format!(
                    "Error during planning: logical plan hook ReplaceCall changed \
                     the plan's schema from [a: Int64] to [{columns}]"
                )
            );
        }
        Ok(())
    }

    /// A cache doesn't keep a subplan whose schema a hook changed: run 1 hooks
    /// the plan (1), then fails on the cache's subplan (2). Run 2 hooks the plan
    /// (3) and the cache's subplan again (4).
    #[tokio::test]
    async fn should_not_keep_a_subplan_whose_schema_a_hook_changed() -> Result<()> {
        let evolved =
            LogicalPlanBuilder::values(vec![vec![lit(0i64), lit(0i64)]])?.build()?;
        let session = session(vec![
            Arc::new(CountCalls::default()),
            Arc::new(ReplaceCall::new(2, evolved)),
        ]);
        let plan = cache("c1", values()?);

        assert_eq!(
            hook(&plan, &session).await.unwrap_err().to_string(),
            "Error during planning: logical plan hook ReplaceCall changed the \
             plan's schema from [column1: Int64] to [column1: Int64, column2: Int64]"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "BallistaCacheNode\n  Values: (Int64(4))"
        );
        Ok(())
    }

    /// Two runs that reach a cache at the same time hook its subplan once: the
    /// second waits for the first.
    #[tokio::test]
    async fn should_hook_a_cache_once_for_concurrent_runs() -> Result<()> {
        let record = Arc::new(Record::default());
        let session = session(vec![record.clone(), Arc::new(Yield)]);
        let plan = cache("c1", values()?);

        let (first, second) = tokio::join!(hook(&plan, &session), hook(&plan, &session));

        let expected = "BallistaCacheNode\n  Values: (Int64(0))";
        assert_eq!([first?, second?], [expected, expected]);
        assert_eq!(
            *record.0.lock().unwrap(),
            ["HiddenCache: c1", "HiddenCache: c1", "Values: (Int64(0))"]
        );
        Ok(())
    }

    /// The plan is hooked on every run, but the cache's subplan only on the
    /// first: run 1 hooks the plan (1), then the cache (2), and run 2 hooks
    /// only the plan (3), keeping the cache's subplan from run 1.
    #[tokio::test]
    async fn should_hook_a_caches_subplan_on_the_first_run_only() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = cached_union_uncached()?;

        assert_eq!(
            hook(&plan, &session).await?,
            "Union\
             \n  BallistaCacheNode\
             \n    Values: (Int64(2))\
             \n  Values: (Int64(1))"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "Union\
             \n  BallistaCacheNode\
             \n    Values: (Int64(2))\
             \n  Values: (Int64(3))"
        );
        Ok(())
    }

    /// A hook sees a cache as a `HiddenCache`, and the cache's subplan on its
    /// own, once.
    #[tokio::test]
    async fn should_hide_a_cache_from_the_plan_given_to_hooks() -> Result<()> {
        let record = Arc::new(Record::default());
        let session = session(vec![record.clone()]);
        let plan = cached_union_uncached()?;

        hook(&plan, &session).await?;
        hook(&plan, &session).await?;

        let plan_seen = "Union\n  HiddenCache: c1\n  Values: (Int64(0))";
        assert_eq!(
            *record.0.lock().unwrap(),
            [plan_seen, "Values: (Int64(0))", plan_seen]
        );
        Ok(())
    }

    /// A cache in a cache's subplan is hooked on its own, after the subplan
    /// that holds it: run 1 hooks the plan, which is only the outer cache (1),
    /// then the outer cache's subplan (2), then the inner cache's (3). Run 2
    /// hooks the plan only (4).
    #[tokio::test]
    async fn should_hook_a_nested_cache_on_its_own() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let outer_input = LogicalPlanBuilder::from(cache("inner", values()?))
            .union(values()?)?
            .build()?;
        let plan = cache("outer", outer_input);

        let expected = "BallistaCacheNode\
                        \n  Union\
                        \n    BallistaCacheNode\
                        \n      Values: (Int64(3))\
                        \n    Values: (Int64(2))";
        assert_eq!(hook(&plan, &session).await?, expected);
        assert_eq!(hook(&plan, &session).await?, expected);
        Ok(())
    }

    /// `EXPLAIN` hooks caches that keep nothing yet, nested ones included, for
    /// its own output (1 to 3), so the first run hooks them again (4 to 6). It
    /// then shows what they keep, and hooks only the plan (7).
    #[tokio::test]
    async fn should_not_keep_a_subplan_hooked_for_explain() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = cache("outer", cache("inner", values()?));
        let explain = LogicalPlanBuilder::from(plan.clone())
            .explain(false, false)?
            .build()?;

        assert_eq!(
            hook(&explain, &session).await?,
            "Explain\
             \n  BallistaCacheNode\
             \n    BallistaCacheNode\
             \n      Values: (Int64(3))"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "BallistaCacheNode\
             \n  BallistaCacheNode\
             \n    Values: (Int64(6))"
        );
        assert_eq!(
            hook(&explain, &session).await?,
            "Explain\
             \n  BallistaCacheNode\
             \n    BallistaCacheNode\
             \n      Values: (Int64(6))"
        );
        Ok(())
    }

    /// A cache the plan reads twice is hooked once under `EXPLAIN`, as in a run:
    /// it hooks the plan (1), then the cache's subplan (2).
    #[tokio::test]
    async fn should_hook_a_cache_read_twice_once_for_explain() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let cached = cache("c1", values()?);
        let explain = LogicalPlanBuilder::from(cached.clone())
            .union(cached)?
            .explain(false, false)?
            .build()?;

        assert_eq!(
            hook(&explain, &session).await?,
            "Explain\
             \n  Union\
             \n    BallistaCacheNode\
             \n      Values: (Int64(2))\
             \n    BallistaCacheNode\
             \n      Values: (Int64(2))"
        );
        Ok(())
    }

    /// A cache in a subquery is hidden and hooked once like any other: run 1
    /// hooks the plan (1), then the cache's subplan (2), and run 2 hooks only
    /// the plan (3).
    #[tokio::test]
    async fn should_hook_a_cache_in_a_subquery_once() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = LogicalPlanBuilder::from(values()?)
            .filter(exists(Arc::new(cache("c1", values()?))))?
            .build()?;

        assert_eq!(
            hook(&plan, &session).await?,
            "Filter: EXISTS (<subquery>)\
             \n  Subquery:\
             \n    BallistaCacheNode\
             \n      Values: (Int64(2))\
             \n  Values: (Int64(1))"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "Filter: EXISTS (<subquery>)\
             \n  Subquery:\
             \n    BallistaCacheNode\
             \n      Values: (Int64(2))\
             \n  Values: (Int64(3))"
        );
        Ok(())
    }

    /// `EXPLAIN` doesn't decide what a cache in a subquery keeps either: it
    /// hooks the plan (1) and the cache's subplan (2) for its own output, so the
    /// first run hooks both again (3, 4).
    #[tokio::test]
    async fn should_not_keep_a_subquerys_cache_hooked_for_explain() -> Result<()> {
        let session = session(vec![Arc::new(CountCalls::default())]);
        let plan = LogicalPlanBuilder::from(values()?)
            .filter(exists(Arc::new(cache("c1", values()?))))?
            .build()?;
        let explain = LogicalPlanBuilder::from(plan.clone())
            .explain(false, false)?
            .build()?;

        assert_eq!(
            hook(&explain, &session).await?,
            "Explain\
             \n  Filter: EXISTS (<subquery>)\
             \n    Subquery:\
             \n      BallistaCacheNode\
             \n        Values: (Int64(2))\
             \n    Values: (Int64(1))"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "Filter: EXISTS (<subquery>)\
             \n  Subquery:\
             \n    BallistaCacheNode\
             \n      Values: (Int64(4))\
             \n  Values: (Int64(3))"
        );
        Ok(())
    }

    /// A cache keeps its hooked subplan even if the run fails on another
    /// cache: run 1 hooks the plan (1) and `c1`'s subplan (2), then fails on
    /// `c2`'s (3). Run 2 hooks the plan (4) and only `c2`'s subplan (5).
    #[tokio::test]
    async fn should_keep_a_hooked_cache_when_another_cache_fails() -> Result<()> {
        let session = session(vec![
            Arc::new(CountCalls::default()),
            Arc::new(FailCall::new(3)),
        ]);
        let plan = LogicalPlanBuilder::from(cache("c1", values()?))
            .union(cache("c2", values()?))?
            .build()?;

        assert_eq!(
            hook(&plan, &session).await.unwrap_err().to_string(),
            "Execution error: rejected call 3"
        );
        assert_eq!(
            hook(&plan, &session).await?,
            "Union\
             \n  BallistaCacheNode\
             \n    Values: (Int64(2))\
             \n  BallistaCacheNode\
             \n    Values: (Int64(5))"
        );
        Ok(())
    }

    /// A run whose hooks fail on a cache's subplan fails, and keeps nothing,
    /// so the next run hooks the subplan again: run 1 hooks the plan, which is
    /// only the cache (1), then fails on the cache's subplan (2). Run 2 hooks
    /// the plan (3) and the cache's subplan (4), which run 3 keeps.
    #[tokio::test]
    async fn should_hook_a_cache_again_after_its_hooks_fail() -> Result<()> {
        let session = session(vec![
            Arc::new(CountCalls::default()),
            Arc::new(FailCall::new(2)),
        ]);
        let plan = cache("c1", values()?);

        assert_eq!(
            hook(&plan, &session).await.unwrap_err().to_string(),
            "Execution error: rejected call 2"
        );
        let expected = "BallistaCacheNode\n  Values: (Int64(4))";
        assert_eq!(hook(&plan, &session).await?, expected);
        assert_eq!(hook(&plan, &session).await?, expected);
        Ok(())
    }

    /// A cache a hook drops from the plan is not read, so its subplan is never
    /// hooked: each run calls the hooks once, on the plan (1, then 2).
    #[tokio::test]
    async fn should_not_hook_a_cache_a_hook_drops() -> Result<()> {
        let session =
            session(vec![Arc::new(CountCalls::default()), Arc::new(DropCaches)]);
        let plan = cached_union_uncached()?;

        for call in [1, 2] {
            assert_eq!(
                hook(&plan, &session).await?,
                format!("Union\n  EmptyRelation: rows=0\n  Values: (Int64({call}))")
            );
        }
        Ok(())
    }
}
