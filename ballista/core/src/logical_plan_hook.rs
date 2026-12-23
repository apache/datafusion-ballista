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

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{
    DFSchema, Result, plan_datafusion_err, plan_err, qualified_name,
};
use datafusion::logical_expr::{Extension, LogicalPlan, TableScan};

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
///   `information_schema` alone. The query of a client's `CREATE TABLE AS` runs
///   on the cluster, so it is hooked.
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
///   lost reads the same tables as the first build. Hooks see the cache with an
///   empty relation as its subplan.
///
/// A cache keeps its subplan when the plan is hooked, even if the job then fails,
/// never reaches the scheduler, or the physical plan is never run. A retry builds
/// the cache from that subplan, however much later it runs. Keeping it only once
/// the scheduler accepts the job would let a lost response, or two first runs at
/// once, leave a cache built from one subplan and rebuilt from another. To read
/// newer versions, call `cache()` on the original `DataFrame` again. `EXPLAIN`
/// doesn't build a cache, so it doesn't decide what one keeps.
///
/// A later run hooks only what is outside its caches, so a table read both
/// inside and outside a cache, or in caches first reached by different runs, can
/// be read at different versions.
///
/// # Contract
///
/// The returned plan must have the same schema as `plan`: the same columns in the
/// same order, with the same qualifiers, names and logical types. Otherwise the
/// query fails. A table's schema may have changed since the query was planned, so
/// a hook that moves a scan to a newer version must have it return the columns
/// the scan was planned with, or return an error. A scan's `projection` holds
/// positions in its source's schema, so look the columns up by name again when
/// replacing the source. The query fails if a scan's source doesn't return the
/// columns in the scan's `projected_schema`.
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
/// If a hook breaks this contract, the error shows it with `Debug`, so its
/// `Debug` output should be short and hold no secrets.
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

/// Runs `hooks` on `plan`, without the subplans that caches already keep. The
/// other caches keep the subplan the hooks return if `keep` is set.
async fn run_hooks(
    hooks: &[Arc<dyn LogicalPlanHook>],
    plan: LogicalPlan,
    session: &dyn Session,
    keep: bool,
) -> Result<LogicalPlan> {
    let schema = Arc::clone(plan.schema());
    let mut plan = plan
        .transform_down_with_subqueries(|node| {
            let Some(cache) = cache_node(&node) else {
                return Ok(Transformed::no(node));
            };
            Ok(match cache.without_hooked_input() {
                Some(cache) => Transformed::yes(cache_plan(cache)),
                None => Transformed::no(node),
            })
        })?
        .data;

    for hook in hooks {
        plan = hook.before_submit(plan, session).await?;
        // The rule DataFusion holds its optimizer to.
        if !schema.logically_equivalent_names_and_types(plan.schema()) {
            return plan_err!(
                "logical plan hook {hook:?} changed the schema from [{}] to [{}]",
                columns(&schema),
                columns(plan.schema())
            );
        }
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                check_scan(scan, hook)?;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }

    // Bottom-up, so that a cache's subplan is kept with the caches in it
    // already restored.
    let plan = plan.transform_up_with_subqueries(|node| {
        let Some(cache) = cache_node(&node) else {
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(cache_plan(if keep {
            cache.keep_hooked_input()
        } else {
            cache.with_hooked_input()
        })))
    })?;
    Ok(plan.data)
}

/// Fails if `scan`'s source no longer returns the columns the scan was planned
/// with. A scan refers to them by position, so it would read others in their
/// place if `hook` replaced the source with one that orders them differently.
fn check_scan(scan: &TableScan, hook: &Arc<dyn LogicalPlanHook>) -> Result<()> {
    let mut source = scan.source.schema();
    if let Some(projection) = &scan.projection {
        source = Arc::new(source.project(projection).map_err(|e| {
            plan_datafusion_err!(
                "logical plan hook {hook:?} made the scan of {} read a missing column: {e}",
                scan.table_name
            )
        })?);
    }
    let source = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &source)?;
    if !scan
        .projected_schema
        .logically_equivalent_names_and_types(&source)
    {
        return plan_err!(
            "logical plan hook {hook:?} made the scan of {} read [{}] instead of [{}]",
            scan.table_name,
            columns(&source),
            columns(&scan.projected_schema)
        );
    }
    Ok(())
}

/// The qualified name and type of each column in `schema`.
fn columns(schema: &DFSchema) -> String {
    schema
        .iter()
        .map(|(qualifier, field)| {
            let name = qualified_name(qualifier, field.name());
            format!("{name}: {}", field.data_type())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// `plan` as a `DataFrame::cache()` node, if it is one.
fn cache_node(plan: &LogicalPlan) -> Option<&BallistaCacheNode> {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

fn cache_plan(cache: BallistaCacheNode) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(cache),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::exec_err;
    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion::logical_expr::logical_plan::builder::table_source;
    use datafusion::logical_expr::{
        Expr, LogicalPlanBuilder, TableSource, cast, col, exists, lit,
    };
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

    /// Fails its first call, and passes every later plan through unchanged.
    #[derive(Debug, Default)]
    struct FailOnce(AtomicBool);

    #[async_trait]
    impl LogicalPlanHook for FailOnce {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            if self.0.swap(true, Ordering::SeqCst) {
                return Ok(plan);
            }
            exec_err!("rejected by FailOnce")
        }
    }

    /// Returns `self.0`, whatever plan it's given.
    struct Replace(LogicalPlan);

    impl Debug for Replace {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("Replace")
        }
    }

    #[async_trait]
    impl LogicalPlanHook for Replace {
        async fn before_submit(
            &self,
            _plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            Ok(self.0.clone())
        }
    }

    /// Makes every scan read `self.0`, leaving its projection as it was.
    struct Swap(Arc<dyn TableSource>);

    impl Debug for Swap {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("Swap")
        }
    }

    #[async_trait]
    impl LogicalPlanHook for Swap {
        async fn before_submit(
            &self,
            plan: LogicalPlan,
            _session: &dyn Session,
        ) -> Result<LogicalPlan> {
            let plan = plan.transform_up_with_subqueries(|node| {
                Ok(match node {
                    LogicalPlan::TableScan(mut scan) => {
                        scan.source = Arc::clone(&self.0);
                        Transformed::yes(LogicalPlan::TableScan(scan))
                    }
                    node => Transformed::no(node),
                })
            })?;
            Ok(plan.data)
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

    /// A one-row plan with the columns `exprs`.
    fn select(exprs: Vec<Expr>) -> Result<LogicalPlan> {
        LogicalPlanBuilder::empty(true).project(exprs)?.build()
    }

    /// `VALUES (0)`.
    fn values() -> Result<LogicalPlan> {
        LogicalPlanBuilder::values(vec![vec![lit(0i64)]])?.build()
    }

    /// `input`, cached as `cache_id`.
    fn cache(cache_id: &str, input: LogicalPlan) -> LogicalPlan {
        cache_plan(BallistaCacheNode::new(
            cache_id.into(),
            "session".into(),
            input,
        ))
    }

    /// `VALUES (0)` cached, unioned with `VALUES (0)` uncached.
    fn cached_union_uncached() -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(cache("c1", values()?))
            .union(values()?)?
            .build()
    }

    #[tokio::test]
    async fn should_run_hooks_in_the_order_they_were_added() -> Result<()> {
        let session = session(vec![Arc::new(Limit(2)), Arc::new(Limit(1))]);
        assert_eq!(
            hook(&values()?, &session).await?,
            "Limit: skip=0, fetch=1\
             \n  Limit: skip=0, fetch=2\
             \n    Values: (Int64(0))"
        );
        Ok(())
    }

    /// Hooks run on the query under `EXPLAIN` and `EXPLAIN ANALYZE`, which stay
    /// at the root of the plan.
    #[tokio::test]
    async fn should_hook_the_query_being_explained() -> Result<()> {
        let session = session(vec![Arc::new(Limit(1))]);

        for (analyze, root) in [(false, "Explain"), (true, "Analyze")] {
            let plan = LogicalPlanBuilder::from(values()?)
                .explain(false, analyze)?
                .build()?;
            assert_eq!(
                hook(&plan, &session).await?,
                format!("{root}\n  Limit: skip=0, fetch=1\n    Values: (Int64(0))")
            );
        }
        Ok(())
    }

    /// A hook's error fails the run with that error, and the hooks after it
    /// don't run.
    #[tokio::test]
    async fn should_fail_with_a_hooks_error() -> Result<()> {
        let record = Arc::new(Record::default());
        let session = session(vec![Arc::new(AlwaysFail), record.clone()]);

        assert_eq!(
            hook(&values()?, &session).await.unwrap_err().to_string(),
            "Execution error: rejected by AlwaysFail"
        );
        assert_eq!(*record.0.lock().unwrap(), Vec::<String>::new());
        Ok(())
    }

    /// A hook must return a plan with the same columns, so one that adds or
    /// renames a column, or changes its type or qualifier, fails the run. The
    /// error names that hook, not the ones around it.
    #[tokio::test]
    async fn should_fail_when_a_hook_changes_the_schema() -> Result<()> {
        let plan = select(vec![lit(0i64).alias("a")])?;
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
            let session = session(vec![
                Arc::new(Limit(1)),
                Arc::new(Replace(returned)),
                Arc::new(Limit(2)),
            ]);
            assert_eq!(
                hook(&plan, &session).await.unwrap_err().to_string(),
                format!(
                    "Error during planning: logical plan hook Replace changed the \
                     schema from [a: Int64] to [{columns}]"
                )
            );
        }
        Ok(())
    }

    /// A scan refers to its columns by position, so one whose source a hook
    /// replaced with another version of the table must still return the columns
    /// it was planned with, in a subquery too.
    #[tokio::test]
    async fn should_fail_when_a_scan_returns_other_columns() -> Result<()> {
        let table = |fields: &[(&str, DataType)]| {
            let fields = fields
                .iter()
                .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
                .collect::<Vec<_>>();
            table_source(&Schema::new(fields))
        };
        let (int, text) = (DataType::Int64, DataType::Utf8);
        let planned = table(&[("a", int.clone()), ("b", int.clone())]);

        for (source, error) in [
            (
                table(&[("b", int.clone()), ("a", int.clone())]),
                "Error during planning: logical plan hook Swap made the scan of t \
                 read [t.a: Int64] instead of [t.b: Int64]",
            ),
            (
                table(&[("a", int.clone()), ("b", text)]),
                "Error during planning: logical plan hook Swap made the scan of t \
                 read [t.b: Utf8] instead of [t.b: Int64]",
            ),
            (
                table(&[("a", int)]),
                "Error during planning: logical plan hook Swap made the scan of t \
                 read a missing column: Schema error: project index 1 out of bounds, \
                 max field 1",
            ),
        ] {
            let session = session(vec![Arc::new(Swap(source))]);
            let scan =
                LogicalPlanBuilder::scan("t", Arc::clone(&planned), Some(vec![1]))?
                    .build()?;
            let subquery = LogicalPlanBuilder::empty(true)
                .filter(exists(Arc::new(scan.clone())))?
                .build()?;
            for plan in [scan, subquery] {
                assert_eq!(hook(&plan, &session).await.unwrap_err().to_string(), error);
            }
        }
        Ok(())
    }

    /// A hook that changes a cache's columns, and hides it from the first run by
    /// projecting them away, fails a run that returns the cache itself.
    #[tokio::test]
    async fn should_fail_when_a_cache_keeps_other_columns() -> Result<()> {
        let planned = cache("c1", select(vec![lit(0i64).alias("a")])?);
        let LogicalPlan::Extension(node) = &planned else {
            unreachable!()
        };
        let other = select(vec![lit(0i64).alias("a"), lit(0i64).alias("b")])?;
        let widened = LogicalPlan::Extension(Extension {
            node: node.node.with_exprs_and_inputs(vec![], vec![other])?,
        });
        let first = |input| LogicalPlanBuilder::from(input).project([col("a")])?.build();

        let replace = session(vec![Arc::new(Replace(first(widened)?))]);
        hook(&first(planned.clone())?, &replace).await?;

        let session = session(vec![Arc::new(Yield)]);
        assert_eq!(
            hook(&planned, &session).await.unwrap_err().to_string(),
            "Error during planning: logical plan hook Yield changed the schema from \
             [a: Int64] to [a: Int64, b: Int64]"
        );
        Ok(())
    }

    /// Only a column's logical type must stay the same, so a hook may return
    /// `Utf8View` for `Utf8`, as a newer version of a table's reader might.
    #[tokio::test]
    async fn should_accept_another_encoding_of_the_same_logical_type() -> Result<()> {
        let plan = select(vec![lit("x").alias("a")])?;
        let returned = select(vec![cast(lit("x"), DataType::Utf8View).alias("a")])?;
        let expected = returned.display_indent().to_string();
        let session = session(vec![Arc::new(Replace(returned))]);

        assert_eq!(hook(&plan, &session).await?, expected);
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

    /// A hook sees a cache's subplan on the first run, and an empty relation in
    /// its place after that.
    #[tokio::test]
    async fn should_not_show_hooks_a_subplan_a_cache_keeps() -> Result<()> {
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
                "Union\
                 \n  BallistaCacheNode\
                 \n    EmptyRelation: rows=0\
                 \n  Values: (Int64(0))",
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

    /// A cache in a subquery is hooked once, and then hidden, like any other.
    #[tokio::test]
    async fn should_hook_a_cache_in_a_subquery_once() -> Result<()> {
        let record = Arc::new(Record::default());
        let session = session(vec![Arc::new(CountCalls::default()), record.clone()]);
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
        assert_eq!(
            *record.0.lock().unwrap(),
            [
                "Filter: EXISTS (<subquery>)\
                 \n  Subquery:\
                 \n    BallistaCacheNode\
                 \n      Values: (Int64(1))\
                 \n  Values: (Int64(1))",
                "Filter: EXISTS (<subquery>)\
                 \n  Subquery:\
                 \n    BallistaCacheNode\
                 \n      EmptyRelation: rows=0\
                 \n  Values: (Int64(2))",
            ]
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

    /// A run whose hooks fail keeps nothing, so the next run hooks the cache
    /// again (2), and the one after keeps that.
    #[tokio::test]
    async fn should_hook_a_cache_again_after_its_hooks_fail() -> Result<()> {
        let session = session(vec![
            Arc::new(CountCalls::default()),
            Arc::new(FailOnce::default()),
        ]);
        let plan = cache("c1", values()?);

        assert_eq!(
            hook(&plan, &session).await.unwrap_err().to_string(),
            "Execution error: rejected by FailOnce"
        );
        let expected = "BallistaCacheNode\n  Values: (Int64(2))";
        assert_eq!(hook(&plan, &session).await?, expected);
        assert_eq!(hook(&plan, &session).await?, expected);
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

    /// A run without hooks doesn't decide what a cache keeps, so the first run
    /// with hooks still hooks it.
    #[tokio::test]
    async fn should_not_keep_a_subplan_without_hooks() -> Result<()> {
        let plan = cache("c1", values()?);

        assert_eq!(
            hook(&plan, &session(vec![])).await?,
            "BallistaCacheNode\n  Values: (Int64(0))"
        );
        assert_eq!(
            hook(&plan, &session(vec![Arc::new(CountCalls::default())])).await?,
            "BallistaCacheNode\n  Values: (Int64(1))"
        );
        Ok(())
    }
}
