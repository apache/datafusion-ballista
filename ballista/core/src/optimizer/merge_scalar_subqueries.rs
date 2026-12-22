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

//! Computes the uncorrelated scalar subqueries of a projection that aggregate
//! the same input in one aggregate (Spark's `MergeScalarSubqueries`).
//!
//! TPC-DS q9 has 15 scalar subqueries such as
//! `(SELECT avg(ss_net_paid) FROM store_sales WHERE ss_quantity BETWEEN 1 AND 20)`,
//! each of them a full scan of `store_sales`. They differ only in the
//! aggregate and the filter, so
//!
//! ```text
//! Projection: CASE WHEN (<subquery 1>) > 409437 THEN (<subquery 2>) ...
//!   Subquery 1: Aggregate: aggr=[count(1)]
//!                 Filter: ss_quantity BETWEEN 1 AND 20
//!                   TableScan: store_sales
//!   Subquery 2: Aggregate: aggr=[avg(ss_net_paid)]
//!                 Filter: ss_quantity BETWEEN 1 AND 20
//!                   TableScan: store_sales
//!   ...
//! ```
//!
//! becomes one scan, with each filter moved into its aggregate:
//!
//! ```text
//! Projection: CASE WHEN __merged_sq_1.agg_0 > 409437 THEN __merged_sq_1.agg_1 ...
//!   Cross Join:
//!     <input>
//!     SubqueryAlias: __merged_sq_1
//!       Aggregate: aggr=[count(1) FILTER (WHERE ss_quantity BETWEEN 1 AND 20) AS agg_0,
//!                        avg(ss_net_paid) FILTER (WHERE ...) AS agg_1, ...]
//!         TableScan: store_sales
//! ```
//!
//! An aggregate without `GROUP BY` returns exactly one row, also over no rows,
//! so the cross join keeps every input row once, as the scalar subqueries did.
//! `agg(x) FILTER (WHERE p)` over the input equals `agg(x)` over the input
//! filtered by `p`, including for no matching rows (`count` is 0, the others
//! NULL).

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, Result};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    Aggregate, Expr, LogicalPlan, LogicalPlanBuilder, Projection, Subquery, and,
};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

use crate::config::BallistaConfig;

const MERGED_ALIAS: &str = "__merged_sq";

/// See the [module docs](self).
#[derive(Debug, Default)]
pub struct MergeScalarSubqueries {}

impl MergeScalarSubqueries {
    /// Creates the rule.
    pub fn new() -> Self {
        Self {}
    }
}

/// A scalar subquery of the supported shape, split into its parts.
struct Candidate {
    /// The input of the aggregate, below its filter.
    base: LogicalPlan,
    /// The aggregate, with the subquery's filter moved into it.
    aggregate: Expr,
}

/// `Projection: <one aggregate output> / Aggregate (no GROUP BY, one
/// aggregate) / [Filter] / <base>`, uncorrelated and without volatile or
/// subquery expressions.
fn candidate(subquery: &Subquery) -> Option<Candidate> {
    if !subquery.outer_ref_columns.is_empty() {
        return None;
    }
    let LogicalPlan::Projection(projection) = subquery.subquery.as_ref() else {
        return None;
    };
    let LogicalPlan::Aggregate(aggregate) = projection.input.as_ref() else {
        return None;
    };
    if !aggregate.group_expr.is_empty() || aggregate.aggr_expr.len() != 1 {
        return None;
    }
    // The projection must output the aggregate's value unchanged.
    let output = Column::from(aggregate.schema.qualified_field(0));
    match projection.expr.as_slice() {
        [Expr::Column(c)] if *c == output => {}
        [Expr::Alias(a)] if matches!(a.expr.as_ref(), Expr::Column(c) if *c == output) => {
        }
        _ => return None,
    }
    let (filter, base) = match aggregate.input.as_ref() {
        LogicalPlan::Filter(f) => (Some(f.predicate.clone()), f.input.as_ref()),
        other => (None, other),
    };
    if filter
        .as_ref()
        .is_some_and(|f| f.is_volatile() || has_subquery(f))
    {
        return None;
    }
    let agg = match &aggregate.aggr_expr[0] {
        Expr::Alias(a) => a.expr.as_ref(),
        other => other,
    };
    let Expr::AggregateFunction(af) = agg else {
        return None;
    };
    if agg.is_volatile() || has_subquery(agg) {
        return None;
    }
    let mut params = af.params.clone();
    params.filter = match (params.filter.take(), filter) {
        (Some(existing), Some(f)) => Some(Box::new(and(*existing, f))),
        (Some(existing), None) => Some(existing),
        (None, Some(f)) => Some(Box::new(f)),
        (None, None) => None,
    };
    Some(Candidate {
        base: base.clone(),
        aggregate: Expr::AggregateFunction(AggregateFunction {
            func: Arc::clone(&af.func),
            params,
        }),
    })
}

fn has_subquery(expr: &Expr) -> bool {
    expr.exists(|e| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
        ))
    })
    .unwrap_or(true)
}

impl OptimizerRule for MergeScalarSubqueries {
    fn name(&self) -> &str {
        "merge_scalar_subqueries"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Projection(projection) = plan else {
            return Ok(Transformed::no(plan));
        };
        let enabled = config
            .options()
            .extensions
            .get::<BallistaConfig>()
            .map(|c| c.merge_scalar_subqueries_enabled())
            .unwrap_or(true);
        if !enabled {
            return Ok(Transformed::no(LogicalPlan::Projection(projection)));
        }

        // The candidates of each base, in the order they first appear.
        let mut groups: Vec<(LogicalPlan, Vec<Expr>)> = vec![];
        for expr in &projection.expr {
            expr.apply(|e| {
                if let Expr::ScalarSubquery(sq) = e
                    && let Some(c) = candidate(sq)
                {
                    match groups.iter_mut().find(|(base, _)| *base == c.base) {
                        Some((_, aggs)) => {
                            if !aggs.contains(&c.aggregate) {
                                aggs.push(c.aggregate);
                            }
                        }
                        None => groups.push((c.base, vec![c.aggregate])),
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        groups.retain(|(_, aggs)| aggs.len() > 1);
        if groups.is_empty() {
            return Ok(Transformed::no(LogicalPlan::Projection(projection)));
        }

        // One aggregate per base, cross joined into the input.
        let mut input = projection.input.as_ref().clone();
        let mut replacements: HashMap<(usize, usize), Column> = HashMap::new();
        for (g, (base, aggs)) in groups.iter().enumerate() {
            let alias = config.alias_generator().next(MERGED_ALIAS);
            let named: Vec<Expr> = aggs
                .iter()
                .enumerate()
                .map(|(i, a)| a.clone().alias(format!("agg_{i}")))
                .collect();
            let merged = LogicalPlan::Aggregate(Aggregate::try_new(
                Arc::new(base.clone()),
                vec![],
                named,
            )?);
            let merged = LogicalPlanBuilder::from(merged)
                .alias(alias.clone())?
                .build()?;
            input = LogicalPlanBuilder::from(input)
                .cross_join(merged)?
                .build()?;
            for i in 0..aggs.len() {
                replacements
                    .insert((g, i), Column::new(Some(alias.clone()), format!("agg_{i}")));
            }
        }

        let mut exprs = Vec::with_capacity(projection.expr.len());
        for expr in projection.expr.iter() {
            let (qualifier, name) = expr.qualified_name();
            let rewritten = expr
                .clone()
                .transform_up(|e| {
                    let Expr::ScalarSubquery(sq) = &e else {
                        return Ok(Transformed::no(e));
                    };
                    let Some(c) = candidate(sq) else {
                        return Ok(Transformed::no(e));
                    };
                    let Some(g) = groups.iter().position(|(base, _)| *base == c.base)
                    else {
                        return Ok(Transformed::no(e));
                    };
                    let i = groups[g].1.iter().position(|a| *a == c.aggregate).unwrap();
                    Ok(Transformed::yes(Expr::Column(
                        replacements[&(g, i)].clone(),
                    )))
                })?
                .data;
            // Keep the projection's output names.
            exprs.push(
                if rewritten.qualified_name() == (qualifier.clone(), name.clone()) {
                    rewritten
                } else {
                    rewritten.alias_qualified(qualifier, name)
                },
            );
        }
        let rewritten = Projection::try_new(exprs, Arc::new(input))?;
        Ok(Transformed::yes(LogicalPlan::Projection(rewritten)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    async fn context(merge: bool) -> Result<SessionContext> {
        let mut builder = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(4))
            .with_default_features();
        if merge {
            let mut rules = datafusion::optimizer::Optimizer::default().rules;
            rules.insert(0, Arc::new(MergeScalarSubqueries::new()));
            builder = builder.with_optimizer_rules(rules);
        }
        let ctx = SessionContext::new_with_state(builder.build());
        ctx.sql(
            "CREATE TABLE t AS SELECT CAST(v AS INT) AS q, CAST(v * 3 AS DOUBLE) AS x \
             FROM generate_series(1, 100) AS s(v)",
        )
        .await?
        .collect()
        .await?;
        ctx.sql("CREATE TABLE r AS VALUES (1), (2)")
            .await?
            .collect()
            .await?;
        Ok(ctx)
    }

    const QUERY: &str = "SELECT column1, \
        CASE WHEN (SELECT count(*) FROM t WHERE q BETWEEN 1 AND 20) > 10 \
             THEN (SELECT avg(x) FROM t WHERE q BETWEEN 1 AND 20) \
             ELSE (SELECT avg(x) FROM t WHERE q BETWEEN 1 AND 20) + 1 END AS b1, \
        (SELECT count(*) FROM t WHERE q > 1000), \
        (SELECT max(x) FROM t WHERE q > 1000) AS none \
        FROM r ORDER BY column1";

    #[tokio::test]
    async fn merges_without_changing_the_result() -> Result<()> {
        let merged = context(true).await?.sql(QUERY).await?;
        let plan = merged.clone().into_optimized_plan()?;
        let scans = plan
            .display_indent()
            .to_string()
            .lines()
            .filter(|l| l.trim_start().starts_with("TableScan: t"))
            .count();
        assert_eq!(1, scans, "{}", plan.display_indent());
        let expected = context(false).await?.sql(QUERY).await?;
        assert_eq!(expected.schema(), merged.schema());
        assert_eq!(
            pretty_format_batches(&expected.collect().await?)?.to_string(),
            pretty_format_batches(&merged.collect().await?)?.to_string()
        );
        Ok(())
    }

    #[tokio::test]
    async fn leaves_a_single_or_correlated_subquery_alone() -> Result<()> {
        let ctx = context(true).await?;
        for sql in [
            "SELECT (SELECT count(*) FROM t WHERE q < 5) FROM r",
            "SELECT (SELECT count(*) FROM t WHERE q = r.column1), \
                    (SELECT max(x) FROM t WHERE q = r.column1) FROM r",
        ] {
            let plan = ctx.sql(sql).await?.into_optimized_plan()?;
            assert!(
                !plan.display_indent().to_string().contains(MERGED_ALIAS),
                "{}",
                plan.display_indent()
            );
        }
        Ok(())
    }
}
