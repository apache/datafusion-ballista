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

//! Keeps only each window partition's top rows before the shuffle that a
//! `rank() <= K` filter reads (Spark's `InferWindowGroupLimit`).
//!
//! TPC-DS q67 ranks 384M rows within `i_category`, which has about ten values,
//! and keeps the top 100 of each. The rows are shuffled by `i_category`, so ten
//! tasks sort and rank almost all of them:
//!
//! ```text
//! FilterExec: rk <= 100
//!   BoundedWindowAggExec: rank() PARTITION BY [i_category] ORDER BY [sumsales DESC]
//!     SortExec: [i_category, sumsales DESC]
//!       RepartitionExec: Hash([i_category])     <- becomes a shuffle
//!         <input>
//! ```
//!
//! A row ranked above `K` within one input partition has at least `K` rows of
//! its window partition before it there, so it is ranked above `K` overall and
//! the filter drops it. And every row that a kept row's rank counts is before
//! it in its own input partition too, so it is ranked within `K` there and
//! kept. So ranking and filtering each input partition first, below the
//! shuffle, leaves the result unchanged, and the shuffle carries at most `K`
//! rows (plus ties) per window partition and input partition:
//!
//! ```text
//! FilterExec: rk <= 100
//!   BoundedWindowAggExec: rank() ...
//!     SortExec: [i_category, sumsales DESC]
//!       RepartitionExec: Hash([i_category])
//!         ProjectionExec: <input columns>
//!           FilterExec: rank <= 100
//!             PartitionedBoundedWindowAggExec: rank() ...   (per input partition)
//!               SortExec: [i_category, sumsales DESC], preserve_partitioning
//!                 <input>
//! ```
//!
//! The same holds for `row_number()`. Only a window with that one function is
//! rewritten: another function in the same window would see fewer rows.

use std::sync::Arc;

use ballista_core::execution_plans::PartitionedBoundedWindowAggExec;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::BoundedWindowAggExec;
use datafusion::physical_plan::{
    ExecutionPlan, Partitioning, replace_children_if_necessary,
};

/// See the [module docs](self).
#[derive(Debug, Default)]
pub struct WindowGroupLimitRule {}

impl PhysicalOptimizerRule for WindowGroupLimitRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            Ok(match rewrite(&node)? {
                Some(rewritten) => Transformed::yes(rewritten),
                None => Transformed::no(node),
            })
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "WindowGroupLimitRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The limit of a conjunct `<column index> <= K` or `< K` on a column.
fn limit_on(
    predicate: &Arc<dyn PhysicalExpr>,
) -> Option<(usize, Operator, Arc<dyn PhysicalExpr>)> {
    for conjunct in split_conjunction(predicate) {
        let Some(binary) = conjunct.downcast_ref::<BinaryExpr>() else {
            continue;
        };
        if !matches!(binary.op(), Operator::LtEq | Operator::Lt) {
            continue;
        }
        let (Some(column), Some(literal)) = (
            binary.left().downcast_ref::<Column>(),
            binary.right().downcast_ref::<Literal>(),
        ) else {
            continue;
        };
        if literal.value().is_null() {
            continue;
        }
        return Some((column.index(), *binary.op(), Arc::clone(binary.right())));
    }
    None
}

/// `node` rewritten as in the module docs, or `None` when it is not a
/// `FilterExec` of that shape or its input already has the limit.
fn rewrite(node: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(filter) = node.downcast_ref::<FilterExec>() else {
        return Ok(None);
    };
    let Some(window) = filter.input().downcast_ref::<BoundedWindowAggExec>() else {
        return Ok(None);
    };
    let [window_expr] = window.window_expr() else {
        return Ok(None);
    };
    let name = window_expr.name();
    if !(name.starts_with("rank()") || name.starts_with("row_number()")) {
        return Ok(None);
    }
    let input_width = window.input().schema().fields().len();
    let Some((column, op, bound)) = limit_on(filter.predicate()) else {
        return Ok(None);
    };
    if column != input_width {
        return Ok(None);
    }
    let Some(sort) = window.input().downcast_ref::<SortExec>() else {
        return Ok(None);
    };
    if sort.fetch().is_some() || !sort.preserve_partitioning() {
        return Ok(None);
    }
    let Some(repartition) = sort.input().downcast_ref::<RepartitionExec>() else {
        return Ok(None);
    };
    if !matches!(repartition.partitioning(), Partitioning::Hash(_, _))
        || repartition.preserve_order()
    {
        return Ok(None);
    }
    let below = repartition.input();
    if is_group_limit(below.as_ref(), window_expr.name()) {
        return Ok(None);
    }

    // Rank and filter each input partition, then drop the rank again.
    let local_sort: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(sort.expr().clone(), Arc::clone(below))
            .with_preserve_partitioning(true),
    );
    // DataFusion's window operator requires its input hash-partitioned by
    // the window's PARTITION BY; this wrapper runs it on each partition as is.
    let local_window: Arc<dyn ExecutionPlan> =
        Arc::new(PartitionedBoundedWindowAggExec::try_new(
            vec![Arc::clone(window_expr)],
            local_sort,
        )?);
    let rank_name = local_window.schema().field(input_width).name().clone();
    let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new(&rank_name, input_width)),
        op,
        bound,
    ));
    let local_filter: Arc<dyn ExecutionPlan> =
        Arc::new(FilterExec::try_new(predicate, local_window)?);
    let schema = below.schema();
    let columns: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            (
                Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>,
                f.name().clone(),
            )
        })
        .collect();
    let limited: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(columns, local_filter)?);

    let repartition =
        replace_children_if_necessary(Arc::clone(sort.input()), vec![limited])?;
    let sort =
        replace_children_if_necessary(Arc::clone(window.input()), vec![repartition])?;
    let window = replace_children_if_necessary(Arc::clone(filter.input()), vec![sort])?;
    Ok(Some(replace_children_if_necessary(
        Arc::clone(node),
        vec![window],
    )?))
}

/// Whether `plan` is the per-partition limit this rule adds, for the window
/// function `name`.
fn is_group_limit(plan: &dyn ExecutionPlan, name: &str) -> bool {
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return false;
    };
    let Some(filter) = projection.input().downcast_ref::<FilterExec>() else {
        return false;
    };
    filter
        .input()
        .downcast_ref::<PartitionedBoundedWindowAggExec>()
        .is_some_and(|w| matches!(w.window_expr(), [e] if e.name() == name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::{SessionConfig, SessionContext};

    const QUERY: &str = "SELECT * FROM ( \
        SELECT g, v, rank() OVER (PARTITION BY g ORDER BY v DESC) AS rk FROM t) \
        WHERE rk <= 3 ORDER BY g, rk, v";

    async fn context() -> Result<SessionContext> {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(4),
        );
        // Ties (v repeats) make the rank boundary non-trivial.
        ctx.sql(
            "CREATE TABLE t AS SELECT CAST(x % 3 AS INT) AS g, CAST(x % 7 AS INT) AS v \
             FROM generate_series(1, 200) AS s(x)",
        )
        .await?
        .collect()
        .await?;
        Ok(ctx)
    }

    #[tokio::test]
    async fn limits_each_partition_without_changing_the_result() -> Result<()> {
        let ctx = context().await?;
        let state = ctx.state();
        let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        let limited = WindowGroupLimitRule::default()
            .optimize(plan.clone(), state.config_options())?;
        let text = displayable(limited.as_ref()).indent(true).to_string();
        assert_eq!(
            1,
            text.matches("PartitionedBoundedWindowAggExec").count(),
            "{text}"
        );
        // Applying it again adds nothing.
        let again = WindowGroupLimitRule::default()
            .optimize(limited.clone(), state.config_options())?;
        assert_eq!(text, displayable(again.as_ref()).indent(true).to_string());

        // Executors receive the plan encoded.
        let codec = ballista_core::serde::BallistaPhysicalExtensionCodec::default();
        let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
            limited.clone(),
            &codec,
        )?;
        let limited =
            datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
                &bytes,
                state.task_ctx().as_ref(),
                &codec,
            )?;

        let expected =
            pretty_format_batches(&collect(plan, state.task_ctx()).await?)?.to_string();
        let actual = pretty_format_batches(&collect(limited, state.task_ctx()).await?)?
            .to_string();
        assert_eq!(expected, actual);
        Ok(())
    }

    #[tokio::test]
    async fn leaves_other_window_functions_alone() -> Result<()> {
        let ctx = context().await?;
        let state = ctx.state();
        let plan = ctx
            .sql(
                "SELECT * FROM (SELECT g, v, sum(v) OVER (PARTITION BY g ORDER BY v) AS s \
                 FROM t) WHERE s <= 3",
            )
            .await?
            .create_physical_plan()
            .await?;
        let before = displayable(plan.as_ref()).indent(true).to_string();
        let after =
            WindowGroupLimitRule::default().optimize(plan, state.config_options())?;
        assert_eq!(before, displayable(after.as_ref()).indent(true).to_string());
        Ok(())
    }
}
