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

use crate::state::aqe::execution_plan::{DynamicJoinSelectionExec, ExchangeExec};
use ballista_core::config::BallistaConfig;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::JoinType;
use datafusion::common::ScalarValue;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{ColumnStatistics, NullEquality, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::StatisticsArgs;
use datafusion::physical_plan::aggregates::AggregateExec;
#[allow(deprecated)]
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsContext;
use datafusion::physical_plan::{
    ChildSatisfactionOptions, replace_children_if_necessary,
};
use std::cmp::Ordering;
use std::sync::Arc;

macro_rules! is_empty_exec {
    ($e:expr) => {
        $e.downcast_ref::<EmptyExec>().is_some()
    };
}

macro_rules! empty_exec {
    ($e:expr) => {
        Ok(Transformed::yes(Arc::new(
            EmptyExec::new($e.schema())
                .with_partitions($e.properties().output_partitioning().partition_count()),
        )))
    };
}

/// Holding information about the subsequent join operation
pub struct JoinInfo<'a> {
    pub join_type: JoinType,
    pub left: &'a Arc<dyn ExecutionPlan>,
    pub right: &'a Arc<dyn ExecutionPlan>,
    pub schema: SchemaRef,
    /// True when the join carries an embedded projection, in which case its
    /// output schema no longer maps positionally onto the input schemas.
    pub has_projection: bool,
}

/// This is [datafusion::optimizer::propagate_empty_relation::PropagateEmptyRelation] rule with difference
/// it has been implemented for physical plan
// TODO we need to decide if we want to use this rule
//      with empty exec or we should make empty exchange (to be decided)
//      if we keep it on empty exec we need additional rule
#[derive(Debug, Clone, Default)]
pub struct PropagateEmptyExecRule {}

impl PropagateEmptyExecRule {
    #[allow(deprecated)]
    fn transform(
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Transformed<Arc<dyn ExecutionPlan>>> {
        if let Some(filter) = plan.downcast_ref::<FilterExec>()
            && is_empty_exec!(filter.input())
        {
            // A FilterExec may carry an embedded projection, so its schema can
            // differ from its input's — build a fresh EmptyExec instead of
            // reusing the input.
            empty_exec!(filter)
        } else if let Some(coalesce) = plan.downcast_ref::<CoalesceBatchesExec>()
            && is_empty_exec!(coalesce.input())
        {
            Ok(Transformed::yes(coalesce.input().clone()))
        } else if let Some(exchange) = plan.downcast_ref::<ExchangeExec>()
            && is_empty_exec!(exchange.input())
        {
            // Keep the exchange's output partitioning: parents were planned
            // against it, and the stats-based exchange arm below preserves it
            // the same way.
            empty_exec!(exchange)
        } else if let Some(projection) = plan.downcast_ref::<ProjectionExec>()
            && is_empty_exec!(projection.input())
        {
            empty_exec!(projection)
        } else if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>()
            && is_empty_exec!(limit.input())
        {
            Ok(Transformed::yes(limit.input().clone()))
        } else if let Some(limit) = plan.downcast_ref::<LocalLimitExec>()
            && is_empty_exec!(limit.input())
        {
            Ok(Transformed::yes(limit.input().clone()))
        } else if let Some(aggregation) = plan.downcast_ref::<AggregateExec>()
            && is_empty_exec!(aggregation.input())
            // An aggregate with no GROUP BY emits exactly one row even over zero
            // input rows (`sum` -> NULL, `count` -> 0), so it must be preserved.
            && !aggregation.group_expr().is_empty()
            // Same for the empty grouping set `()` of GROUPING SETS/ROLLUP/CUBE:
            // an all-true null mask is the grand-total group, which also emits
            // one row over empty input. Mirrors `has_empty_grouping_set` in
            // DataFusion's logical PropagateEmptyRelation rule.
            && !aggregation
                .group_expr()
                .groups()
                .iter()
                .any(|group| group.iter().all(|&null_masked| null_masked))
        {
            empty_exec!(aggregation)
        } else if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
            && is_empty_exec!(repartition.input())
        {
            empty_exec!(repartition)
        } else if let Some(coalesce_partition) =
            plan.downcast_ref::<CoalescePartitionsExec>()
            && is_empty_exec!(coalesce_partition.input())
        {
            empty_exec!(coalesce_partition)
        } else if let Some(sort_preserving_merge) =
            plan.downcast_ref::<SortPreservingMergeExec>()
            && is_empty_exec!(sort_preserving_merge.input())
        {
            empty_exec!(sort_preserving_merge)
        } else if keys_never_match(&plan) {
            empty_exec!(plan)
        } else if let Some(join) = as_join(&plan) {
            let left_empty = is_guaranteed_empty(join.left);
            let right_empty = is_guaranteed_empty(join.right);

            let left_field_count = join.left.schema().fields.len();

            // Rewrites that keep one input alive assume the join schema maps
            // positionally onto the input schemas; an embedded projection
            // breaks that, so those arms must not fire. Arms that produce an
            // EmptyExec use the join's own (projected) schema and stay safe.
            let no_projection = !join.has_projection;

            // Checking whether join would produce an empty result
            match join.join_type {
                JoinType::Inner if left_empty || right_empty => empty_exec!(plan),
                JoinType::Left if left_empty => empty_exec!(plan),
                // Left Join with empty right: all left rows survive
                // with NULLs for right columns.
                JoinType::Left if right_empty && no_projection => {
                    Ok(Transformed::yes(build_null_padded_projection(
                        Arc::clone(join.left),
                        join.schema,
                        left_field_count,
                        true,
                    )?))
                }
                JoinType::Right if right_empty => empty_exec!(plan),
                // Right Join with empty left: all right rows survive
                // with NULLs for left columns.
                JoinType::Right if left_empty && no_projection => {
                    Ok(Transformed::yes(build_null_padded_projection(
                        Arc::clone(join.right),
                        join.schema,
                        left_field_count,
                        false,
                    )?))
                }
                JoinType::LeftSemi if left_empty || right_empty => empty_exec!(plan),
                JoinType::RightSemi if left_empty || right_empty => empty_exec!(plan),
                JoinType::LeftAnti if left_empty => empty_exec!(plan),
                JoinType::LeftAnti if right_empty && no_projection => {
                    Ok(Transformed::yes((*join.left).clone()))
                }
                JoinType::RightAnti if right_empty => empty_exec!(plan),
                JoinType::RightAnti if left_empty && no_projection => {
                    Ok(Transformed::yes((*join.right).clone()))
                }
                // Return empty if both sides are empty
                JoinType::Full if left_empty && right_empty => empty_exec!(plan),
                // For Full Join, if one side is empty, replace with a
                // Projection that null-pads the empty side's columns.
                JoinType::Full
                    if right_empty
                        && no_projection
                        && is_guaranteed_non_empty(join.left) =>
                {
                    Ok(Transformed::yes(build_null_padded_projection(
                        Arc::clone(join.left),
                        join.schema.clone(),
                        left_field_count,
                        true,
                    )?))
                }
                JoinType::Full
                    if left_empty
                        && no_projection
                        && is_guaranteed_non_empty(join.right) =>
                {
                    Ok(Transformed::yes(build_null_padded_projection(
                        Arc::clone(join.right),
                        join.schema.clone(),
                        left_field_count,
                        false,
                    )?))
                }
                _ => Ok(Transformed::no(plan)),
            }
        } else if let Some(exchange) = plan.downcast_ref::<ExchangeExec>() {
            let stats =
                StatisticsContext::new().compute(exchange, &StatisticsArgs::new())?;
            match stats.num_rows {
                Precision::Exact(0) => empty_exec!(plan),
                _ => Ok(Transformed::no(plan)),
            }
        }
        // TODO: implement others
        else {
            Ok(Transformed::no(plan))
        }
    }

    /// Rewrites `plan` bottom-up with [`Self::transform`], except below a
    /// parent that [`Self::transform`] keeps: there a child whose rewrite no
    /// longer satisfies the parent's required input distribution stays as it
    /// was, without the rewrites inside it.
    ///
    /// [`EmptyExec`] reports `UnknownPartitioning`, so it does not satisfy a
    /// hash distribution that the exchange it replaced did. Under a parent
    /// that requires one, such as a partitioned join or a window,
    /// `EnsureRequirements` would add a hash repartition over the
    /// [`EmptyExec`], and `DistributedExchangeRule` would turn that into a new
    /// stage on every replan.
    fn propagate(
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let originals: Vec<_> = plan.children().into_iter().cloned().collect();
        if originals.is_empty() {
            return Ok(Self::transform(plan)?.data);
        }
        let rewritten = originals
            .iter()
            .cloned()
            .map(Self::propagate)
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        let result = Self::transform(replace_children_if_necessary(plan, rewritten)?)?;
        if result.transformed {
            return Ok(result.data);
        }
        let plan = result.data;
        let required = plan.input_distribution_requirements();
        let satisfies = |index, child: &Arc<dyn ExecutionPlan>| {
            // `EnsureRequirements` accepts a child hash-partitioned on a subset of the
            // required keys only in some cases. A subset always counts here, so
            // `original` passes whenever `EnsureRequirements` could have accepted it.
            let options = ChildSatisfactionOptions::new().with_allow_subset(true);
            required
                .child_satisfaction(index, child.as_ref(), options)
                .map(|satisfaction| satisfaction.is_satisfied())
        };
        let children = originals
            .into_iter()
            .zip(plan.children().into_iter().cloned())
            .enumerate()
            .map(|(index, (original, rewritten))| {
                let lost = satisfies(index, &original)? && !satisfies(index, &rewritten)?;
                Ok(if lost { original } else { rewritten })
            })
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        // Returns `plan` itself when no child went back to its original.
        replace_children_if_necessary(plan, children)
    }
}
impl PhysicalOptimizerRule for PropagateEmptyExecRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let bc = config
            .extensions
            .get::<BallistaConfig>()
            .cloned()
            .unwrap_or_default();
        if !bc.propagate_empty_enabled() {
            Ok(plan)
        } else {
            Self::propagate(plan)
        }
    }

    fn name(&self) -> &str {
        "PropagateEmptyExecRule"
    }

    fn schema_check(&self) -> bool {
        false
    }
}

/// Extracting the physical join information from the incoming [ExecutionPlan]
pub fn as_join(plan: &Arc<dyn ExecutionPlan>) -> Option<JoinInfo<'_>> {
    let any = plan.as_ref();

    if let Some(join) = any.downcast_ref::<HashJoinExec>() {
        return Some(JoinInfo {
            join_type: join.join_type,
            left: join.left(),
            right: join.right(),
            schema: join.schema(),
            has_projection: join.contains_projection(),
        });
    }
    if let Some(join) = any.downcast_ref::<SortMergeJoinExec>() {
        return Some(JoinInfo {
            join_type: join.join_type,
            left: join.left(),
            right: join.right(),
            schema: join.schema(),
            has_projection: join.projection.is_some(),
        });
    }

    None
}

/// Whether an inner or semi join can't match any row: for some key pair, the
/// exact ranges measured on the finished shuffles feeding the join don't
/// overlap.
fn keys_never_match(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let (join_type, left, right, on, null_equality) =
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            (
                *join.join_type(),
                join.left(),
                join.right(),
                join.on(),
                join.null_equality(),
            )
        } else if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
            (
                join.join_type(),
                join.left(),
                join.right(),
                join.on(),
                join.null_equality(),
            )
        } else if let Some(join) = plan.downcast_ref::<DynamicJoinSelectionExec>() {
            (
                join.join_type,
                &join.left,
                &join.right,
                join.on.as_slice(),
                join.null_equality,
            )
        } else {
            return false;
        };
    if !matches!(
        join_type,
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
    ) || null_equality != NullEquality::NullEqualsNothing
    {
        return false;
    }
    let (Some(left_stats), Some(right_stats)) =
        (shuffle_statistics(left), shuffle_statistics(right))
    else {
        return false;
    };
    on.iter().any(|(left_key, right_key)| {
        let (Some(left_key), Some(right_key)) = (
            left_key.downcast_ref::<Column>(),
            right_key.downcast_ref::<Column>(),
        ) else {
            return false;
        };
        match (
            left_stats.column_statistics.get(left_key.index()),
            right_stats.column_statistics.get(right_key.index()),
        ) {
            (Some(left), Some(right)) => ranges_disjoint(left, right),
            _ => false,
        }
    })
}

/// The statistics of `plan` if it is a shuffle that has finished, whose column
/// ranges were measured over every row it wrote.
fn shuffle_statistics(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<Statistics>> {
    let exchange = plan.downcast_ref::<ExchangeExec>()?;
    if !exchange.shuffle_created() {
        return None;
    }
    StatisticsContext::new()
        .compute(exchange, &StatisticsArgs::new())
        .ok()
}

fn ranges_disjoint(left: &ColumnStatistics, right: &ColumnStatistics) -> bool {
    let (
        Precision::Exact(left_min),
        Precision::Exact(left_max),
        Precision::Exact(right_min),
        Precision::Exact(right_max),
    ) = (
        &left.min_value,
        &left.max_value,
        &right.min_value,
        &right.max_value,
    )
    else {
        return false;
    };
    left_max.partial_cmp(right_min) == Some(Ordering::Less)
        || right_max.partial_cmp(left_min) == Some(Ordering::Less)
}

/// Getting sure that incoming plan (either from left or right) is empty
///
/// Note that when we have [Precision::Absent] it means we know nothing about the value
/// Hence we can't decide whether it is empty
pub fn is_guaranteed_empty(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let Ok(stats) =
        StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())
    else {
        return false;
    };

    match stats.num_rows {
        Precision::Exact(n) => n == 0,
        _ => false,
    }
}

/// Companion function for branching
///
/// Returns true only when we have exact stats confirming the plan is non-empty.
/// Precision::Absent means we know nothing — we cannot claim non-empty.
pub fn is_guaranteed_non_empty(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let Ok(stats) =
        StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())
    else {
        return false;
    };

    match stats.num_rows {
        Precision::Exact(n) => n > 0,
        _ => false,
    }
}

/// Building a projection out of the other part of join
/// Casting all of it's non-matching columns to NULL
/// Thus keeping the schema in tact
///
/// Inspired by logcal plan null-padded projection in DataFusion
///
/// # Example
///
/// For a `LEFT JOIN` where the right side is empty:
/// ```text
/// Left Join (orders.id = returns.order_id)        Projection(orders.id, orders.amount,
///   ├── TableScan: orders                   =>      CAST(NULL AS Int64) AS order_id,
///   └── EmptyRelation                               CAST(NULL AS Utf8) AS reason)
///                                                   └── TableScan: orders
/// ```
pub fn build_null_padded_projection(
    surviving_exec: Arc<dyn ExecutionPlan>,
    join_schema: SchemaRef,
    left_field_count: usize,
    empty_side_is_right: bool,
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let surviving_schema = surviving_exec.schema();

    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = join_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let on_empty_side = if empty_side_is_right {
                i >= left_field_count
            } else {
                i < left_field_count
            };

            let expr: Arc<dyn PhysicalExpr> = if on_empty_side {
                // Replace empty side with a typed NULL literal
                Arc::new(Literal::new(ScalarValue::try_from(field.data_type())?))
            } else {
                // Map surviving side column by position within surviving schema.
                // When empty_side_is_right - the surviving side is left
                // when empty_side_is_right is false - the surviving side is right
                // (index i - left_field_count).
                let col_idx = if empty_side_is_right {
                    i
                } else {
                    i - left_field_count
                };
                Arc::new(Column::new(surviving_schema.field(col_idx).name(), col_idx))
            };

            Ok((expr, field.name().clone()))
        })
        .collect::<datafusion::error::Result<_>>()?;

    Ok(Arc::new(ProjectionExec::try_new(exprs, surviving_exec)?))
}
#[cfg(test)]
mod tests {
    use super::*;

    use crate::state::aqe::test::mock_partitions_with_size;
    use crate::state::aqe::test::stats_table::sized_statistics;
    use crate::state::aqe::test::{statistics_exec, unknown_statistics_exec};
    use datafusion::physical_plan::Partitioning;
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        common::{JoinType, NullEquality, ScalarValue},
        physical_expr::aggregate::AggregateExprBuilder,
        physical_plan::{
            aggregates::{AggregateMode, PhysicalGroupBy},
            expressions::{Column, Literal},
            joins::PartitionMode,
            test::exec::StatisticsExec,
        },
    };

    /// Helpers
    pub fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]))
    }

    pub fn empty_stats_exec() -> Arc<dyn ExecutionPlan> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        statistics_exec(sized_statistics(&schema, 0, 0), &schema)
    }

    pub fn non_empty_stats_exec() -> Arc<dyn ExecutionPlan> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        statistics_exec(sized_statistics(&schema, 100, 800), &schema)
    }

    pub fn unknown_stats_exec() -> Arc<dyn ExecutionPlan> {
        unknown_statistics_exec(&Schema::new(vec![Field::new(
            "a",
            DataType::Int32,
            true,
        )]))
    }

    pub fn join_on() -> Vec<(
        Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    )> {
        vec![(Arc::new(Column::new("a", 0)), Arc::new(Column::new("a", 0)))]
    }

    pub fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                join_on(),
                None,
                &join_type,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    pub fn sort_merge_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        let sort_options = vec![Default::default()];
        Arc::new(
            SortMergeJoinExec::try_new(
                left,
                right,
                join_on(),
                None,
                join_type,
                sort_options,
                NullEquality::NullEqualsNothing,
            )
            .unwrap(),
        )
    }

    /// Assert the result is an EmptyExec.
    fn assert_empty(result: &Arc<dyn ExecutionPlan>) {
        assert!(
            result.downcast_ref::<EmptyExec>().is_some(),
            "expected EmptyExec, got {:?}",
            result.name()
        );
    }

    /// Assert the result is a ProjectionExec (null-padded surviving side).
    fn assert_projection(result: &Arc<dyn ExecutionPlan>) {
        assert!(
            result.downcast_ref::<ProjectionExec>().is_some(),
            "expected ProjectionExec, got {:?}",
            result.name()
        );
    }

    /// Assert the result is neither EmptyExec nor ProjectionExec —
    /// i.e. the join was left untouched.
    fn assert_untouched(result: &Arc<dyn ExecutionPlan>) {
        assert!(
            result.downcast_ref::<EmptyExec>().is_none()
                && result.downcast_ref::<ProjectionExec>().is_none(),
            "expected join to be untouched, got {:?}",
            result.name()
        );
    }

    fn transform(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        PropagateEmptyExecRule::transform(plan).unwrap().data
    }

    // ── is_guaranteed_empty ──────────────────────────────────────────────────

    #[test]
    fn guaranteed_empty_exact_zero() {
        assert!(is_guaranteed_empty(&empty_stats_exec()));
    }

    #[test]
    fn guaranteed_empty_non_zero() {
        assert!(!is_guaranteed_empty(&non_empty_stats_exec()));
    }

    #[test]
    fn guaranteed_empty_unknown_stats() {
        // Precision::Absent — must NOT claim empty; we know nothing
        assert!(!is_guaranteed_empty(&unknown_stats_exec()));
    }

    #[test]
    fn guaranteed_empty_literal_empty_exec() {
        let plan = Arc::new(EmptyExec::new(schema())) as Arc<dyn ExecutionPlan>;
        assert!(is_guaranteed_empty(&plan));
    }

    // ── as_join ──────────────────────────────────────────────────────────────

    #[test]
    fn as_join_recognises_hash_join() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Inner,
        );
        let info = as_join(&plan);
        assert!(info.is_some());
        assert_eq!(info.unwrap().join_type, JoinType::Inner);
    }

    #[test]
    fn as_join_recognises_sort_merge_join() {
        let plan = sort_merge_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Left,
        );
        let info = as_join(&plan);
        assert!(info.is_some());
        assert_eq!(info.unwrap().join_type, JoinType::Left);
    }

    #[test]
    fn as_join_returns_none_for_non_join() {
        assert!(as_join(&non_empty_stats_exec()).is_none());
    }

    // ── Inner join ───────────────────────────────────────────────────────────

    #[test]
    fn inner_left_empty_eliminated() {
        let plan = hash_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn inner_right_empty_eliminated() {
        let plan = hash_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn inner_both_empty_eliminated() {
        let plan = hash_join(empty_stats_exec(), empty_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn inner_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Inner,
        );
        assert_untouched(&transform(plan));
    }

    // ── Left join ────────────────────────────────────────────────────────────

    #[test]
    fn left_join_left_empty_eliminated() {
        let plan = hash_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Left);
        assert_empty(&transform(plan));
    }

    #[test]
    fn left_join_right_empty_produces_null_padded_projection() {
        // All left rows survive; right columns become NULLs — must be a ProjectionExec
        let plan = hash_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Left);
        assert_projection(&transform(plan));
    }

    #[test]
    fn left_join_right_empty_schema_matches_join_schema() {
        let plan = hash_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Left);
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn left_join_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Left,
        );
        assert_untouched(&transform(plan));
    }

    // ── Right join ───────────────────────────────────────────────────────────

    #[test]
    fn right_join_right_empty_eliminated() {
        let plan = hash_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Right);
        assert_empty(&transform(plan));
    }

    #[test]
    fn right_join_left_empty_produces_null_padded_projection() {
        // All right rows survive; left columns become NULLs — must be a ProjectionExec
        let plan = hash_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Right);
        assert_projection(&transform(plan));
    }

    #[test]
    fn right_join_left_empty_schema_matches_join_schema() {
        let plan = hash_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Right);
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn right_join_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Right,
        );
        assert_untouched(&transform(plan));
    }

    // ── Full join ────────────────────────────────────────────────────────────

    #[test]
    fn full_join_both_empty_eliminated() {
        let plan = hash_join(empty_stats_exec(), empty_stats_exec(), JoinType::Full);
        assert_empty(&transform(plan));
    }

    #[test]
    fn full_join_right_empty_produces_null_padded_projection() {
        // Left rows survive; right columns become NULLs
        let plan = hash_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Full);
        assert_projection(&transform(plan));
    }

    #[test]
    fn full_join_right_empty_schema_matches_join_schema() {
        let plan = hash_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Full);
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn full_join_left_empty_produces_null_padded_projection() {
        // Right rows survive; left columns become NULLs
        let plan = hash_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Full);
        assert_projection(&transform(plan));
    }

    #[test]
    fn full_join_left_empty_schema_matches_join_schema() {
        let plan = hash_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Full);
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn full_join_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Full,
        );
        assert_untouched(&transform(plan));
    }

    // ── LeftSemi / RightSemi ─────────────────────────────────────────────────

    #[test]
    fn left_semi_left_empty_eliminated() {
        let plan = hash_join(
            empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::LeftSemi,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn left_semi_right_empty_eliminated() {
        let plan = hash_join(
            non_empty_stats_exec(),
            empty_stats_exec(),
            JoinType::LeftSemi,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn left_semi_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::LeftSemi,
        );
        assert_untouched(&transform(plan));
    }

    #[test]
    fn right_semi_left_empty_eliminated() {
        let plan = hash_join(
            empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::RightSemi,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn right_semi_right_empty_eliminated() {
        let plan = hash_join(
            non_empty_stats_exec(),
            empty_stats_exec(),
            JoinType::RightSemi,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn right_semi_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::RightSemi,
        );
        assert_untouched(&transform(plan));
    }

    // ── LeftAnti / RightAnti ─────────────────────────────────────────────────

    #[test]
    fn left_anti_left_empty_eliminated() {
        let plan = hash_join(
            empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::LeftAnti,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn left_anti_right_empty_returns_left_child() {
        // Empty right means no rows are excluded — the result IS the left child
        let left = non_empty_stats_exec();
        let plan = hash_join(Arc::clone(&left), empty_stats_exec(), JoinType::LeftAnti);
        let result = transform(plan);
        // Should be the left child itself, not wrapped in anything
        assert!(result.downcast_ref::<StatisticsExec>().is_some());
    }

    #[test]
    fn left_anti_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::LeftAnti,
        );
        assert_untouched(&transform(plan));
    }

    #[test]
    fn right_anti_right_empty_eliminated() {
        let plan = hash_join(
            non_empty_stats_exec(),
            empty_stats_exec(),
            JoinType::RightAnti,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn right_anti_left_empty_returns_right_child() {
        // Empty left means no rows are excluded — the result IS the right child
        let right = non_empty_stats_exec();
        let plan = hash_join(empty_stats_exec(), Arc::clone(&right), JoinType::RightAnti);
        let result = transform(plan);
        assert!(result.downcast_ref::<StatisticsExec>().is_some());
    }

    #[test]
    fn right_anti_neither_empty_untouched() {
        let plan = hash_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::RightAnti,
        );
        assert_untouched(&transform(plan));
    }

    // ── SortMergeJoin — mirrors the HashJoin matrix ──────────────────────────

    #[test]
    fn smj_inner_left_empty_eliminated() {
        let plan =
            sort_merge_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn smj_inner_right_empty_eliminated() {
        let plan =
            sort_merge_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn smj_left_join_left_empty_eliminated() {
        let plan =
            sort_merge_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Left);
        assert_empty(&transform(plan));
    }

    #[test]
    fn smj_left_join_right_empty_produces_null_padded_projection() {
        let plan =
            sort_merge_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Left);
        assert_projection(&transform(plan));
    }

    #[test]
    fn smj_right_join_right_empty_eliminated() {
        let plan =
            sort_merge_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Right);
        assert_empty(&transform(plan));
    }

    #[test]
    fn smj_right_join_left_empty_produces_null_padded_projection() {
        let plan =
            sort_merge_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Right);
        assert_projection(&transform(plan));
    }

    #[test]
    fn smj_full_both_empty_eliminated() {
        let plan =
            sort_merge_join(empty_stats_exec(), empty_stats_exec(), JoinType::Full);
        assert_empty(&transform(plan));
    }

    #[test]
    fn smj_full_right_empty_produces_null_padded_projection() {
        let plan =
            sort_merge_join(non_empty_stats_exec(), empty_stats_exec(), JoinType::Full);
        assert_projection(&transform(plan));
    }

    #[test]
    fn smj_full_left_empty_produces_null_padded_projection() {
        let plan =
            sort_merge_join(empty_stats_exec(), non_empty_stats_exec(), JoinType::Full);
        assert_projection(&transform(plan));
    }

    #[test]
    fn smj_full_neither_empty_untouched() {
        let plan = sort_merge_join(
            non_empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Full,
        );
        assert_untouched(&transform(plan));
    }

    #[test]
    fn smj_left_anti_right_empty_returns_left_child() {
        let plan = sort_merge_join(
            non_empty_stats_exec(),
            empty_stats_exec(),
            JoinType::LeftAnti,
        );
        let result = transform(plan);
        assert!(result.downcast_ref::<StatisticsExec>().is_some());
    }

    #[test]
    fn smj_right_anti_left_empty_returns_right_child() {
        let plan = sort_merge_join(
            empty_stats_exec(),
            non_empty_stats_exec(),
            JoinType::RightAnti,
        );
        let result = transform(plan);
        assert!(result.downcast_ref::<StatisticsExec>().is_some());
    }

    // ── Aggregate ────────────────────────────────────────────────────────────

    /// Build an `AggregateExec` over `input` with the given grouping.
    fn aggregate(
        input: Arc<dyn ExecutionPlan>,
        group_by: PhysicalGroupBy,
        mode: AggregateMode,
    ) -> Arc<dyn ExecutionPlan> {
        let aggr = AggregateExprBuilder::new(
            datafusion::functions_aggregate::count::count_udaf(),
            vec![Arc::new(Column::new("a", 0))],
        )
        .schema(input.schema())
        .alias("count(a)")
        .build()
        .unwrap();

        Arc::new(
            AggregateExec::try_new(
                mode,
                group_by,
                vec![Arc::new(aggr)],
                vec![None],
                input,
                schema(),
            )
            .unwrap(),
        )
    }

    #[test]
    fn aggregate_with_grouping_over_empty_eliminated() {
        // GROUP BY over zero rows produces zero groups — collapsing is correct.
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("a", 0)),
            "a".into(),
        )]);
        let plan = aggregate(
            Arc::new(EmptyExec::new(schema())),
            group_by,
            AggregateMode::Single,
        );
        assert_empty(&transform(plan));
    }

    #[test]
    fn aggregate_without_grouping_over_empty_is_preserved() {
        // No GROUP BY means exactly one output row even over zero input rows
        // (`sum` -> NULL, `count` -> 0). Collapsing to EmptyExec loses that row.
        let plan = aggregate(
            Arc::new(EmptyExec::new(schema())),
            PhysicalGroupBy::default(),
            AggregateMode::Single,
        );
        assert_untouched(&transform(plan));
    }

    #[test]
    fn partial_aggregate_without_grouping_over_empty_is_preserved() {
        // Same holds for a partial aggregate: it emits one row of accumulator
        // state per partition, which the final aggregate needs.
        let plan = aggregate(
            Arc::new(EmptyExec::new(schema())),
            PhysicalGroupBy::default(),
            AggregateMode::Partial,
        );
        assert_untouched(&transform(plan));
    }

    #[test]
    fn aggregate_grouping_sets_with_empty_subset_over_empty_is_preserved() {
        // `ROLLUP(a)` / `GROUPING SETS ((a), ())` lowers to a non-empty `expr`
        // list plus a `groups` mask containing the all-null (empty) subset.
        // Over zero input rows, that empty subset still emits one all-NULL row
        // — matches DataFusion's logical `has_empty_grouping_set` guard.
        let group_by = PhysicalGroupBy::new(
            vec![(Arc::new(Column::new("a", 0)), "a".into())],
            vec![(Arc::new(Literal::new(ScalarValue::Int32(None))), "a".into())],
            vec![vec![false], vec![true]],
            true,
        );
        let plan = aggregate(
            Arc::new(EmptyExec::new(schema())),
            group_by,
            AggregateMode::Single,
        );
        assert_untouched(&transform(plan));
    }

    // ── embedded projections — schema no longer matches the inputs ─────────

    fn two_col_schema() -> Schema {
        Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ])
    }

    fn non_empty_two_col_stats_exec() -> Arc<dyn ExecutionPlan> {
        let schema = two_col_schema();
        statistics_exec(sized_statistics(&schema, 100, 800), &schema)
    }

    fn hash_join_with_projection(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        projection: Vec<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                join_on(),
                None,
                &join_type,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap()
            .with_projection(Some(projection))
            .unwrap(),
        )
    }

    #[test]
    fn left_join_with_embedded_projection_right_empty_untouched() {
        // ProjectionPushdown can embed a projection into HashJoinExec. The join
        // schema is then no longer `left fields ++ right fields`, so positional
        // null-padding would read the wrong columns. The join must stay as is.
        let plan = hash_join_with_projection(
            non_empty_two_col_stats_exec(),
            empty_stats_exec(),
            JoinType::Left,
            vec![1],
        );
        let join_schema = plan.schema();
        let result = transform(plan);
        assert!(
            result.downcast_ref::<HashJoinExec>().is_some(),
            "expected join to be untouched, got {:?}",
            result.name()
        );
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn left_anti_with_embedded_projection_right_empty_untouched() {
        // A LeftAnti join with an embedded projection outputs a subset of the
        // left columns; replacing it with the raw left child changes the schema.
        let plan = hash_join_with_projection(
            non_empty_two_col_stats_exec(),
            empty_stats_exec(),
            JoinType::LeftAnti,
            vec![1],
        );
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_eq!(result.schema(), join_schema);
        assert!(
            result.downcast_ref::<HashJoinExec>().is_some(),
            "expected join to be untouched, got {:?}",
            result.name()
        );
    }

    fn sort_merge_join_with_projection(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        projection: Vec<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            SortMergeJoinExec::try_new(
                left,
                right,
                join_on(),
                None,
                join_type,
                vec![Default::default()],
                NullEquality::NullEqualsNothing,
            )
            .unwrap()
            .with_projection(Some(projection))
            .unwrap(),
        )
    }

    #[test]
    fn smj_left_join_with_embedded_projection_right_empty_untouched() {
        // A SortMergeJoinExec can carry an embedded projection too. Null-padding
        // it positionally would read a left column where the projection names a
        // right one, so the join must stay as is.
        let plan = sort_merge_join_with_projection(
            non_empty_two_col_stats_exec(),
            empty_stats_exec(),
            JoinType::Left,
            vec![1],
        );
        let join_schema = plan.schema();
        let result = transform(plan);
        assert!(
            result.downcast_ref::<SortMergeJoinExec>().is_some(),
            "expected join to be untouched, got {:?}",
            result.name()
        );
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn smj_left_anti_with_embedded_projection_right_empty_untouched() {
        let plan = sort_merge_join_with_projection(
            non_empty_two_col_stats_exec(),
            empty_stats_exec(),
            JoinType::LeftAnti,
            vec![1],
        );
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_eq!(result.schema(), join_schema);
        assert!(
            result.downcast_ref::<SortMergeJoinExec>().is_some(),
            "expected join to be untouched, got {:?}",
            result.name()
        );
    }

    #[test]
    fn smj_inner_join_with_embedded_projection_right_empty_is_empty() {
        // Arms that produce an EmptyExec use the join's own projected schema,
        // so they still fire with a projection.
        let plan = sort_merge_join_with_projection(
            non_empty_two_col_stats_exec(),
            empty_stats_exec(),
            JoinType::Inner,
            vec![1],
        );
        let join_schema = plan.schema();
        let result = transform(plan);
        assert_empty(&result);
        assert_eq!(result.schema(), join_schema);
    }

    #[test]
    fn filter_with_embedded_projection_over_empty_preserves_schema() {
        // FilterExec can carry an embedded projection, so its schema may differ
        // from its input's. The result must use the filter's schema, not the
        // input's.
        use datafusion::logical_expr::Operator;
        use datafusion::physical_plan::expressions::BinaryExpr;
        use datafusion::physical_plan::filter::FilterExecBuilder;

        let input = Arc::new(EmptyExec::new(Arc::new(two_col_schema())));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            FilterExecBuilder::new(predicate, input)
                .apply_projection(Some(vec![1]))
                .unwrap()
                .build()
                .unwrap(),
        );
        let filter_schema = plan.schema();
        let result = transform(plan);
        assert_empty(&result);
        assert_eq!(result.schema(), filter_schema);
    }

    // ── exchange over empty input — partitioning must survive ───────────────

    #[test]
    fn exchange_over_empty_input_preserves_partition_count() {
        // Replacing ExchangeExec with its EmptyExec input would drop the
        // exchange's output partitioning; parents planned against it would see
        // the wrong partition count. Mirrors the stats-based exchange arm,
        // which already preserves the partition count.
        use datafusion::physical_plan::Partitioning;

        let empty = Arc::new(EmptyExec::new(schema()).with_partitions(1));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ExchangeExec::new(
            empty,
            Some(Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 16)),
            0,
        ));
        let result = transform(plan);
        assert_empty(&result);
        assert_eq!(
            result.properties().output_partitioning().partition_count(),
            16
        );
    }

    // ── unknown stats — never optimised ─────────────────────────────────────

    #[test]
    fn unknown_stats_inner_join_untouched() {
        // Precision::Absent on either side must not trigger elimination
        let plan = hash_join(
            unknown_stats_exec(),
            non_empty_stats_exec(),
            JoinType::Inner,
        );
        assert_untouched(&transform(plan));
    }

    #[test]
    fn left_join_left_exact_zero_right_absent_eliminated() {
        // Left is confirmed empty, right stats unknown — Left join result is still empty
        let plan = hash_join(empty_stats_exec(), unknown_stats_exec(), JoinType::Left);
        assert_empty(&transform(plan));
    }

    #[test]
    fn right_join_right_exact_zero_left_absent_eliminated() {
        // Right is confirmed empty, left stats unknown — Right join result is still empty
        let plan = hash_join(unknown_stats_exec(), empty_stats_exec(), JoinType::Right);
        assert_empty(&transform(plan));
    }

    #[test]
    fn inner_join_left_exact_zero_right_absent_eliminated() {
        // Inner: left empty is sufficient, right stats don't matter
        let plan = hash_join(empty_stats_exec(), unknown_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn inner_join_right_exact_zero_left_absent_eliminated() {
        let plan = hash_join(unknown_stats_exec(), empty_stats_exec(), JoinType::Inner);
        assert_empty(&transform(plan));
    }

    #[test]
    fn full_join_one_side_absent_untouched() {
        // Full needs BOTH sides empty — if one is unknown, can't eliminate
        let plan = hash_join(empty_stats_exec(), unknown_stats_exec(), JoinType::Full);
        assert_untouched(&transform(plan));
    }

    #[test]
    fn left_anti_empty_left_under_partitioned_exchange_preserves_partition_count() {
        // Simulates: ExchangeExec(Hash, 16) → EmptyExec
        // After propagation the Exchange becomes empty.
        // The LeftAnti join above must produce an EmptyExec with the
        // join's partition count, NOT the Exchange's input partition count.
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::repartition::RepartitionExec;

        // Build: LeftAnti join where left = RepartitionExec(16) over EmptyExec
        let empty = Arc::new(EmptyExec::new(schema()).with_partitions(1));
        let repartitioned = Arc::new(
            RepartitionExec::try_new(
                empty,
                Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 16),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;

        let plan = hash_join(repartitioned, non_empty_stats_exec(), JoinType::LeftAnti);

        // The rule should fire (left is empty via RepartitionExec over EmptyExec)
        // and produce an EmptyExec with the join's partition count
        let result = PropagateEmptyExecRule {}
            .optimize(plan.clone(), &ConfigOptions::default())
            .unwrap();

        let empty_exec = result.downcast_ref::<EmptyExec>();
        assert!(empty_exec.is_some(), "expected EmptyExec");
        assert_eq!(
            empty_exec
                .unwrap()
                .properties()
                .output_partitioning()
                .partition_count(),
            plan.properties().output_partitioning().partition_count(),
            "EmptyExec partition count must match the original join's partition count"
        );
    }

    /// A finished shuffle of column `a` whose measured range is `min..=max`.
    fn finished_shuffle(
        min: Precision<ScalarValue>,
        max: Precision<ScalarValue>,
    ) -> Arc<dyn ExecutionPlan> {
        let exchange = ExchangeExec::new(
            non_empty_stats_exec(),
            Some(Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 2)),
            0,
        );
        exchange.resolve_shuffle_partitions(mock_partitions_with_size(100, 800));
        exchange.resolve_column_statistics(vec![ColumnStatistics {
            min_value: min,
            max_value: max,
            ..ColumnStatistics::new_unknown()
        }]);
        Arc::new(exchange)
    }

    fn shuffle_of(min: i32, max: i32) -> Arc<dyn ExecutionPlan> {
        finished_shuffle(
            Precision::Exact(ScalarValue::Int32(Some(min))),
            Precision::Exact(ScalarValue::Int32(Some(max))),
        )
    }

    #[test]
    fn join_on_disjoint_key_ranges_is_empty() {
        for join_type in [JoinType::Inner, JoinType::LeftSemi, JoinType::RightSemi] {
            assert_empty(&transform(hash_join(
                shuffle_of(0, 10),
                shuffle_of(11, 20),
                join_type,
            )));
            assert_empty(&transform(hash_join(
                shuffle_of(11, 20),
                shuffle_of(0, 10),
                join_type,
            )));
            assert_empty(&transform(sort_merge_join(
                shuffle_of(0, 10),
                shuffle_of(11, 20),
                join_type,
            )));
        }
    }

    #[test]
    fn undecided_join_on_disjoint_key_ranges_is_empty() {
        let join = hash_join(shuffle_of(0, 10), shuffle_of(11, 20), JoinType::Inner);
        let join = join.downcast_ref::<HashJoinExec>().unwrap();
        let undecided: Arc<dyn ExecutionPlan> =
            DynamicJoinSelectionExec::from_hash_join(join, 0).unwrap();
        assert_empty(&transform(undecided));
    }

    #[test]
    fn join_on_touching_or_overlapping_key_ranges_is_kept() {
        // A range ending where the other starts shares that value.
        for ((left_min, left_max), (right_min, right_max)) in [
            ((0, 10), (10, 20)),
            ((10, 20), (0, 10)),
            ((0, 10), (5, 15)),
            ((0, 10), (0, 10)),
            ((5, 5), (5, 5)),
            ((0, 20), (5, 10)),
        ] {
            assert_untouched(&transform(hash_join(
                shuffle_of(left_min, left_max),
                shuffle_of(right_min, right_max),
                JoinType::Inner,
            )));
        }
    }

    #[test]
    fn join_that_keeps_unmatched_rows_is_kept() {
        for join_type in [
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftAnti,
            JoinType::RightAnti,
        ] {
            assert_untouched(&transform(hash_join(
                shuffle_of(0, 10),
                shuffle_of(11, 20),
                join_type,
            )));
        }
    }

    #[test]
    fn join_where_null_keys_match_is_kept() {
        let join = HashJoinExec::try_new(
            shuffle_of(0, 10),
            shuffle_of(11, 20),
            join_on(),
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNull,
            false,
        )
        .unwrap();
        assert_untouched(&transform(Arc::new(join)));
    }

    #[test]
    fn join_on_inexact_or_unknown_key_ranges_is_kept() {
        let inexact = finished_shuffle(
            Precision::Inexact(ScalarValue::Int32(Some(0))),
            Precision::Inexact(ScalarValue::Int32(Some(10))),
        );
        assert_untouched(&transform(hash_join(
            inexact,
            shuffle_of(11, 20),
            JoinType::Inner,
        )));
        let unknown = finished_shuffle(Precision::Absent, Precision::Absent);
        assert_untouched(&transform(hash_join(
            unknown,
            shuffle_of(11, 20),
            JoinType::Inner,
        )));
    }

    #[test]
    fn join_on_key_ranges_of_different_types_is_kept() {
        let int64 = finished_shuffle(
            Precision::Exact(ScalarValue::Int64(Some(0))),
            Precision::Exact(ScalarValue::Int64(Some(10))),
        );
        assert_untouched(&transform(hash_join(
            int64,
            shuffle_of(11, 20),
            JoinType::Inner,
        )));
    }

    #[test]
    fn join_on_ranges_not_measured_by_a_finished_shuffle_is_kept() {
        // A shuffle that hasn't finished.
        let unfinished = ExchangeExec::new(
            non_empty_stats_exec(),
            Some(Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 2)),
            0,
        );
        unfinished.resolve_column_statistics(vec![ColumnStatistics {
            min_value: Precision::Exact(ScalarValue::Int32(Some(0))),
            max_value: Precision::Exact(ScalarValue::Int32(Some(10))),
            ..ColumnStatistics::new_unknown()
        }]);
        assert_untouched(&transform(hash_join(
            Arc::new(unfinished),
            shuffle_of(11, 20),
            JoinType::Inner,
        )));

        // Exact ranges from anything other than a shuffle, such as a scan.
        let scan = statistics_exec(
            Statistics {
                num_rows: Precision::Exact(100),
                total_byte_size: Precision::Exact(800),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Exact(ScalarValue::Int32(Some(0))),
                    max_value: Precision::Exact(ScalarValue::Int32(Some(10))),
                    ..ColumnStatistics::new_unknown()
                }],
            },
            &schema(),
        );
        assert_untouched(&transform(hash_join(
            scan,
            shuffle_of(11, 20),
            JoinType::Inner,
        )));
    }

    #[test]
    fn join_on_an_expression_key_is_kept() {
        let on: Vec<(
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )> = vec![(
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
            Arc::new(Column::new("a", 0)),
        )];
        let join = HashJoinExec::try_new(
            shuffle_of(0, 10),
            shuffle_of(11, 20),
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap();
        assert_untouched(&transform(Arc::new(join)));
    }
}
