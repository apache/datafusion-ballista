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

//! Keeps the shuffles of a submitted physical plan.
//!
//! A plan planned from a logical plan only has the repartitions DataFusion
//! derived from operator requirements, so `EnforceDistribution` can remove
//! them all and plant them again on every adaptive replan. A client that
//! submits a physical plan placed its hash repartitions on purpose, and the
//! operators around them may be extension nodes that declare no requirement
//! DataFusion could derive the repartition back from. [`PinSubmittedShufflesRule`]
//! runs once, before the first replan, and turns every hash or range
//! `RepartitionExec` into an [`ExchangeExec`]: a stage boundary the rest of the
//! chain keeps. A range repartition matters even more than a hash one: nothing
//! derives it back, and without it a consumer that sorts each partition no
//! longer sorts the whole result. A shuffle doesn't keep its input's order, so
//! a repartition that claims one, hash or range, gets a sort on top of its
//! exchange, as in the static planner ([`replace_with_shuffle`]).
//!
//! A `CoalescePartitionsExec` is not pinned. DataFusion re-derives it from the
//! consumer's `required_input_distribution`, so an extension operator that
//! needs a single partition has to say so there.

use crate::planner::replace_with_shuffle;
use crate::state::aqe::execution_plan::ExchangeExec;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Turns the hash and range repartitions of a submitted physical plan into
/// stage boundaries before DataFusion's optimizers can remove them.
#[derive(Debug, Default)]
pub struct PinSubmittedShufflesRule {
    plan_id_generator: Arc<AtomicUsize>,
}

impl PinSubmittedShufflesRule {
    pub(crate) fn new(plan_id_generator: Arc<AtomicUsize>) -> Self {
        Self { plan_id_generator }
    }
}

impl PhysicalOptimizerRule for PinSubmittedShufflesRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(plan
            .transform_up(|node| {
                let Some(repartition) = node.downcast_ref::<RepartitionExec>() else {
                    return Ok(Transformed::no(node));
                };
                let partitioning = repartition.partitioning();
                if !matches!(
                    partitioning,
                    Partitioning::Hash(_, _) | Partitioning::Range(_)
                ) {
                    return Ok(Transformed::no(node));
                }
                let exchange = ExchangeExec::new(
                    Arc::clone(repartition.input()),
                    Some(partitioning.clone()),
                    self.plan_id_generator.fetch_add(1, Ordering::Relaxed),
                );
                Ok(Transformed::yes(replace_with_shuffle(
                    repartition,
                    Arc::new(exchange),
                )))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "PinSubmittedShufflesRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{
        LexOrdering, PhysicalSortExpr, RangePartitioning, SplitPoint,
    };
    use datafusion::physical_plan::sorts::sort::SortExec;

    /// A range repartition that must preserve its input's order is pinned like
    /// any other, with each partition sorted again above the exchange, since
    /// the shuffle itself does not keep the order.
    #[test]
    fn order_preserving_range_repartition_is_sorted_after_the_exchange() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("k", 0)),
            SortOptions::default(),
        )])
        .unwrap();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![], vec![]];
        let source = MemorySourceConfig::try_new_exec(&empty, schema, None).unwrap();
        let sorted = Arc::new(
            SortExec::new(ordering.clone(), source).with_preserve_partitioning(true),
        );
        let range = RangePartitioning::try_new(
            ordering.clone(),
            vec![SplitPoint::new(vec![ScalarValue::Int64(Some(10))])],
        )
        .unwrap();
        let repartition = RepartitionExec::try_new(sorted, Partitioning::Range(range))
            .unwrap()
            .with_preserve_order();
        assert!(repartition.preserve_order(), "setup: must preserve order");

        let plan = PinSubmittedShufflesRule::default()
            .optimize(Arc::new(repartition), &ConfigOptions::default())
            .unwrap();

        let sort = plan
            .downcast_ref::<SortExec>()
            .unwrap_or_else(|| panic!("expected SortExec but got {}", plan.name()));
        assert!(sort.preserve_partitioning());
        assert_eq!(sort.expr(), &ordering);
        let exchange = sort
            .input()
            .downcast_ref::<ExchangeExec>()
            .unwrap_or_else(|| {
                panic!("expected ExchangeExec but got {}", sort.input().name())
            });
        assert!(matches!(
            exchange.properties().output_partitioning(),
            Partitioning::Range(_)
        ));
        assert!(matches!(
            plan.properties().output_partitioning(),
            Partitioning::Range(_)
        ));
    }
}
