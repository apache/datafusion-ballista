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

use crate::planner::create_shuffle_writer_with_config;
use crate::state::aqe::adaptive_rules::AdaptiveRules;
use crate::state::aqe::execution_plan::{
    AdaptiveDatafusionExec, ExchangeExec, RangeRepartitionRouting,
};
use crate::state::aqe::optimizer_rule::coalesce_partitions::tolerates_partition_count_change;
use crate::state::aqe::planner::AdaptiveStageInfo;
use crate::state::aqe::skew_join::sort_mapper_outputs;
use crate::state::execution_graph::StageOutput;
use ballista_core::JobId;
use ballista_core::execution_plans::sort_shuffle::ShuffleRouting;
use ballista_core::execution_plans::{
    CoalescePlan, OrderedRangeRepartitionExec, RangeFilterExec, RangeShuffleReaderExec,
    RangeShuffleWriterExec, ShuffleReaderExec, ShuffleWriter, ShuffleWriterExec,
    UnorderedRangeRepartitionExec,
};
use datafusion::common::exec_err;
use datafusion::config::ConfigOptions;
use datafusion::error::DataFusionError;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    ExecutionPlanProperties, Partitioning, replace_children_if_necessary,
};
use datafusion::scalar::ScalarValue;
use datafusion::{
    common::tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    physical_plan::ExecutionPlan,
};
use std::collections::HashMap;
use std::sync::Arc;

/// Whether `plan`'s output partitions are value ranges, established by a range
/// repartition rather than by hashing, round-robin, or whatever partitioning
/// the leaves happened to produce.
///
/// Hopefully unnecessary after <https://github.com/apache/datafusion/issues/24712>
fn is_range_repartitioned(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<UnorderedRangeRepartitionExec>()
        || plan.is::<OrderedRangeRepartitionExec>()
    {
        return true;
    }
    if plan.is::<RepartitionExec>()
        || plan.is::<SortPreservingMergeExec>()
        || plan.is::<ExchangeExec>()
    {
        return false;
    }
    match plan.children().as_slice() {
        [child] => is_range_repartitioned(child),
        _ => false,
    }
}

/// Swap a passthrough writer for one that emits the seekable Arrow IPC file
/// format, when this stage's output is read back in value-range order.
/// Predicated upon being sorted & range repartitioned
fn use_range_shuffle_writer(
    writer: Arc<dyn ShuffleWriter>,
    exchange: &ExchangeExec,
) -> datafusion::error::Result<Arc<dyn ShuffleWriter>> {
    if exchange.broadcast
        || exchange.input().output_ordering().is_none()
        || !is_range_repartitioned(exchange.input())
    {
        return Ok(writer);
    }
    let as_plan: &dyn ExecutionPlan = writer.as_ref();
    let Some(passthrough) = as_plan.downcast_ref::<ShuffleWriterExec>() else {
        // A hash-repartition stage writes its own consolidated format and is
        // never read back by the range reader.
        return Ok(writer);
    };
    let children = passthrough.children();
    let [input] = children.as_slice() else {
        return Err(DataFusionError::Internal(format!(
            "ShuffleWriterExec must have exactly 1 child, got {}",
            children.len()
        )));
    };
    Ok(Arc::new(RangeShuffleWriterExec::try_new(
        passthrough.job_id().clone(),
        passthrough.stage_id(),
        Arc::clone(input),
        passthrough.work_dir().to_owned(),
    )?))
}

#[derive(Debug, Clone, Default)]
pub(crate) struct BallistaAdapter {
    inputs: HashMap<usize, StageOutput>,
    /// The scheduler embedder's rules, which rebuild operators of their own
    /// over coalesced shuffles.
    rules: Option<Arc<dyn AdaptiveRules>>,
}

///
/// Used to transform plan nodes used in adaptive planning
/// to ballista specific nodes such as
/// ShuffleWriterExec/SortShuffleWriterExec and [ShuffleReaderExec]
///
impl BallistaAdapter {
    /// Build the reader that replaces `exchange`, recording its upstream
    /// stage as an input of this stage. `fetch` is a row limit from the
    /// consumer; only the ordered reader can honor it.
    fn build_reader(
        &mut self,
        exchange: &ExchangeExec,
        fetch: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let schema = exchange.schema().clone();
        let mut partitions = exchange.shuffle_partitions().ok_or_else(|| {
            DataFusionError::Execution(
                "partitions have to be resolved at this point".to_string(),
            )
        })?;

        let stage_id = exchange.stage_id().ok_or_else(|| {
            DataFusionError::Execution(
                "stage ID has to be generated at this point".to_string(),
            )
        })?;
        let mut stage_output = StageOutput::new();
        for partition in partitions.iter().flatten().cloned() {
            stage_output.add_partition(partition);
        }
        stage_output.complete = true;
        self.inputs.insert(stage_id, stage_output);
        let partitioning = exchange.properties().partitioning.clone();

        if let Some(skew) = exchange.skew_join() {
            sort_mapper_outputs(&mut partitions);
            let shards = skew
                .shards
                .iter()
                .map(|shard| {
                    partitions[shard.upstream_idx as usize]
                        [shard.start_map_idx as usize..shard.end_map_idx as usize]
                        .to_vec()
                })
                .collect();
            return Ok(Arc::new(ShuffleReaderExec::try_new_skew_join(
                stage_id,
                shards,
                (*skew).clone(),
                schema,
            )?));
        }

        Ok(match (exchange.coalesce(), exchange.broadcast) {
            (Some(cp), false) => {
                // Concatenate M-shape locations into K-shape per CoalescePlan.groups.
                let k_shape: Vec<Vec<_>> = cp
                    .groups
                    .iter()
                    .map(|pg| {
                        let mut concat = Vec::new();
                        for &idx in &pg.upstream_indices {
                            if let Some(inner) = partitions.get(idx as usize) {
                                concat.extend_from_slice(inner);
                            }
                        }
                        concat
                    })
                    .collect();
                let new_partitioning = match &partitioning {
                    Partitioning::Hash(keys, _m) => {
                        Partitioning::Hash(keys.clone(), cp.groups.len())
                    }
                    _ => Partitioning::UnknownPartitioning(cp.groups.len()),
                };
                Arc::new(ShuffleReaderExec::try_new_coalesced(
                    stage_id,
                    k_shape,
                    (*cp).clone(),
                    schema,
                    new_partitioning,
                )?)
            }
            (None, false) => {
                // Ordered-writer path: when the exchange claims an output
                // ordering, preserve it across the shuffle boundary with a
                // k-way merge instead of the arrival-order concat that the
                // regular reader does. Merging on the exchange's own ordering
                // keeps the two in step: an exchange to a new partitioning
                // claims none, since each of its files can hold several sorted
                // runs back to back, and merging them as if each were one run
                // would give rows out of the order the reader then claims.
                if let Some(ordering) = exchange.properties().output_ordering() {
                    Arc::new(
                        RangeShuffleReaderExec::try_new(
                            stage_id,
                            partitions,
                            schema,
                            ordering.clone(),
                        )?
                        .with_fetch_limit(fetch),
                    )
                } else {
                    Arc::new(ShuffleReaderExec::try_new(
                        stage_id,
                        partitions,
                        schema,
                        partitioning,
                    )?)
                }
            }
            (_, true) => Arc::new(ShuffleReaderExec::try_new_broadcast(
                stage_id,
                exchange.shuffle_partitions_flattened(),
                schema,
                exchange.input().output_partitioning().partition_count(),
            )?),
        })
    }

    fn transform_children(
        &mut self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Transformed<Arc<dyn ExecutionPlan>>> {
        if let Some(rebuilt) = self.rebuild_over_coalesced_shuffles(&plan)? {
            return Ok(Transformed::new(rebuilt, true, TreeNodeRecursion::Jump));
        }

        // A merge with a row limit on top of an exchange: build the reader
        // with the limit already set. Both merge on the same ordering, so the
        // consumer's first `n` rows come from the reader's first `n`.
        if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>()
            && let Some(fetch) = spm.fetch()
            && let Some(exchange) = spm.input().downcast_ref::<ExchangeExec>()
        {
            let reader = self.build_reader(exchange, Some(fetch))?;
            return Ok(Transformed::yes(replace_children_if_necessary(
                plan,
                vec![reader],
            )?));
        }

        if let Some(exchange) = plan.downcast_ref::<ExchangeExec>() {
            return Ok(Transformed::yes(self.build_reader(exchange, None)?));
        }

        Ok(Transformed::no(plan))
    }

    /// Rebuilds `plan`, an operator of the embedder's own above a coalesced
    /// shuffle of this stage, with its [`AdaptiveRules::with_coalesced_children`],
    /// over its children adapted as usual. `None` for any other node.
    fn rebuild_over_coalesced_shuffles(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(rules) = self.rules.clone() else {
            return Ok(None);
        };
        if plan.is::<ExchangeExec>()
            || tolerates_partition_count_change(plan.as_ref())
            || !rules.tolerates_partition_count_change(plan.as_ref())
        {
            return Ok(None);
        }
        let Some(coalesce) = coalesce_of_stage_inputs(plan) else {
            return Ok(None);
        };
        let children = plan
            .children()
            .into_iter()
            .map(|child| {
                Arc::clone(child)
                    .transform_down(|node| self.transform_children(node))
                    .map(|transformed| transformed.data)
            })
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        match rules.with_coalesced_children(plan, children.clone(), &coalesce) {
            Some(rebuilt) => rebuilt.map(Some),
            None => replace_children_if_necessary(Arc::clone(plan), children).map(Some),
        }
    }

    /// `plan` as its stage's tasks would see it: each `ExchangeExec`, which
    /// must already be resolved, replaced by the reader the stage would get.
    ///
    /// Only the readers are built. Unlike [`Self::adapt_to_ballista`], this
    /// doesn't resolve `RangeFilterExec` bounds or attach reader bounds, so
    /// the result is fit for checking partition counts but isn't the exact
    /// plan the tasks run.
    pub(crate) fn with_readers(
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let mut adapter = BallistaAdapter::default();
        Ok(plan.transform_down(|e| adapter.transform_children(e))?.data)
    }

    /// Converts Adaptive plan to plan which ballista expects
    /// This is to be used to convert [ExchangeExec] to
    /// ShuffleWriterExec/SortShuffleWriterExec and [ShuffleReaderExec]
    ///
    /// `rules` are the scheduler embedder's, which rebuild operators of their
    /// own over coalesced shuffles.
    pub fn adapt_to_ballista(
        plan: Arc<dyn ExecutionPlan>,
        job_id: &JobId,
        config: &ConfigOptions,
        rules: Option<Arc<dyn AdaptiveRules>>,
    ) -> datafusion::error::Result<AdaptiveStageInfo> {
        let mut adapter = BallistaAdapter {
            rules,
            ..Default::default()
        };
        if let Some(root) = plan.downcast_ref::<ExchangeExec>() {
            resolve_range_filter_cuts(root.input())?;
            let plan = root
                .input()
                .clone()
                .transform_down(|e| adapter.transform_children(e))?
                .data;
            let plan = attach_reader_bounds(plan)?;
            let stage_id = root.stage_id().ok_or_else(|| {
                DataFusionError::Execution(
                    "shuffle partitions have to be resolved at this point".to_string(),
                )
            })?;
            let routing = root
                .partitioning
                .clone()
                .map(ShuffleRouting::try_from)
                .transpose()?;

            let writer = create_shuffle_writer_with_config(
                job_id, stage_id, plan, routing, config,
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let writer = use_range_shuffle_writer(writer, root)?;

            Ok(AdaptiveStageInfo {
                plan: writer,
                inputs: adapter.inputs,
            })
        } else if let Some(root) = plan.downcast_ref::<AdaptiveDatafusionExec>() {
            resolve_range_filter_cuts(root.input())?;
            let plan = root
                .input()
                .clone()
                .transform_down(|e| adapter.transform_children(e))?
                .data;
            let plan = attach_reader_bounds(plan)?;
            let stage_id = root.stage_id().ok_or_else(|| {
                DataFusionError::Execution(
                    "shuffle partitions have to be resolved at this point".to_string(),
                )
            })?;

            let writer =
                create_shuffle_writer_with_config(job_id, stage_id, plan, None, config)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;

            Ok(AdaptiveStageInfo {
                plan: writer,
                inputs: adapter.inputs,
            })
        } else {
            exec_err!(
                "Root exec expected to be either ExchangeExec or AdaptiveDatafusionExec"
            )
        }
    }
}

/// The coalesce decision on the shuffles `plan` reads in its stage, which
/// [`CoalescePartitionsRule`](crate::state::aqe::optimizer_rule::CoalescePartitionsRule)
/// shares across all of them, or `None` if they are read as written.
fn coalesce_of_stage_inputs(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<CoalescePlan>> {
    let mut coalesce = None;
    let _ = plan.apply_children(|child| {
        child.apply(|node| {
            let Some(exchange) = node.downcast_ref::<ExchangeExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            coalesce = exchange.coalesce();
            Ok(if coalesce.is_some() {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Jump
            })
        })
    });
    coalesce
}

/// Hand every [`RangeShuffleReaderExec`] the value range its output
/// partitions cover, taken from the [`RangeFilterExec`] above it.
///
/// The filter has already widened the cuts by its own halos, and those widened
/// ranges are exactly what the reader may narrow its reads to: anything inside
/// them the filter might keep, anything outside it would drop anyway. Reading
/// them off the filter rather than recomputing from cuts is what stops the two
/// from disagreeing about halo width.
///
/// Runs after [`resolve_range_filter_cuts`], which is what puts the bounds on
/// the filter in the first place. A filter with no reader beneath it, or a
/// reader with no filter above it, is left alone — the reader then reads its
/// sources whole, which is the answer it gave before it could narrow at all.
fn attach_reader_bounds(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    plan.transform_down(|node| {
        let Some(range_filter) = node.downcast_ref::<RangeFilterExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(bounds) = range_filter.widened_bounds() else {
            return Ok(Transformed::no(node));
        };
        let children = node.children();
        let [child] = children.as_slice() else {
            return Ok(Transformed::no(node));
        };
        let Some(reader) = child.downcast_ref::<RangeShuffleReaderExec>() else {
            return Ok(Transformed::no(node));
        };
        if bounds.len() != reader.partition.len() {
            return Ok(Transformed::no(node));
        }
        let reader = Arc::new(reader.clone().with_bounds(bounds)?);
        Ok(Transformed::yes(replace_children_if_necessary(
            node,
            vec![reader],
        )?))
    })
    .map(|transformed| transformed.data)
}

/// Walk `plan` and resolve every pending [`RangeFilterExec`]'s bounds from
/// its own descendant boundary `ExchangeExec`'s stored routing. Called at
/// `adapt_to_ballista` time, once the upstream stage's sketches have
/// merged into cuts and been parked on the boundary `ExchangeExec` via
/// `set_repartition_routing`.
///
/// Pairing is by tree structure — each RFE descends its own subtree to
/// the first `ExchangeExec` and takes that exchange's routing. Using
/// `PhysicalExpr::eq` on routing exprs alone would collide in
/// multi-legged shapes (e.g. SMJ with range-repartition on both sides
/// sharing the same `Column(name, idx)` after independent projections);
/// descent is unique by construction because every RFE has exactly one
/// child. The RFE's own `routing_expr` is then cross-checked against
/// the descendant exchange's for a plant-time invariant assert — if they
/// disagree, the rule wired the wrong RFE to the boundary.
///
/// RFE receives *unwidened* half-open ranges (`(cuts[k-1], cuts[k])` with ±∞
/// sentinels at ends). RFE widens by its own halos internally at
/// `resolve_bounds` time — see the separation-of-concerns note on
/// [`RangeFilterExec`]. The scheduler stays halo-blind at this boundary.
///
/// Errors if descent hits a fork (multi-child op) before reaching an
/// `ExchangeExec`, if the RFE has anything other than 1 child, if the
/// descendant `ExchangeExec` has no resolved routing yet, or if its
/// routing_expr disagrees with the RFE's — all four are plant-time or
/// stage-progress bugs.
fn resolve_range_filter_cuts(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<(), DataFusionError> {
    plan.apply(|node| {
        let Some(rf) = node.downcast_ref::<RangeFilterExec>() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        if rf.raw_bounds().is_some() {
            return Ok(TreeNodeRecursion::Continue);
        }
        let children = rf.children();
        let [child] = children.as_slice() else {
            return datafusion::common::internal_err!(
                "RangeFilterExec must have exactly 1 child, got {}",
                children.len()
            );
        };
        let routing = descend_to_boundary_routing(child)?;
        if !rf.filter_expr().eq(&routing.routing_expr) {
            return datafusion::common::internal_err!(
                "RangeFilterExec filter_expr `{}` disagrees with its descendant \
                 boundary ExchangeExec's routing_expr `{}` — plant-time invariant \
                 broken",
                rf.filter_expr(),
                routing.routing_expr
            );
        }
        let raw_bounds = raw_bounds_from_cuts(&routing.cuts);
        rf.resolve_bounds(raw_bounds)?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// Descend the single-child spine below a `RangeFilterExec` until we
/// hit an `ExchangeExec`, and return its `range_repartition_routing`.
/// Forks in the spine are shape violations because a range-filter only
/// makes sense above a single-input boundary.
fn descend_to_boundary_routing(
    start: &Arc<dyn ExecutionPlan>,
) -> Result<RangeRepartitionRouting, DataFusionError> {
    let mut node = Arc::clone(start);
    loop {
        if let Some(exchange) = node.downcast_ref::<ExchangeExec>() {
            return exchange.range_repartition_routing().ok_or_else(|| {
                DataFusionError::Internal(
                    "RangeFilterExec's descendant ExchangeExec has no resolved \
                     range-repartition routing yet — stage progress skipped a step"
                        .into(),
                )
            });
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return datafusion::common::internal_err!(
                "RangeFilterExec descent hit a fork at `{}` ({} children) — cannot \
                 pair with a single boundary",
                node.name(),
                children.len()
            );
        };
        node = Arc::clone(*child);
    }
}

/// Project K-1 cuts to K half-open `(cuts[k-1], cuts[k])` ranges with `None`
/// sentinels at ±∞. This is the pure range-partitioning projection — no halo
/// arithmetic here (RFE widens internally at resolve time).
fn raw_bounds_from_cuts(
    cuts: &[ScalarValue],
) -> Vec<(Option<ScalarValue>, Option<ScalarValue>)> {
    let k = cuts.len() + 1;
    (0..k)
        .map(|i| {
            let lo = i.checked_sub(1).and_then(|j| cuts.get(j).cloned());
            let hi = cuts.get(i).cloned();
            (lo, hi)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::replace_with_shuffle;
    use ballista_core::execution_plans::RangeShuffleReaderExec;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use tempfile::TempDir;

    fn f64_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, false)]))
    }

    fn asc(schema: &Arc<Schema>, col: &str) -> PhysicalSortExpr {
        let column = Column::new_with_schema(col, schema).unwrap();
        PhysicalSortExpr::new_default(Arc::new(column))
    }

    /// When the exchange's child declares an output ordering, the adapter
    /// must plant `RangeShuffleReaderExec` so the shuffle boundary preserves
    /// sortedness via k-way merge.
    #[test]
    fn plants_range_reader_when_child_declares_ordering() {
        let schema = f64_schema();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![]];
        let source =
            MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();
        let sort_lex = LexOrdering::new(vec![asc(&schema, "v")]).unwrap();
        let sorted =
            Arc::new(SortExec::new(sort_lex, source).with_preserve_partitioning(true))
                as Arc<dyn ExecutionPlan>;

        let exchange = ExchangeExec::new(sorted, None, 0);
        exchange.set_stage_id(1);
        exchange.resolve_shuffle_partitions(vec![vec![]]);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exchange);

        let mut adapter = BallistaAdapter::default();
        let out = adapter.transform_children(plan).unwrap().data;

        assert!(
            out.downcast_ref::<RangeShuffleReaderExec>().is_some(),
            "expected RangeShuffleReaderExec but got {}",
            out.name()
        );
    }

    /// The unordered path must still plant the regular `ShuffleReaderExec`.
    #[test]
    fn plants_regular_reader_when_no_ordering() {
        let schema = f64_schema();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![]];
        let source =
            MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();

        let exchange = ExchangeExec::new(source, None, 0);
        exchange.set_stage_id(1);
        exchange.resolve_shuffle_partitions(vec![vec![]]);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exchange);

        let mut adapter = BallistaAdapter::default();
        let out = adapter.transform_children(plan).unwrap().data;

        assert!(
            out.downcast_ref::<ShuffleReaderExec>().is_some(),
            "expected ShuffleReaderExec but got {}",
            out.name()
        );
        assert!(out.downcast_ref::<RangeShuffleReaderExec>().is_none());
    }

    /// A hash shuffle mixes the rows of every input partition, so a sorted
    /// child's ordering doesn't survive it: the exchange must not claim it,
    /// or `EnforceSorting` drops the sort above, and the reader must not
    /// merge on it.
    #[test]
    fn hash_exchange_over_sorted_child_drops_the_ordering() {
        let schema = f64_schema();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![], vec![]];
        let source =
            MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();
        let sort_lex = LexOrdering::new(vec![asc(&schema, "v")]).unwrap();
        let sorted =
            Arc::new(SortExec::new(sort_lex, source).with_preserve_partitioning(true))
                as Arc<dyn ExecutionPlan>;
        let column = Arc::new(Column::new_with_schema("v", &schema).unwrap());
        let partitioning = Partitioning::Hash(vec![column], 2);

        let exchange = ExchangeExec::new(sorted, Some(partitioning), 0);
        assert!(exchange.properties().output_ordering().is_none());
        exchange.set_stage_id(1);
        exchange.resolve_shuffle_partitions(vec![vec![], vec![]]);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exchange);

        let mut adapter = BallistaAdapter::default();
        let out = adapter.transform_children(plan).unwrap().data;

        assert!(
            out.downcast_ref::<ShuffleReaderExec>().is_some(),
            "expected ShuffleReaderExec but got {}",
            out.name()
        );
    }

    /// A hash repartition that claims its input's order becomes an exchange
    /// with a sort on top, since the shuffle itself loses the order the
    /// operators above rely on. It claims it when planned to preserve it, and
    /// also when its input has a single partition.
    #[test]
    fn order_claiming_hash_repartition_is_sorted_after_the_exchange() {
        let schema = f64_schema();
        let sort_lex = LexOrdering::new(vec![asc(&schema, "v")]).unwrap();
        let sorted = |partitions: usize| {
            let empty: Vec<Vec<RecordBatch>> = vec![vec![]; partitions];
            let source =
                MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();
            Arc::new(
                SortExec::new(sort_lex.clone(), source).with_preserve_partitioning(true),
            ) as Arc<dyn ExecutionPlan>
        };
        let column = Arc::new(Column::new_with_schema("v", &schema).unwrap());
        let partitioning = Partitioning::Hash(vec![column], 2);
        let exchange_for = |repartition: &RepartitionExec| {
            let exchange = ExchangeExec::new(
                Arc::clone(repartition.input()),
                Some(repartition.partitioning().clone()),
                0,
            );
            replace_with_shuffle(repartition, Arc::new(exchange))
        };
        let assert_sorted_exchange = |plan: Arc<dyn ExecutionPlan>| {
            let sort = plan
                .downcast_ref::<SortExec>()
                .unwrap_or_else(|| panic!("expected SortExec but got {}", plan.name()));
            assert!(sort.preserve_partitioning());
            assert_eq!(sort.expr(), &sort_lex);
            assert!(sort.input().is::<ExchangeExec>());
            assert_eq!(plan.output_ordering(), Some(&sort_lex));
        };

        let repartition = RepartitionExec::try_new(sorted(2), partitioning.clone())
            .unwrap()
            .with_preserve_order();
        assert!(repartition.preserve_order(), "setup: must preserve order");
        assert_sorted_exchange(exchange_for(&repartition));

        let repartition =
            RepartitionExec::try_new(sorted(1), partitioning.clone()).unwrap();
        assert!(!repartition.preserve_order(), "setup: one input partition");
        assert!(
            repartition.properties().output_ordering().is_some(),
            "setup: claims order"
        );
        assert_sorted_exchange(exchange_for(&repartition));

        let repartition = RepartitionExec::try_new(sorted(2), partitioning).unwrap();
        assert!(
            repartition.properties().output_ordering().is_none(),
            "setup: claims none"
        );
        let plan = exchange_for(&repartition);
        assert!(plan.is::<ExchangeExec>(), "got {}", plan.name());
    }

    /// The consuming merge's row limit must reach the reader. The merge is
    /// rebuilt around the new reader, so a dropped limit is silent.
    #[test]
    fn pushes_consumer_limit_into_range_reader() {
        let schema = f64_schema();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![]];
        let source =
            MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();
        let sort_lex = LexOrdering::new(vec![asc(&schema, "v")]).unwrap();
        let sorted = Arc::new(
            SortExec::new(sort_lex.clone(), source).with_preserve_partitioning(true),
        ) as Arc<dyn ExecutionPlan>;

        let exchange = ExchangeExec::new(sorted, None, 0);
        exchange.set_stage_id(1);
        exchange.resolve_shuffle_partitions(vec![vec![]]);
        let merge = Arc::new(
            SortPreservingMergeExec::new(sort_lex, Arc::new(exchange))
                .with_fetch(Some(7)),
        ) as Arc<dyn ExecutionPlan>;

        let mut adapter = BallistaAdapter::default();
        let out = adapter.transform_children(merge).unwrap().data;

        let children = out.children();
        let reader = children[0]
            .downcast_ref::<RangeShuffleReaderExec>()
            .unwrap_or_else(|| {
                panic!("expected a range reader, got {}", children[0].name())
            });
        assert_eq!(reader.fetch(), Some(7));
    }

    /// Wrap `input` in the passthrough writer and run the swap the way
    /// `adapt_to_ballista` does, returning the writer that came back.
    fn writer_for(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ShuffleWriter> {
        let work_dir = TempDir::new().unwrap();
        let exchange = ExchangeExec::new(Arc::clone(&input), None, 0);
        exchange.set_stage_id(1);
        exchange.resolve_shuffle_partitions(vec![vec![]]);
        let writer = Arc::new(
            ShuffleWriterExec::try_new(
                JobId::from("job"),
                1,
                input,
                work_dir.path().to_string_lossy().into_owned(),
            )
            .unwrap(),
        );
        use_range_shuffle_writer(writer, &exchange).unwrap()
    }

    /// A sort above a shuffle boundary declares an ordering but leaves every
    /// consumer wanting every byte, so the seekable format must not be planted.
    /// This is the TPC-DS q23 shape, where planting it wrote a file the stage's
    /// own reader then failed to open.
    #[test]
    fn keeps_passthrough_writer_when_only_sorted() {
        let schema = f64_schema();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![]];
        let source =
            MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();
        let sort_lex = LexOrdering::new(vec![asc(&schema, "v")]).unwrap();
        let sorted =
            Arc::new(SortExec::new(sort_lex, source).with_preserve_partitioning(true))
                as Arc<dyn ExecutionPlan>;

        let writer = writer_for(sorted);
        let as_plan: &dyn ExecutionPlan = writer.as_ref();
        assert!(
            as_plan.downcast_ref::<ShuffleWriterExec>().is_some(),
            "expected the passthrough writer but got {}",
            as_plan.name()
        );
    }

    /// Range-repartitioned output is what the seekable format exists for: each
    /// consumer owns a value range and can seek to the bytes covering it.
    #[test]
    fn plants_range_writer_when_range_repartitioned() {
        let schema = f64_schema();
        let empty: Vec<Vec<RecordBatch>> = vec![vec![]];
        let source =
            MemorySourceConfig::try_new_exec(&empty, schema.clone(), None).unwrap();
        let sort_lex = LexOrdering::new(vec![asc(&schema, "v")]).unwrap();
        let sorted =
            Arc::new(SortExec::new(sort_lex, source).with_preserve_partitioning(true));
        let repartitioned = Arc::new(
            OrderedRangeRepartitionExec::try_new(sorted, vec![asc(&schema, "v")], 4)
                .unwrap(),
        ) as Arc<dyn ExecutionPlan>;

        let writer = writer_for(repartitioned);
        let as_plan: &dyn ExecutionPlan = writer.as_ref();
        assert!(
            as_plan.downcast_ref::<RangeShuffleWriterExec>().is_some(),
            "expected RangeShuffleWriterExec but got {}",
            as_plan.name()
        );
    }
}
