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

//! Functional tests for [`CoalescePartitionsRule`]: drive a query through
//! `AdaptivePlanner`, finalize the upstream stage with synthetic per-partition
//! byte stats, and snapshot the displayed plan tree so the rule's effect on
//! the leaf `ExchangeExec` is visible at the `coalesce=K of M` field.
//!
//! Each test uses small synthetic byte sizes paired with a small
//! `coalesce_target_partition_bytes` so the bin-pack outcome is hand-traceable
//! against `split_size_list_by_target_size`.

use crate::state::aqe::planner::{AdaptivePlanner, AdaptiveStageInfo};
use crate::state::aqe::test::{
    coalesce_config, coalesce_context, mock_batch, partitions_with_byte_sizes,
    register_partitioned_table,
};
use ballista_core::assert_plan;
use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Happy path: M=8 upstream partitions @ 50 bytes each, target=200.
/// Bin-pack trace (small_factor=0.2 → 40, merged_factor=1.2 → 240):
///   i=0..3 accumulate into bucket=200; i=4 overshoots, flush, start new;
///   i=5..7 accumulate into bucket=200; post-loop merge is rejected
///   (200 + 200 = 400, not below 240). Result: K=2.
/// Plan tree therefore shows `coalesce=2 of 8` on the leaf Exchange after
/// stage 0 finalizes.
#[tokio::test]
async fn should_attach_coalesce_when_partitions_pack_below_m()
-> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, true);
    ctx.register_batch("t", mock_batch()?)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select min(a) as c0, c as c2 from t group by c",
    )
    .await?;

    // Before any stage finalizes the leaves are unresolved, so the rule
    // no-ops: `coalesce=none`.
    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=1, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
          ExchangeExec: partitioning=Hash([c@0], 8), plan_id=0, stage_id=pending, stage_resolved=false
            AggregateExec: mode=Partial, gby=[c@1 as c], aggr=[min(t.a)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    // Surface the runnable stage so its id is registered before we finalize.
    let _ = planner.runnable_stages()?.unwrap();

    // Finalize stage 0 with 8 partitions of 50 bytes each (total = 400, target = 200).
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[50; 8]))?;

    // Surface the next runnable stage — this is where `CoalescePartitionsRule`
    // fires per-stage on the downstream consumer and attaches the
    // `CoalescePlan` to plan_id=0.
    let _ = planner.runnable_stages()?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=1, stage_id=1, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
          ExchangeExec: partitioning=Hash([c@0], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=2 of 8
            AggregateExec: mode=Partial, gby=[c@1 as c], aggr=[min(t.a)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    Ok(())
}

/// Disabled path: same inputs as above but `ballista.planner.coalesce.enabled=false`.
/// The rule short-circuits at the first statement of `optimize()` and returns
/// the plan untouched, so the leaf Exchange's coalesce slot stays None.
#[tokio::test]
async fn should_skip_coalesce_when_rule_disabled() -> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, false);
    ctx.register_batch("t", mock_batch()?)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select min(a) as c0, c as c2 from t group by c",
    )
    .await?;

    let _ = planner.runnable_stages()?.unwrap();
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[50; 8]))?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=1, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
          ExchangeExec: partitioning=Hash([c@0], 8), plan_id=0, stage_id=0, stage_resolved=true
            AggregateExec: mode=Partial, gby=[c@1 as c], aggr=[min(t.a)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    Ok(())
}

/// Range-repartition bail: same happy-path inputs (M=8 @ 50 bytes, target=200),
/// but we park a `RangeRepartitionRouting` slot on the leaf `ExchangeExec`
/// before the downstream optimizer pass fires — mirrors what `SchedulerAqe`
/// does after a range-repartitioned stage completes. Coalesce K and
/// range-repartition K' would independently commit to different partition
/// counts on the same exchange. Contiguous coalescing is compatible with
/// range partitioning in principle (apache/datafusion-ballista#2220),
/// but until we merge cuts alongside groups the rule bails.
#[tokio::test]
async fn should_skip_coalesce_when_leaf_has_range_repartition_routing()
-> datafusion::error::Result<()> {
    use crate::state::aqe::execution_plan::RangeRepartitionRouting;
    use datafusion::physical_expr::expressions::Column;

    let ctx = coalesce_context(8, true);
    ctx.register_batch("t", mock_batch()?)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select min(a) as c0, c as c2 from t group by c",
    )
    .await?;

    let _ = planner.runnable_stages()?.unwrap();

    // Park routing on the upstream exchange while it's still in the
    // runnable cache — `finalise_stage_internal` will remove it. Mirrors
    // `SchedulerAqe`: `set_repartition_routing` runs before
    // `resolve_stage_partitions` at the boundary. 7 cuts → K=8, matching
    // the hash-partitioning's M=8 so the adapter's `PerPartitionFilterExec`
    // builds cleanly; the point of the test is the rule's bail decision,
    // not a realistic end-to-end range-repartition query.
    planner.set_repartition_routing(
        0,
        RangeRepartitionRouting {
            cuts: [10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0]
                .into_iter()
                .map(|v| ScalarValue::Float64(Some(v)))
                .collect(),
            nulls_first: true,
            routing_expr: Arc::new(Column::new("c", 0)),
        },
    )?;

    // Resolve partitions → triggers `replan_stages`, where
    // `CoalescePartitionsRule` fires on the downstream subtree and sees a
    // range-repartitioned leaf → bails.
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[50; 8]))?;
    let _ = planner.runnable_stages()?;

    // No `coalesce=` on plan_id=0; `range_repartition_cuts=7` present.
    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=1, stage_id=1, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
          ExchangeExec: partitioning=Hash([c@0], 8), plan_id=0, stage_id=0, stage_resolved=true, range_repartition_cuts=7
            AggregateExec: mode=Partial, gby=[c@1 as c], aggr=[min(t.a)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    Ok(())
}

/// Degenerate K=M path: every partition is already at target. Bin-pack
/// flushes after each one (adding the next would exceed target=200), and
/// the post-flush merge is rejected (each bucket = 300, neither small nor
/// combinable). K = M = 8 → the rule treats it as no work and returns the
/// plan as-is.
#[tokio::test]
async fn should_skip_coalesce_when_partitions_are_full() -> datafusion::error::Result<()>
{
    let ctx = coalesce_context(8, true);
    ctx.register_batch("t", mock_batch()?)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select min(a) as c0, c as c2 from t group by c",
    )
    .await?;

    let _ = planner.runnable_stages()?.unwrap();
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[300; 8]))?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=1, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
          ExchangeExec: partitioning=Hash([c@0], 8), plan_id=0, stage_id=0, stage_resolved=true
            AggregateExec: mode=Partial, gby=[c@1 as c], aggr=[min(t.a)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    Ok(())
}

/// Partitioned hash join: both sides shuffled by the join key, both leaf
/// Exchanges live in the same final-stage subtree. Per-leaf bytes
/// `[25; 8]` × 2 leaves → summed `[50; 8]` → bin-pack at target=200
/// collapses to K=2 (same trace as the happy-path test). Both leaves get
/// the SAME `CoalescePlan` so the join's partition-count requirement holds
/// across the rewrite.
#[tokio::test]
async fn should_attach_coalesce_to_both_sides_of_hash_join()
-> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, true);
    register_partitioned_table(&ctx, "t1", 8)?;
    register_partitioned_table(&ctx, "t2", 8)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select t1.a, t2.b from t1 join t2 on t1.c = t2.c",
    )
    .await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(2, stages.len());

    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[25; 8]))?;
    planner.finalise_stage_internal(1, partitions_with_byte_sizes(&[25; 8]))?;

    // Surface the join stage so `CoalescePartitionsRule` fires per-stage and
    // attaches the shared `CoalescePlan` to both leaf Exchanges.
    let _ = planner.runnable_stages()?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=2, stage_id=2, stage_resolved=false
      SortMergeJoinExec: join_type=Inner, on=[(c@1, c@1)], projection=[a@0, b@2]
        SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@1], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=2 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
        SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@1], 8), plan_id=1, stage_id=1, stage_resolved=true, coalesce=2 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
    ");

    Ok(())
}

/// Sort-merge join: same shuffle structure as the hash-join case, but
/// DataFusion picks `SortMergeJoinExec` when `prefer_hash_join=false`. The
/// rule is structural — it walks down to the leaf Exchanges and attaches
/// `CoalescePlan` regardless of the parent join kind. Per-leaf bytes
/// `[25; 8]` × 2 leaves trace identically to the hash-join case → K=2.
#[tokio::test]
async fn should_attach_coalesce_to_both_sides_of_sort_merge_join()
-> datafusion::error::Result<()> {
    let config =
        coalesce_config(8, true).set_bool("datafusion.optimizer.prefer_hash_join", false);

    let ctx = SessionContext::new_with_config(config);
    register_partitioned_table(&ctx, "t1", 8)?;
    register_partitioned_table(&ctx, "t2", 8)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select t1.a, t2.b from t1 join t2 on t1.c = t2.c",
    )
    .await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(2, stages.len());

    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[25; 8]))?;
    planner.finalise_stage_internal(1, partitions_with_byte_sizes(&[25; 8]))?;

    // Surface the join stage so `CoalescePartitionsRule` fires per-stage.
    let _ = planner.runnable_stages()?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=2, stage_id=2, stage_resolved=false
      SortMergeJoinExec: join_type=Inner, on=[(c@1, c@1)], projection=[a@0, b@2]
        SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@1], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=2 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
        SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@1], 8), plan_id=1, stage_id=1, stage_resolved=true, coalesce=2 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
    ");

    Ok(())
}

/// Two hash joins in one final stage: 3 upstream Exchanges feed the join
/// chain (t1 ⋈ t2 ⋈ t3 on a shared key). Per-leaf bytes `[16; 8]` × 3
/// leaves → summed `[48; 8]`. Bin-pack at target=200: 4 partitions fill
/// bucket to 192, 5th overshoots (240 > 200) and flushes; next bucket fills
/// remaining 4 to 192; post-loop merge rejected. K=2.
/// All three leaves get the same `CoalescePlan`.
#[tokio::test]
async fn should_attach_coalesce_to_all_three_legs_of_two_hash_joins()
-> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, true);
    register_partitioned_table(&ctx, "t1", 8)?;
    register_partitioned_table(&ctx, "t2", 8)?;
    register_partitioned_table(&ctx, "t3", 8)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select t1.a, t2.b, t3.c from t1 join t2 on t1.c = t2.c \
             join t3 on t1.c = t3.c",
    )
    .await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(3, stages.len());

    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[16; 8]))?;
    planner.finalise_stage_internal(1, partitions_with_byte_sizes(&[16; 8]))?;
    planner.finalise_stage_internal(2, partitions_with_byte_sizes(&[16; 8]))?;

    // Surface the join stage so `CoalescePartitionsRule` fires per-stage and
    // attaches the same `CoalescePlan` to all three leaf Exchanges.
    let _ = planner.runnable_stages()?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=3, stage_id=3, stage_resolved=false
      SortMergeJoinExec: join_type=Inner, on=[(c@1, c@0)], projection=[a@0, b@2, c@3]
        SortMergeJoinExec: join_type=Inner, on=[(c@1, c@1)], projection=[a@0, c@1, b@2]
          SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
            ExchangeExec: partitioning=Hash([c@1], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=2 of 8
              DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
          SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
            ExchangeExec: partitioning=Hash([c@1], 8), plan_id=1, stage_id=1, stage_resolved=true, coalesce=2 of 8
              DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
        SortExec: expr=[c@0 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@0], 8), plan_id=2, stage_id=2, stage_resolved=true, coalesce=2 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
    ");

    Ok(())
}

/// End-to-end: after the rule attaches `coalesce=K of M` to a leaf Exchange,
/// the adapter must build the downstream `ShuffleReaderExec` with `K`
/// partitions instead of `M`. The next runnable stage's plan tree is the
/// proof — its `ShuffleReaderExec: partitioning: Hash([c@0], 2)` shows the
/// rule's decision has flowed through the adapter into the runnable plan,
/// not just sitting on the Exchange as metadata.
#[tokio::test]
async fn shuffle_reader_uses_coalesced_k_when_rule_fires() -> datafusion::error::Result<()>
{
    let ctx = coalesce_context(8, true);
    ctx.register_batch("t", mock_batch()?)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select min(a) as c0, max(b) as c1, c as c2 from t group by c",
    )
    .await?;

    // Stage 0 is the upstream shuffle writer, partitioning by `c` into M=8.
    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages[0].plan.as_ref(),  @ r"
    SortShuffleWriterExec: partitioning=Hash([c@0], 8)
      AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
        DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    // Finalize stage 0 with 8 partitions × 50 bytes. Bin-pack at target=200
    // yields K=2 (same trace as the happy-path test).
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[50; 8]))?;

    // Stage 1 is the final stage. Its `ShuffleReaderExec` exposes K=2
    // partitions — the rule's coalesce decision is now baked into the
    // adapter's reader-construction path.
    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages[0].plan.as_ref(),  @ r"
    ShuffleWriterExec: partitioning: Hash([c2@2], 2)
      ProjectionExec: expr=[min(t.a)@1 as c0, max(t.b)@2 as c1, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a), max(t.b)]
          ShuffleReaderExec: upstream_stage: 0, partitioning: Hash([c@0], 2), coalesce: 2 of 8
    ");

    Ok(())
}

/// A shuffle that fits in one target-sized partition coalesces all the way
/// down to `K=1`: M=8 upstream partitions @ 10 bytes never overshoot
/// target=200, so all 80 bytes land in one bucket and the stage that reads
/// them runs as one task instead of eight.
#[tokio::test]
async fn should_coalesce_to_one_partition_when_shuffle_fits_target()
-> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, true);
    ctx.register_batch("t", mock_batch()?)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select min(a) as c0, c as c2 from t group by c",
    )
    .await?;

    let _ = planner.runnable_stages()?.unwrap();
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[10; 8]))?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages[0].plan.as_ref(),  @ r"
    ShuffleWriterExec: partitioning: Hash([c2@1], 1)
      ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
          ShuffleReaderExec: upstream_stage: 0, partitioning: Hash([c@0], 1), coalesce: 1 of 8
    ");

    Ok(())
}

/// Both legs of a partitioned join coalesce to `K=1` together: per-leaf
/// `[10; 8]` sums to `[20; 8]`, 160 bytes in all, under target=200. They
/// share one `CoalescePlan`, so the single partition on each side holds every
/// hash bucket.
#[tokio::test]
async fn should_coalesce_both_sides_of_join_to_one_partition()
-> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, true);
    register_partitioned_table(&ctx, "t1", 8)?;
    register_partitioned_table(&ctx, "t2", 8)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select t1.a, t2.b from t1 join t2 on t1.c = t2.c",
    )
    .await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(2, stages.len());
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[10; 8]))?;
    planner.finalise_stage_internal(1, partitions_with_byte_sizes(&[10; 8]))?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_eq!(stages[0].plan.input_partition_count(), 1);
    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=2, stage_id=2, stage_resolved=false
      SortMergeJoinExec: join_type=Inner, on=[(c@1, c@1)], projection=[a@0, b@2]
        SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@1], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=1 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
        SortExec: expr=[c@1 ASC], preserve_partitioning=[true]
          ExchangeExec: partitioning=Hash([c@1], 8), plan_id=1, stage_id=1, stage_resolved=true, coalesce=1 of 8
            DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
    ");

    Ok(())
}

/// The stage that merges `select a, c from t order by a`, once the stage below
/// it has written 8 sorted partitions of `sizes` bytes.
async fn order_by_merge_stage(
    sizes: &[u64],
) -> datafusion::error::Result<AdaptiveStageInfo> {
    let ctx = coalesce_context(8, true);
    register_partitioned_table(&ctx, "t", 8)?;

    let mut planner =
        AdaptivePlanner::from_physical_sql(&ctx, "select a, c from t order by a").await?;

    let _ = planner.runnable_stages()?.unwrap();
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(sizes))?;

    let mut stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    Ok(stages.remove(0))
}

/// A sorted shuffle is read back with a k-way merge per partition, which the
/// coalesced reader can't do: it concatenates a group's files. Coalescing it
/// would feed the `SortPreservingMergeExec` above unsorted input, so the rule
/// leaves it alone whether the bin-pack says `K=1` (`[10; 8]`) or `K=2`
/// (`[50; 8]`).
#[tokio::test]
async fn should_skip_coalesce_when_leaf_is_sorted() -> datafusion::error::Result<()> {
    let one = order_by_merge_stage(&[10; 8]).await?;
    assert_plan!(one.plan.as_ref(),  @ r"
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      SortPreservingMergeExec: [a@0 ASC NULLS LAST]
        RangeShuffleReaderExec: upstream_stage: 0, partitions: 8, ordering: a@0 ASC NULLS LAST, bounds: none
    ");

    let two = order_by_merge_stage(&[50; 8]).await?;
    assert_plan!(two.plan.as_ref(),  @ r"
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      SortPreservingMergeExec: [a@0 ASC NULLS LAST]
        RangeShuffleReaderExec: upstream_stage: 0, partitions: 8, ordering: a@0 ASC NULLS LAST, bounds: none
    ");

    Ok(())
}

/// The join stage below a `CoalescePartitionsExec` writes one partition per
/// partition it reads, so coalescing its inputs to `2 of 8` leaves it writing
/// 2 partitions where its boundary declares 8. The final stage was planned for
/// those 8, so the join stage still resolves all 8, 6 of them empty. A reader
/// built from 2 would be asked for partitions it has no locations for.
#[tokio::test]
async fn should_resolve_every_declared_partition_of_coalesced_passthrough_stage()
-> datafusion::error::Result<()> {
    let ctx = coalesce_context(8, true);
    register_partitioned_table(&ctx, "t1", 8)?;
    register_partitioned_table(&ctx, "t2", 8)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select count(*), sum(t1.a + t2.b) from t1 join t2 on t1.c = t2.c",
    )
    .await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(2, stages.len());
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[25; 8]))?;
    planner.finalise_stage_internal(1, partitions_with_byte_sizes(&[25; 8]))?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    let join_stage = &stages[0].plan;
    assert_eq!(join_stage.input_partition_count(), 2);
    assert!(join_stage.shuffle_output_partitioning().is_none());

    let stage_id = join_stage.stage_id();
    planner.update_exchange_locations(
        stage_id,
        partitions_with_byte_sizes(&[1; 2])
            .into_iter()
            .flatten()
            .collect(),
    )?;
    let output = planner.take_stage_output_partitions(stage_id)?;
    assert_eq!(
        output.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 1, 0, 0, 0, 0, 0, 0]
    );

    Ok(())
}

#[tokio::test]
async fn should_coalesce_the_readers_of_a_shared_stage() -> datafusion::error::Result<()>
{
    let ctx = coalesce_context(8, true);
    register_partitioned_table(&ctx, "t1", 8)?;
    register_partitioned_table(&ctx, "t2", 8)?;

    let mut planner = AdaptivePlanner::from_physical_sql(
        &ctx,
        "select count(*) from t1 join t2 on t1.c = t2.c",
    )
    .await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    planner.finalise_stage_internal(0, partitions_with_byte_sizes(&[25; 8]))?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_eq!(stages[0].plan.input_partition_count(), 2);
    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=2, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
        AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
          CoalescePartitionsExec
            ExchangeExec: partitioning=None, plan_id=3, stage_id=1, stage_resolved=false
              AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
                SortMergeJoinExec: join_type=Inner, on=[(c@0, c@0)], projection=[]
                  SortExec: expr=[c@0 ASC], preserve_partitioning=[true]
                    ExchangeExec: partitioning=Hash([c@0], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=2 of 8
                      DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
                  SortExec: expr=[c@0 ASC], preserve_partitioning=[true]
                    ExchangeExec: partitioning=Hash([c@0], 8), plan_id=1, stage_id=0, stage_resolved=true, coalesce=2 of 8
                      DataSourceExec: partitions=8, partition_sizes=[1, 1, 1, 1, 1, 1, 1, 1]
    ");

    Ok(())
}

/// Runs every stage of an aggregate query over a two-partition table to
/// completion, failing if AQE keeps creating new stages.
async fn run_aggregate_to_completion(
    query: &str,
) -> datafusion::error::Result<AdaptivePlanner> {
    let ctx = coalesce_context(8, true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 1, 2])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    )?;
    let table = MemTable::try_new(schema, vec![vec![batch.clone()], vec![batch]])?;
    ctx.register_table("t", Arc::new(table))?;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, query).await?;
    let mut completed_stages = 0;
    while let Some(mut stages) = planner.runnable_stages()? {
        stages.sort_by_key(|stage| stage.plan.stage_id());
        for stage in stages {
            let output_count = stage
                .plan
                .shuffle_output_partitioning()
                .map(|partitioning| partitioning.partition_count())
                .unwrap_or_else(|| stage.plan.input_partition_count());
            assert!(
                completed_stages < 20,
                "AQE created too many stages for {query}"
            );
            planner.finalise_stage_internal(
                stage.plan.stage_id(),
                partitions_with_byte_sizes(&vec![64; output_count]),
            )?;
            completed_stages += 1;
        }
    }
    Ok(planner)
}

/// Expression-based ORDER BY after aggregation must not keep adding stages.
#[tokio::test]
async fn should_replan_aggregate_ordered_by_negated_aggregate()
-> datafusion::error::Result<()> {
    let planner = run_aggregate_to_completion(
        "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY -sum(v)",
    )
    .await?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=1, stage_id=2, stage_resolved=true
      SortPreservingMergeExec: [(- s@1) ASC NULLS LAST]
        ExchangeExec: partitioning=None, plan_id=2, stage_id=1, stage_resolved=true
          SortExec: expr=[(- s@1) ASC NULLS LAST], preserve_partitioning=[true]
            ProjectionExec: expr=[k@0 as k, sum(t.v)@1 as s]
              AggregateExec: mode=FinalPartitioned, gby=[k@0 as k], aggr=[sum(t.v)]
                ExchangeExec: partitioning=Hash([k@0], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=3 of 8
                  AggregateExec: mode=Partial, gby=[k@0 as k], aggr=[sum(t.v)]
                    DataSourceExec: partitions=2, partition_sizes=[1, 1]
    ");

    Ok(())
}

/// Same, with the sort expression built on the alias.
#[tokio::test]
async fn should_replan_aggregate_ordered_by_alias_expression()
-> datafusion::error::Result<()> {
    let planner = run_aggregate_to_completion(
        "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY s + 1",
    )
    .await?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=1, stage_id=2, stage_resolved=true
      SortPreservingMergeExec: [s@1 + 1 ASC NULLS LAST]
        ExchangeExec: partitioning=None, plan_id=2, stage_id=1, stage_resolved=true
          SortExec: expr=[s@1 + 1 ASC NULLS LAST], preserve_partitioning=[true]
            ProjectionExec: expr=[k@0 as k, sum(t.v)@1 as s]
              AggregateExec: mode=FinalPartitioned, gby=[k@0 as k], aggr=[sum(t.v)]
                ExchangeExec: partitioning=Hash([k@0], 8), plan_id=0, stage_id=0, stage_resolved=true, coalesce=3 of 8
                  AggregateExec: mode=Partial, gby=[k@0 as k], aggr=[sum(t.v)]
                    DataSourceExec: partitions=2, partition_sizes=[1, 1]
    ");

    Ok(())
}
