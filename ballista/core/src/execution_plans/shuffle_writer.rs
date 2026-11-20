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

//! ShuffleWriterExec represents a section of a query plan that has consistent partitioning and
//! can be executed as one unit with each partition being executed in parallel. The output of each
//! partition is re-partitioned and streamed to disk in Arrow IPC format. Future stages of the query
//! will use the ShuffleReaderExec to read these results.

use std::fmt::Debug;
use std::future::Future;
use std::iter::Iterator;
use std::sync::Arc;
use std::time::Instant;

use crate::JobId;
use crate::error::BallistaError;
use crate::execution_plans::{
    ObservedWindowState, OrderedRangeRepartitionExec, PartitionedBoundedWindowAggExec,
    PipelinedShuffleWriterExec, SortShuffleWriterExec, UnorderedRangeRepartitionExec,
    create_shuffle_path,
};
use crate::extension::SessionConfigExt;
use crate::utils;

use crate::hll::{HyperLogLog, HyperLogLogUnion};
use crate::serde::protobuf::{
    ColumnSketch, ShuffleWritePartition, SketchType, TaskColumnStats,
};
use crate::serde::scheduler::PartitionStats;
use datafusion::arrow::array::{
    ArrayBuilder, ArrayRef, StringBuilder, StructBuilder, UInt32Builder, UInt64Builder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::metrics::{
    self, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};

use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    RecordBatchStream, SendableRecordBatchStream, Statistics, StatisticsArgs,
    statistics::ChildStats,
};
use futures::{Stream, StreamExt, TryStreamExt};
use std::pin::Pin;
use std::task::{Context, Poll};

use datafusion::execution::context::TaskContext;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use log::debug;
use std::sync::{Mutex, Weak};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::shuffle_writer_trait::ShuffleWriter;

/// Rule for translating a passthrough writer's local output-partition index
/// (`0..plan.output_partitioning().partition_count()`) to a global partition
/// id — the thing that ends up in `ShuffleWritePartition.partition_id` and
/// keys `PartitionLocation`s downstream.
#[derive(Debug, Clone)]
pub(crate) enum GlobalPartitionMap {
    /// The plan collapses to a single output partition (e.g.
    /// `SortPreservingMergeExec`). Every local index → global partition 0.
    Collapsed,
    /// The plan re-establishes a fresh K-space of output partitions — every
    /// operator that fans rows into K distinct outputs and assigns each output
    /// a fresh index. `RepartitionExec::Hash(_, K)` and
    /// `RepartitionExec::RoundRobinBatch(K)` qualify;
    /// `UnorderedRangeRepartitionExec` (range-routed) qualifies too. Local
    /// index == global (0..K) regardless of the routing algorithm — the K-space
    /// is per-stage and per-task-slot, `file_id` disambiguates the same
    /// `partition_id` across producers.
    KSpace,
    /// Nothing between the writer and the leaves rewrites partitioning —
    /// local index `i` is `slice[i]` globally. Empty when no slice was
    /// stamped, in which case local is used as-is (identity).
    PassThrough(Vec<usize>),
}

impl GlobalPartitionMap {
    pub(crate) fn resolve(&self, local: usize) -> u64 {
        match self {
            GlobalPartitionMap::Collapsed => 0,
            GlobalPartitionMap::KSpace => local as u64,
            GlobalPartitionMap::PassThrough(slice) => {
                slice.get(local).copied().unwrap_or(local) as u64
            }
        }
    }
}

/// Walk from `plan` toward the leaves, stopping at the first operator that
/// determines the output partitioning shape:
///
/// - `SortPreservingMergeExec` → `Collapsed` (fan-in to 1).
/// - `RepartitionExec(Hash|RoundRobin)` → `KSpace` (fresh K-space by hash /
///   round-robin routing).
/// - `UnorderedRangeRepartitionExec` / `OrderedRangeRepartitionExec` →
///   `KSpace` (fresh K-space by range routing, unordered or order-preserving).
///   Same shape as hash-repartition from the writer's perspective: K distinct
///   outputs, local index == global partition, `file_id` disambiguates across
///   producers. Content-range info (which K-slot holds which value range)
///   travels through the separate `RuntimeStatsExec` sketch-report channel.
/// - Otherwise recurse into the sole child (Filter/Sort/Projection/… are
///   partitioning-preserving passthroughs).
/// - If we hit a leaf or a fan-in without recognising it, treat it as
///   passthrough (the caller passes `global_output_partition_ids`).
pub(crate) fn walk_child_partition_mapping(
    plan: &Arc<dyn ExecutionPlan>,
    global_output_partition_ids: &[usize],
) -> GlobalPartitionMap {
    if plan.is::<SortPreservingMergeExec>() {
        return GlobalPartitionMap::Collapsed;
    }
    if let Some(repart) = plan.downcast_ref::<RepartitionExec>() {
        match repart.partitioning() {
            Partitioning::Hash(_, _) | Partitioning::RoundRobinBatch(_) => {
                return GlobalPartitionMap::KSpace;
            }
            Partitioning::Range(_) => {
                // Range-partitioning also freshly numbers its K outputs by
                // range bucket, so it forms a K-space just like Hash. Global
                // input ids from before the repartition are meaningless here.
                return GlobalPartitionMap::KSpace;
            }
            Partitioning::UnknownPartitioning(_) => {
                // RepartitionExec still exchanges rows and freshly numbers
                // its K outputs, so global_output_partition_ids[local] would be a
                // meaningless mapping. DataFusion's BatchPartitioner also
                // rejects this scheme (`not_impl_err!`), so reaching this
                // arm means an upstream invariant has broken — fail loudly.
                panic!(
                    "unexpected RepartitionExec::UnknownPartitioning \
                     in shuffle-writer child plan"
                );
            }
        }
    }
    if plan.is::<UnorderedRangeRepartitionExec>()
        || plan.is::<OrderedRangeRepartitionExec>()
    {
        return GlobalPartitionMap::KSpace;
    }
    let children = plan.children();
    if children.len() == 1 {
        return walk_child_partition_mapping(children[0], global_output_partition_ids);
    }
    GlobalPartitionMap::PassThrough(global_output_partition_ids.to_vec())
}

/// Compute the set of global output partition ids a task's writer will
/// produce, given the global *input* partition ids the task consumes.
///
/// This is called on the scheduler when preparing a `TaskDefinition` for
/// the wire. The executor-side writer then uses these ids directly rather
/// than re-walking the plan.
///
/// Two cases:
///
/// - `SortShuffleWriter` — KSpace by construction, however it routes rows (by
///   hash, range or partition id); the K-space `[0..K-1]` is intrinsic. Input
///   ids are irrelevant.
/// - `ShuffleWriter` — always passthrough; the child's plan shape decides:
///   - `SortPreservingMergeExec` in the child chain → `[0]` (collapse).
///   - `RepartitionExec(Hash|RoundRobin)` in the child chain → `[0..K-1]`.
///   - Otherwise (leaf-preserved partitioning) → the input ids as-is.
///
/// Any other plan root is treated as a passthrough of the input ids —
/// this is the compat crutch for tests and codepaths that call the
/// helper without a real writer at the root.
pub fn compute_global_output_partition_ids(
    stage_plan: &Arc<dyn ExecutionPlan>,
    global_input_partition_ids: &[usize],
) -> Vec<usize> {
    if let Some(w) = stage_plan.downcast_ref::<SortShuffleWriterExec>() {
        return (0..w.routing().partition_count()).collect();
    }
    if let Some(w) = stage_plan.downcast_ref::<PipelinedShuffleWriterExec>()
        && let Some(Partitioning::Hash(_, k)) = w.shuffle_output_partitioning()
    {
        return (0..*k).collect();
    }
    // The passthrough writers derive their ids the same way: they never
    // repartition, so the child plan's shape decides.
    if stage_plan.is::<ShuffleWriterExec>()
        || stage_plan.is::<crate::execution_plans::RangeShuffleWriterExec>()
        || stage_plan.is::<PipelinedShuffleWriterExec>()
    {
        let children = stage_plan.children();
        let [child] = children.as_slice() else {
            unreachable!("a passthrough shuffle writer always has exactly one child");
        };
        return match walk_child_partition_mapping(child, global_input_partition_ids) {
            GlobalPartitionMap::Collapsed => vec![0],
            GlobalPartitionMap::KSpace => {
                let k = child.properties().output_partitioning().partition_count();
                (0..k).collect()
            }
            GlobalPartitionMap::PassThrough(ids) => ids,
        };
    }
    global_input_partition_ids.to_vec()
}

/// Default bounded-channel capacity for the async-to-blocking I/O bridge.
pub const DEFAULT_SHUFFLE_CHANNEL_CAPACITY: usize = 8;

/// Shared state for the coordinator+handoff pattern (see range_repartition.rs
/// upstream for the reference design). The first `execute(N)` call spawns a
/// single coordinator task that owns all K writes; every `execute(N)` call
/// takes its own [`Handoff`] and awaits the summaries for partition N.
///
/// The receiver payload is a `Vec` so writers that produce multiple files per
/// output partition (e.g. `SortShuffleWriterExec` under a multi-partition
/// task, where each slice member yields one file each containing K logical
/// partitions) can hand the full set to a single `execute(N)` stream.
/// Passthrough / hash-repart writers produce at most one summary per slot.
pub(crate) struct WriterState {
    /// The coordinator spawned by the first `execute(N)` call, or `None`
    /// before that call. The state holds it weakly, so only the handoffs
    /// keep it running (see [`Handoff`]).
    coordinator: Option<Weak<SpawnedTask<()>>>,
    /// One receiver per output partition. `execute(N)` takes `handoffs[N]`;
    /// the coordinator holds the matching sender and pushes the summaries
    /// once partition N's files are closed.
    handoffs: Vec<Option<oneshot::Receiver<Result<Vec<ShuffleWritePartition>>>>>,
}

impl WriterState {
    /// Creates the state of a writer with `output_partition_count` output
    /// partitions, before its first `execute(N)` call.
    pub(crate) fn new(output_partition_count: usize) -> Self {
        Self {
            coordinator: None,
            handoffs: (0..output_partition_count).map(|_| None).collect(),
        }
    }

    /// Takes the handoff for `partition`, spawning the coordinator on the
    /// first call.
    ///
    /// The first call creates one oneshot per output partition and passes the
    /// senders to `spawn_coordinator`, which spawns the coordinator and returns
    /// its task. Fails when `partition` is out of range or the handoff of
    /// `partition` was already taken. The range check runs before the
    /// coordinator is spawned. `name`, the calling exec's name, starts the
    /// error message.
    pub(crate) fn take_handoff(
        &mut self,
        name: &str,
        partition: usize,
        spawn_coordinator: impl FnOnce(
            Vec<oneshot::Sender<Result<Vec<ShuffleWritePartition>>>>,
        ) -> SpawnedTask<()>,
    ) -> Result<Handoff> {
        let k = self.handoffs.len();
        let taken_or_out_of_range = || {
            DataFusionError::Internal(format!(
                "{name}: execute({partition}) called twice or out of range (have {k} partitions)"
            ))
        };
        if partition >= k {
            return Err(taken_or_out_of_range());
        }

        let coordinator = match &self.coordinator {
            Some(coordinator) => coordinator.upgrade(),
            None => {
                let mut senders = Vec::with_capacity(k);
                for slot in &mut self.handoffs {
                    let (tx, rx) = oneshot::channel();
                    senders.push(tx);
                    *slot = Some(rx);
                }
                let coordinator = Arc::new(spawn_coordinator(senders));
                self.coordinator = Some(Arc::downgrade(&coordinator));
                Some(coordinator)
            }
        };

        let summaries = self.handoffs[partition]
            .take()
            .ok_or_else(taken_or_out_of_range)?;
        Ok(Handoff {
            summaries,
            _coordinator: coordinator,
        })
    }
}

/// The receiver for one output partition's summaries, together with a share
/// of the coordinator task that sends them.
///
/// The coordinator runs while any handoff, or any stream built from one by
/// [`handoff_stream`], is alive. Dropping the last one aborts the
/// coordinator and the write tasks it owns, so a cancelled task stops reading
/// its input once it drops its `execute(N)` streams.
///
/// [`WriterState`] holds the coordinator weakly. A strong reference there
/// would keep the coordinator running after a cancel. Both the plan, which
/// the executor keeps to collect metrics, and the coordinator's own copy of
/// the writer hold the state.
pub(crate) struct Handoff {
    summaries: oneshot::Receiver<Result<Vec<ShuffleWritePartition>>>,
    /// `None` when the coordinator had already stopped before this handoff
    /// was taken. `summaries` then holds what it sent, or reports it gone.
    _coordinator: Option<Arc<SpawnedTask<()>>>,
}

impl Handoff {
    /// Waits for the summaries. The coordinator keeps running at least until
    /// this future completes or is dropped.
    async fn recv(self, name: &str) -> Result<Vec<ShuffleWritePartition>> {
        self.summaries.await.map_err(|_| {
            DataFusionError::Internal(format!(
                "{name} coordinator dropped without sending"
            ))
        })?
    }
}

/// Per-column statistics over everything a writer wrote: a logical null count
/// for every column, a minimum and maximum for the hash key columns
/// [`has_min_max`] accepts, plus a HyperLogLog distinct-count sketch for the
/// columns chosen by [`sketched_columns`]. Clones share the totals, so the executor can read them
/// from its copy of the writer once the task has finished.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnStatsCollector(Arc<Mutex<ColumnStatsTotals>>);

#[derive(Debug, Default)]
struct ColumnStatsTotals {
    null_counts: Vec<u64>,
    /// The columns that get a minimum and maximum.
    min_max_columns: Vec<usize>,
    /// One per written column, set by the first stream counted.
    min_max: Vec<MinMax>,
    /// `(column index, sketch)` for each sketched column.
    sketches: Vec<(usize, HyperLogLogUnion)>,
}

/// A column's running minimum and maximum, `None` if it has none.
type MinMax = Option<(MinAccumulator, MaxAccumulator)>;

/// Whether a column of `data_type` gets a minimum and maximum. Strings, binary
/// and floating point columns don't.
pub(crate) fn has_min_max(data_type: &DataType) -> bool {
    data_type.is_integer()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        )
}

fn new_min_max(data_type: &DataType) -> MinMax {
    if !has_min_max(data_type) {
        return None;
    }
    Some((
        MinAccumulator::try_new(data_type).ok()?,
        MaxAccumulator::try_new(data_type).ok()?,
    ))
}

/// A [`MinMax`] per column of `types`, empty except for `columns`.
fn new_min_maxes(types: &[DataType], columns: &[usize]) -> Vec<MinMax> {
    types
        .iter()
        .enumerate()
        .map(|(i, data_type)| {
            if columns.contains(&i) {
                new_min_max(data_type)
            } else {
                None
            }
        })
        .collect()
}

/// Folds `other` into `total`, dropping the column's range if they don't
/// combine.
fn merge_min_max(total: &mut MinMax, other: &mut MinMax) {
    let (Some((total_min, total_max)), Some((min, max))) =
        (total.as_mut(), other.as_mut())
    else {
        return;
    };
    let merged = (|| -> Result<()> {
        total_min.update_batch(&[min.evaluate()?.to_array()?])?;
        total_max.update_batch(&[max.evaluate()?.to_array()?])
    })();
    if merged.is_err() {
        *total = None;
    }
}

/// The columns a writer sketches: the plain column references among the hash
/// partitioning expressions, which are the join and grouping keys downstream
/// of the shuffle. Nothing is sketched for other partitionings or when
/// `enabled` is false.
pub(crate) fn sketched_columns(partitioning: &Partitioning, enabled: bool) -> Vec<usize> {
    let Partitioning::Hash(exprs, _) = partitioning else {
        return vec![];
    };
    if !enabled {
        return vec![];
    }
    let mut columns: Vec<usize> = exprs
        .iter()
        .filter_map(|expr| expr.downcast_ref::<Column>().map(Column::index))
        .collect();
    columns.sort_unstable();
    columns.dedup();
    columns
}

impl ColumnStatsCollector {
    /// Clears the totals and sizes them for `num_columns` columns, keeping a
    /// minimum and maximum of the ones in `min_max_columns` and sketching the
    /// ones in `sketched` at `precision`.
    pub(crate) fn reset(
        &self,
        num_columns: usize,
        min_max_columns: &[usize],
        sketched: &[usize],
        precision: u8,
    ) {
        if let Ok(mut totals) = self.0.lock() {
            *totals = ColumnStatsTotals {
                null_counts: vec![0; num_columns],
                min_max_columns: min_max_columns.to_vec(),
                min_max: Vec::new(),
                sketches: sketched
                    .iter()
                    .map(|&column| (column, HyperLogLogUnion::new(precision)))
                    .collect(),
            };
        }
    }

    /// Wraps `stream` so every batch it yields is added to these totals. Each
    /// stream counts on its own and adds its totals when dropped, so the
    /// partitions a task drains concurrently don't share a lock per batch.
    ///
    /// `ignored_column` is a column of `stream` that the writer routes on but
    /// does not write. It is left out, so the totals have one entry per
    /// written column. It must not be a sketched column.
    pub(crate) fn count(
        &self,
        stream: SendableRecordBatchStream,
        ignored_column: Option<usize>,
    ) -> SendableRecordBatchStream {
        let num_columns =
            stream.schema().fields().len() - usize::from(ignored_column.is_some());
        let written_types: Vec<DataType> = stream
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| Some(*i) != ignored_column)
            .map(|(_, field)| field.data_type().clone())
            .collect();
        let mut min_max_columns = Vec::new();
        let sketches = self
            .0
            .lock()
            .map(|mut totals| {
                min_max_columns.clone_from(&totals.min_max_columns);
                if totals.min_max.is_empty() {
                    totals.min_max = new_min_maxes(&written_types, &min_max_columns);
                }
                totals
                    .sketches
                    .iter()
                    .map(|(column, total)| (*column, HyperLogLog::new(total.precision())))
                    .collect()
            })
            .unwrap_or_default();
        Box::pin(ColumnStatsStream {
            input: stream,
            null_counts: vec![0; num_columns],
            min_max: new_min_maxes(&written_types, &min_max_columns),
            ignored_column,
            sketches,
            hashes: Vec::new(),
            total: self.clone(),
        })
    }

    /// The null counts, one per column of the written schema.
    pub(crate) fn null_counts(&self) -> Vec<u64> {
        self.0
            .lock()
            .map(|totals| totals.null_counts.clone())
            .unwrap_or_default()
    }

    /// The totals in the form the executor reports to the scheduler: one
    /// entry per column, with a minimum and maximum on each column that has
    /// them and an HLL sketch on each sketched column.
    pub(crate) fn task_column_stats(&self) -> Vec<TaskColumnStats> {
        let Ok(mut totals) = self.0.lock() else {
            return vec![];
        };
        let mut stats: Vec<TaskColumnStats> = totals
            .null_counts
            .iter()
            .enumerate()
            .map(|(column, &null_count)| TaskColumnStats {
                column: column as u32,
                null_count,
                sketches: vec![],
                min_value: None,
                max_value: None,
            })
            .collect();
        for (entry, min_max) in stats.iter_mut().zip(totals.min_max.iter_mut()) {
            let Some((min, max)) = min_max else {
                continue;
            };
            let (Ok(min), Ok(max)) = (min.evaluate(), max.evaluate()) else {
                continue;
            };
            let encoded = (
                datafusion_proto_common::ScalarValue::try_from(&min),
                datafusion_proto_common::ScalarValue::try_from(&max),
            );
            if let (Ok(min), Ok(max)) = encoded {
                entry.min_value = Some(min);
                entry.max_value = Some(max);
            }
        }
        for (column, sketch) in &totals.sketches {
            if let Some(entry) = stats.get_mut(*column) {
                entry.sketches.push(ColumnSketch {
                    r#type: SketchType::Hll as i32,
                    data: sketch.to_sketch().to_bytes(),
                });
            }
        }
        stats
    }
}

/// See [`ColumnStatsCollector::count`].
struct ColumnStatsStream {
    input: SendableRecordBatchStream,
    null_counts: Vec<u64>,
    /// A column of `input` that isn't counted, see [`ColumnStatsCollector::count`].
    ignored_column: Option<usize>,
    /// One per counted column.
    min_max: Vec<MinMax>,
    sketches: Vec<(usize, HyperLogLog)>,
    /// Scratch space for hashing a column.
    hashes: Vec<u64>,
    total: ColumnStatsCollector,
}

impl Stream for ColumnStatsStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let poll = this.input.poll_next_unpin(cx);
        if let Poll::Ready(Some(Ok(batch))) = &poll {
            let counted: Vec<&ArrayRef> = batch
                .columns()
                .iter()
                .enumerate()
                .filter(|(i, _)| Some(*i) != this.ignored_column)
                .map(|(_, column)| column)
                .collect();
            for (slot, column) in this.null_counts.iter_mut().zip(&counted) {
                *slot += column.logical_null_count() as u64;
            }
            for (slot, column) in this.min_max.iter_mut().zip(&counted) {
                if let Some((min, max)) = slot {
                    let updated = min
                        .update_batch(&[Arc::clone(*column)])
                        .and_then(|_| max.update_batch(&[Arc::clone(*column)]));
                    if let Err(e) = updated {
                        return Poll::Ready(Some(Err(e)));
                    }
                }
            }
            for (column, sketch) in this.sketches.iter_mut() {
                if let Err(e) = sketch.update(batch.column(*column), &mut this.hashes) {
                    return Poll::Ready(Some(Err(e)));
                }
            }
        }
        poll
    }
}

impl RecordBatchStream for ColumnStatsStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

impl Drop for ColumnStatsStream {
    fn drop(&mut self) {
        if let Ok(mut total) = self.total.0.lock() {
            for (slot, n) in total.null_counts.iter_mut().zip(&self.null_counts) {
                *slot += n;
            }
            for (slot, min_max) in total.min_max.iter_mut().zip(self.min_max.iter_mut()) {
                merge_min_max(slot, min_max);
            }
            for ((_, slot), (_, sketch)) in total.sketches.iter_mut().zip(&self.sketches)
            {
                slot.update(sketch);
            }
        }
    }
}

impl Debug for WriterState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriterState")
            .field("coordinator", &self.coordinator)
            .field("handoffs", &self.handoffs.len())
            .finish()
    }
}

/// ShuffleWriterExec represents a section of a query plan that has consistent partitioning and
/// can be executed as one unit with each partition being executed in parallel. The output of each
/// partition is re-partitioned and streamed to disk in Arrow IPC format. Future stages of the query
/// will use the ShuffleReaderExec to read these results.
///
/// # Threading
///
/// One Ballista task holds one `ShuffleWriterExec`. The first `execute(k)`
/// call from the executor initializes K oneshot handoffs and spawns
/// `run_coordinator`, which invokes `execute_shuffle_write`. The writer only
/// ever passes its child's partitioning through (the child already has the
/// target K partitions), so `execute_shuffle_write`
/// spawns K concurrent tokio tasks — one per output partition — each
/// pulling `child.execute(k)` and streaming directly to
/// `data-{task_id}.arrow` for partition k. Each drain emits one summary;
/// the coordinator routes it to the oneshot whose slot matches the output
/// partition. `execute(k)` returns a stream that awaits its oneshot and
/// emits one metadata batch pointing at that single file.
///
/// K concurrent per-output drainers is the same fan-out shape as
/// DataFusion's `RepartitionExec`, applied at the writer boundary: the
/// writer never coordinates across output partitions in-process, and any
/// upstream operator (e.g. `DynamicRangeRepartitionExec`) that pushes to
/// all K senders must see all K drainers running concurrently — draining
/// one to EOF before the next would fill the undrained channels and
/// deadlock the scatter side.
///
/// Data flows bottom → top (child produces, executor consumes), matching
/// DataFusion's convention. M = K (the child preserves partition count).
/// Example: K=3.
///
/// ```text
///                     K=3 output partitions (pulled by executor)
///
///        writer.execute(0)  writer.execute(1)  writer.execute(2)
///                ▲                 ▲                 ▲
///                │                 │                 │
///           ┌──────────┐      ┌──────────┐      ┌──────────┐
///           │ oneshot  │      │ oneshot  │      │ oneshot  │
///           │ (out=0)  │      │ (out=1)  │      │ (out=2)  │
///           └──────────┘      └──────────┘      └──────────┘
///                ▲                 ▲                 ▲
///                │       each oneshot: 1 summary
///                │       pointing at ONE data file
///                └─────────────────┼─────────────────┘
///                                  │  route each summary
///                                  │  to its output slot
///                         ┌─────────────────┐
///                         │ run_coordinator │
///                         └─────────────────┘
///                                  ▲
///              ┌───────────────────┼───────────────────┐
///              │                   │                   │
///     ┌────────────────┐  ┌────────────────┐  ┌────────────────┐
///     │  drain task    │  │  drain task    │  │  drain task    │
///     │   (out=0)      │  │   (out=1)      │  │   (out=2)      │
///     │ stream → disk  │  │ stream → disk  │  │ stream → disk  │
///     └────────────────┘  └────────────────┘  └────────────────┘
///              ▲                   ▲                   ▲
///              │                   │                   │
///      child.execute(0)    child.execute(1)    child.execute(2)
///
///                     K=3 child partitions
///          (passthrough: child preserves K, no repartitioning)
/// ```
///
/// File layout — K files, one per output partition:
///
/// ```text
///           .../{stage_id}/{partition_k}/data-{task_id}.arrow
/// ```
///
/// Contrast with [`SortShuffleWriterExec`]:
/// its M concurrent per-input writers produce M files, each holding K
/// buckets internally. Here K concurrent per-output drainers produce K
/// files, each holding exactly one output partition. Both writers expose
/// the same K-summary contract to the framework — the on-disk shape is
/// what differs, and downstream `ShuffleReaderExec` uses the summaries to
/// open whichever set of files is right.
///
/// This writer never repartitions: hash-repartition stages use
/// [`SortShuffleWriterExec`] instead, so the only scheme left here is
/// passthrough and the writer carries no output-partitioning of its own.
///
/// The coordinator + oneshot plumbing is a shared idiom with
/// [`SortShuffleWriterExec`]; passthrough alone doesn't structurally need
/// it — only the K concurrent drains, which are the real deadlock guard.
/// This could collapse to per-`execute(k)` eager K-spawn with `JoinHandle`
/// handoff, keeping the coordinator idiom only where it does real work
/// (SortShuffle's M×K summary re-bucketing).
#[derive(Debug)]
pub struct ShuffleWriterExec {
    /// Unique ID for the job (query) that this stage is a part of
    job_id: JobId,
    /// Unique query stage ID within the job
    stage_id: usize,
    /// Physical execution plan for this query stage
    plan: Arc<dyn ExecutionPlan>,
    /// Path to write output streams to
    work_dir: String,
    /// Task id (the task's append-order slot in `RunningStage.task_infos`)
    /// used as `file_id` in shuffle paths so files from different tasks
    /// (including retries) don't collide. Seeded by the executor's
    /// `create_query_stage_exec`; defaults to 0 for plans that arrive from
    /// `try_new` directly (proto decode before executor stamping, or tests).
    task_id: usize,
    /// Global partition ids this task's restricted plan covers, in slice
    /// order. Position `i` in the child plan corresponds to
    /// `global_output_partition_ids[i]` globally.
    ///
    /// Consumed by the passthrough (`None`) branch when the plan is a straight
    /// pass-through of the slice. If the child plan contains a
    /// partitioning-resetting operator (SPM → 1 output, RepartitionExec::Hash
    /// → 0..K) the writer detects that at path-build time and uses `local`
    /// directly instead of `global_output_partition_ids[local]`.
    global_output_partition_ids: Vec<usize>,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    /// Plan properties
    properties: Arc<PlanProperties>,
    /// Shared coordinator handoff state. Clones share the same Arc, so a
    /// clone of the writer produced by `with_new_children` participates in
    /// the same coordinator.
    state: Arc<Mutex<WriterState>>,
    /// Statistics of the rows this task wrote, shared with clones.
    column_stats: ColumnStatsCollector,
}

impl Clone for ShuffleWriterExec {
    fn clone(&self) -> Self {
        Self {
            job_id: self.job_id.clone(),
            stage_id: self.stage_id,
            plan: self.plan.clone(),
            work_dir: self.work_dir.clone(),
            task_id: self.task_id,
            global_output_partition_ids: self.global_output_partition_ids.clone(),
            metrics: self.metrics.clone(),
            properties: self.properties.clone(),
            state: self.state.clone(),
            column_stats: self.column_stats.clone(),
        }
    }
}

impl std::fmt::Display for ShuffleWriterExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let printable_plan = DisplayableExecutionPlan::with_metrics(self.plan.as_ref())
            .set_show_statistics(true)
            .indent(false);
        write!(
            f,
            "ShuffleWriterExec: job={} stage={} work_dir={} plan: \n {}",
            self.job_id, self.stage_id, self.work_dir, printable_plan
        )
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ShuffleWriteMetrics {
    /// Time spend writing batches to shuffle files
    pub(crate) write_time: metrics::Time,
    pub(crate) input_rows: metrics::Count,
    pub(crate) output_rows: metrics::Count,
}

impl ShuffleWriteMetrics {
    /// `input_partition` is the operator-local input partition index this
    /// bucket tracks (0..slice_len). Under multi-partition tasks, a single
    /// task builds K such buckets — one per operator-local input partition
    /// it drains — so the stage still sees K per-partition buckets total,
    /// exactly as it did before K-drain (K tasks × 1 bucket = 1 task × K
    /// buckets). The scheduler maps `input_partition` to a stage-global
    /// input partition id via `TaskDescription.global_input_partition_ids`.
    pub(crate) fn new(input_partition: usize, metrics: &ExecutionPlanMetricsSet) -> Self {
        let write_time =
            MetricBuilder::new(metrics).subset_time("write_time", input_partition);

        let input_rows =
            MetricBuilder::new(metrics).counter("input_rows", input_partition);

        let output_rows = MetricBuilder::new(metrics).output_rows(input_partition);

        Self {
            write_time,
            input_rows,
            output_rows,
        }
    }
}

impl ShuffleWriterExec {
    /// Create a new shuffle writer. `task_id` defaults to 0; the executor
    /// stamps the real value via [`Self::with_task_id`] at
    /// `create_query_stage_exec` time.
    pub fn try_new(
        job_id: JobId,
        stage_id: usize,
        plan: Arc<dyn ExecutionPlan>,
        work_dir: String,
    ) -> Result<Self> {
        // This writer never repartitions, so its output partitioning is
        // exactly its input plan's.
        let partitioning = plan.properties().output_partitioning().clone();
        let output_partition_count = partitioning.partition_count();
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(plan.schema()),
            partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        // TODO: kill the default-identity slice. It's a compat crutch for
        // plans decoded straight from proto (before executor stamping) and
        // unit tests that don't set a slice. Once every construction path
        // calls `with_global_output_partition_ids`, drop the default and fold it into
        // `try_new`'s signature.
        let default_partition_slice: Vec<usize> = (0..output_partition_count).collect();
        Ok(Self {
            job_id,
            stage_id,
            plan,
            work_dir,
            task_id: 0,
            global_output_partition_ids: default_partition_slice,
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
            state: Arc::new(Mutex::new(WriterState::new(output_partition_count))),
            column_stats: ColumnStatsCollector::default(),
        })
    }

    /// Bind this writer to a specific task_id. Called by the executor
    /// after decoding the plan so shuffle files from different tasks in
    /// the same stage don't collide on file_id.
    pub fn with_task_id(mut self, task_id: usize) -> Self {
        self.task_id = task_id;
        self
    }

    /// Task id (append-order slot within the stage) this writer instance
    /// is bound to.
    pub fn task_id(&self) -> usize {
        self.task_id
    }

    /// Work directory shuffle files are written under. Empty until the
    /// executor stamps it at `create_query_stage_exec` time.
    pub fn work_dir(&self) -> &str {
        &self.work_dir
    }

    /// Bind this writer to the task's assigned global partition slice.
    pub fn with_global_output_partition_ids(
        mut self,
        global_output_partition_ids: Vec<usize>,
    ) -> Self {
        self.global_output_partition_ids = global_output_partition_ids;
        self
    }

    /// Global partition slice this writer instance is bound to.
    pub fn global_output_partition_ids(&self) -> &[usize] {
        &self.global_output_partition_ids
    }

    /// Per-column null counts over all rows this task wrote, one per column
    /// of the output schema. Empty until the task has written.
    pub fn column_null_counts(&self) -> Vec<u64> {
        self.column_stats.null_counts()
    }

    /// Per-column statistics over all rows this task wrote, as reported to
    /// the scheduler: a null count for every column and an HLL sketch for
    /// each hash-partitioning key column. Empty until the task has written.
    pub fn column_stats(&self) -> Vec<TaskColumnStats> {
        self.column_stats.task_column_stats()
    }

    /// Drain every window-state collector in this stage, translating each
    /// capture's task-local partition index to its global one.
    ///
    /// Errors rather than dropping a capture it cannot place. The downstream stage's prefix merge
    /// is arithmetically wrong without
    /// every partition's contribution, and wrong in a way no later check
    /// catches. Failing the task surfaces it while it is still a failure
    /// rather than a wrong answer.
    pub fn collect_window_state(&self) -> Result<Vec<(usize, ObservedWindowState)>> {
        collect_window_state_against_slice(
            &self.plan,
            &self.global_output_partition_ids,
            "ShuffleWriterExec",
        )
    }

    /// Get the Job ID for this query stage
    pub fn job_id(&self) -> &JobId {
        &self.job_id
    }

    /// Get the Stage ID for this query stage
    pub fn stage_id(&self) -> usize {
        self.stage_id
    }

    /// Get the input partition count
    pub fn input_partition_count(&self) -> usize {
        self.plan
            .properties()
            .output_partitioning()
            .partition_count()
    }

    /// Executes the shuffle write operation for this task.
    ///
    /// Returns `(handoff_idx, summary)` pairs. `handoff_idx` indexes into the
    /// coordinator's per-output-partition oneshot slots (0..K in this
    /// operator's output_partitioning). `summary.partition_id` is the
    /// **global** output partition id downstream will address, computed via
    /// `walk_child_partition_mapping` over the child plan — either
    /// `global_output_partition_ids[local]`, `local` (K-space), or `0`
    /// (collapsed / SPM).
    pub fn execute_shuffle_write(
        self,
        context: Arc<TaskContext>,
    ) -> impl Future<Output = Result<Vec<(usize, ShuffleWritePartition)>>> {
        let task_id = self.task_id;
        let plan = self.plan.clone();
        let partition_map =
            walk_child_partition_mapping(&plan, &self.global_output_partition_ids);
        let metrics = self.metrics.clone();
        let column_stats = self.column_stats.clone();

        async move {
            let now = Instant::now();
            let config = context.session_config().ballista_config();
            let compression_type = config.shuffle_compression_codec()?;
            let channel_capacity = config.shuffle_writer_channel_capacity();
            column_stats.reset(
                plan.schema().fields().len(),
                &sketched_columns(plan.properties().output_partitioning(), true),
                &sketched_columns(
                    plan.properties().output_partitioning(),
                    config.shuffle_collect_distinct_counts(),
                ),
                config.shuffle_collect_distinct_counts_precision(),
            );

            // Passthrough shuffle: drain each of the child's output
            // partitions into its own file. All K must drain
            // CONCURRENTLY, not sequentially — coordinating operators
            // below (DynamicRangeRepartitionExec) push to all K
            // senders from shared scatter tasks; draining one to EOF
            // before the next starts fills up the undrained channel
            // and deadlocks the scatter side.
            let num_partitions =
                plan.properties().output_partitioning().partition_count();
            let mut handles = JoinSet::new();
            for local_input_partition in 0..num_partitions {
                // Each drain owns its own metric bucket, keyed by the
                // operator-local input partition it drains. Passthrough
                // is 1:1 so local input == local output here.
                let write_metrics =
                    ShuffleWriteMetrics::new(local_input_partition, &metrics);
                let global_partition =
                    partition_map.resolve(local_input_partition) as usize;
                let path = create_shuffle_path(
                    &self.work_dir,
                    &self.job_id,
                    self.stage_id,
                    global_partition,
                    Some(task_id as u64),
                    false,
                )?;

                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }

                debug!("Writing results to {path:?}");

                let mut stream = column_stats
                    .count(plan.execute(local_input_partition, context.clone())?, None);
                handles.spawn(async move {
                    let stats = utils::write_stream_to_disk(
                        &mut stream,
                        path.as_path(),
                        &write_metrics.write_time,
                        channel_capacity,
                        compression_type,
                    )
                    .await
                    .map_err(BallistaError::into_datafusion)?;
                    let rows = stats.num_rows.unwrap_or(0) as usize;
                    write_metrics.input_rows.add(rows);
                    write_metrics.output_rows.add(rows);
                    Ok::<_, DataFusionError>((
                        local_input_partition,
                        global_partition,
                        stats,
                    ))
                });
            }

            let mut results = Vec::with_capacity(num_partitions);
            while let Some(joined) = handles.join_next().await {
                let (local_input_partition, global_partition, stats) =
                    joined.map_err(|e| {
                        DataFusionError::Execution(format!(
                            "shuffle-write drain task panicked: {e}"
                        ))
                    })??;
                results.push((
                    local_input_partition,
                    ShuffleWritePartition {
                        partition_id: global_partition as u64,
                        num_batches: stats.num_batches.unwrap_or(0),
                        num_rows: stats.num_rows.unwrap_or(0),
                        num_bytes: stats.num_bytes.unwrap_or(0),
                        file_id: Some(task_id as u64),
                        is_sort_shuffle: false,
                    },
                ));
            }
            debug!(
                "task_id {} drained {} partitions in {}s",
                task_id,
                num_partitions,
                now.elapsed().as_secs()
            );
            Ok(results)
        }
    }
}

impl DisplayAs for ShuffleWriterExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        // This writer never repartitions, so its output partitioning is its
        // input's. `shuffle_output_partitioning()` is the *repartitioning
        // scheme*, always None here, which says nothing a reader can use.
        let partitioning = self.properties().output_partitioning();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "ShuffleWriterExec: partitioning: {partitioning}")
            }
            DisplayFormatType::TreeRender => {
                write!(f, "partitioning={partitioning}")
            }
        }
    }
}

impl ExecutionPlan for ShuffleWriterExec {
    fn name(&self) -> &str {
        "ShuffleWriterExec"
    }

    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.plan]
    }

    /// Owns no expressions — this writer preserves its input partitioning, so
    /// any partitioning expressions belong to the child plan.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() == 1 {
            let input = children.pop().ok_or_else(|| {
                DataFusionError::Plan(
                    "Ballista ShuffleWriterExec expects single child".to_owned(),
                )
            })?;

            Ok(Arc::new(
                ShuffleWriterExec::try_new(
                    self.job_id.clone(),
                    self.stage_id,
                    input,
                    self.work_dir.clone(),
                )?
                .with_task_id(self.task_id)
                .with_global_output_partition_ids(
                    self.global_output_partition_ids.clone(),
                ),
            ))
        } else {
            Err(DataFusionError::Plan(
                "Ballista ShuffleWriterExec expects single child".to_owned(),
            ))
        }
    }

    /// Return the stream for output partition `partition`.
    ///
    /// The first call locks the shared state, initializes K oneshot
    /// channels, and spawns a single coordinator task that drives the
    /// write work for all K output partitions and sends each summary to
    /// its matching partition's oneshot sender. Subsequent calls take
    /// their receiver and return a stream that awaits it. If every stream
    /// returned so far is dropped before its summaries arrive, the
    /// coordinator stops, and the streams of later calls fail.
    ///
    /// Caller (typically `DefaultQueryStageExec::execute_query_stage`)
    /// should spawn all K `execute(N, ctx)` calls concurrently so the
    /// stream drains don't serialize.
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let handoff = self
            .state
            .lock()
            .map_err(|_| {
                DataFusionError::Internal(
                    "ShuffleWriterExec state mutex poisoned".to_owned(),
                )
            })?
            .take_handoff("ShuffleWriterExec", partition, |senders| {
                let writer = self.clone();
                SpawnedTask::spawn(async move {
                    run_coordinator(writer.execute_shuffle_write(context), senders).await;
                })
            })?;

        Ok(handoff_stream(
            "ShuffleWriterExec",
            handoff,
            self.work_dir.clone(),
            self.job_id.clone(),
            self.stage_id,
        ))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }
}

impl ShuffleWriter for ShuffleWriterExec {
    fn job_id(&self) -> &JobId {
        &self.job_id
    }

    fn stage_id(&self) -> usize {
        self.stage_id
    }

    /// Always `None`: this writer preserves its input partitioning.
    fn shuffle_output_partitioning(&self) -> Option<&Partitioning> {
        None
    }

    fn input_partition_count(&self) -> usize {
        self.plan
            .properties()
            .output_partitioning()
            .partition_count()
    }

    fn clone_box(&self) -> Arc<dyn ShuffleWriter> {
        Arc::new(self.clone())
    }
}

/// Internal metadata schema handed from a writer's coordinator up to
/// `drive_shuffle_writer_stage`. Purely a handoff shape — not persisted, not
/// sent to the scheduler. Shared between `ShuffleWriterExec` and
/// `SortShuffleWriterExec` so the executor can drive both via the same
/// `execute(N)` contract.
fn result_schema() -> SchemaRef {
    let stats = PartitionStats::default();
    Arc::new(Schema::new(vec![
        Field::new("partition", DataType::UInt32, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("file_id", DataType::UInt64, true),
        stats.arrow_struct_repr(),
    ]))
}

/// Drives the shared write work for all K output partitions. Awaits
/// `write_work` once — the writer's own `execute_shuffle_write` — then routes
/// each `(handoff_idx, summary)` pair to the matching sender. Slots that never
/// receive a summary (partition produced no rows) are filled with an empty
/// sentinel so their `execute(N)` stream terminates cleanly.
///
/// Generic over the work future so every passthrough-shaped writer shares this
/// routing; only how a file gets written differs between them.
///
/// On failure, sends the error to every sender so no waiting stream hangs.
pub(crate) async fn run_coordinator<F>(
    write_work: F,
    senders: Vec<oneshot::Sender<Result<Vec<ShuffleWritePartition>>>>,
) where
    F: Future<Output = Result<Vec<(usize, ShuffleWritePartition)>>>,
{
    let k = senders.len();
    let mut senders: Vec<Option<oneshot::Sender<Result<Vec<ShuffleWritePartition>>>>> =
        senders.into_iter().map(Some).collect();

    match write_work.await {
        Ok(summaries) => {
            // Bucket per-file summaries by their handoff slot. Passthrough and
            // hash writers put at most one summary per slot; sort-based
            // writers put up to `slice.len()` (one per input file in the
            // slice). Slots with no summaries stay empty and the receiver's
            // execute(N) stream ends up emitting an empty metadata batch.
            let mut grouped: Vec<Vec<ShuffleWritePartition>> =
                (0..k).map(|_| Vec::new()).collect();
            for (handoff_idx, summary) in summaries {
                if handoff_idx < k {
                    grouped[handoff_idx].push(summary);
                }
            }
            for (slot, bucket) in senders.iter_mut().zip(grouped) {
                if let Some(sender) = slot.take() {
                    let _ = sender.send(Ok(bucket));
                }
            }
        }
        Err(e) => {
            // Share the original error with every output handoff so classification
            // preserves FetchFailed/IO details regardless of stream completion order.
            let shared = Arc::new(e);
            for slot in senders.iter_mut() {
                if let Some(sender) = slot.take() {
                    let err = DataFusionError::from(&shared);
                    let _ = sender.send(Err(err));
                }
            }
        }
    }
}

/// Wraps a handoff from [`WriterState::take_handoff`] in the metadata stream
/// returned by `execute(N)`. The stream keeps the coordinator running until
/// the summaries arrive or the stream is dropped.
pub(crate) fn handoff_stream(
    name: &'static str,
    handoff: Handoff,
    work_dir: String,
    job_id: JobId,
    stage_id: usize,
) -> SendableRecordBatchStream {
    let schema = result_schema();
    let schema_captured = schema.clone();

    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::once(async move {
            let summaries = handoff.recv(name).await?;
            summaries_to_batch(summaries, schema_captured, &work_dir, &job_id, stage_id)
        })
        .try_flatten(),
    ))
}

/// Build a metadata `MemoryStream` describing the files a single output
/// partition was written to (produced by the coordinator via oneshot). One
/// row per summary — sort-based writers put multiple summaries in a single
/// slot (one per input file the task drained), passthrough / hash writers put
/// at most one.
fn summaries_to_batch(
    summaries: Vec<ShuffleWritePartition>,
    schema: SchemaRef,
    work_dir: &str,
    job_id: &JobId,
    stage_id: usize,
) -> Result<MemoryStream> {
    let cap = summaries.len().max(1);
    let mut partition_builder = UInt32Builder::with_capacity(cap);
    let mut path_builder = StringBuilder::with_capacity(cap, cap * 64);
    let mut file_id_builder = UInt64Builder::with_capacity(cap);
    let mut num_rows_builder = UInt64Builder::with_capacity(cap);
    let mut num_batches_builder = UInt64Builder::with_capacity(cap);
    let mut num_bytes_builder = UInt64Builder::with_capacity(cap);

    for summary in &summaries {
        let path = create_shuffle_path(
            work_dir,
            job_id,
            stage_id,
            summary.partition_id as usize,
            summary.file_id,
            summary.is_sort_shuffle,
        )?
        .to_string_lossy()
        .to_string();

        partition_builder.append_value(summary.partition_id as u32);
        path_builder.append_value(path);
        match summary.file_id {
            Some(fid) => file_id_builder.append_value(fid),
            None => file_id_builder.append_null(),
        }
        num_rows_builder.append_value(summary.num_rows);
        num_batches_builder.append_value(summary.num_batches);
        num_bytes_builder.append_value(summary.num_bytes);
    }

    let partition_num: ArrayRef = Arc::new(partition_builder.finish());
    let path_arr: ArrayRef = Arc::new(path_builder.finish());
    let file_id_arr: ArrayRef = Arc::new(file_id_builder.finish());
    let field_builders: Vec<Box<dyn ArrayBuilder>> = vec![
        Box::new(num_rows_builder),
        Box::new(num_batches_builder),
        Box::new(num_bytes_builder),
    ];
    let mut stats_builder = StructBuilder::new(
        PartitionStats::default().arrow_struct_fields(),
        field_builders,
    );
    for _ in &summaries {
        stats_builder.append(true);
    }
    let stats = Arc::new(stats_builder.finish());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![partition_num, path_arr, file_id_arr, stats],
    )?;

    debug!("SHUFFLE PARTITION METADATA:\n{batch:?}");

    MemoryStream::try_new(vec![batch], schema, None)
}

/// Collect every [`PartitionedBoundedWindowAggExec`] reachable from `plan`.
///
/// Walks the whole subtree rather than a partition-preserving spine: an
/// operator holding window state is worth draining wherever it sits, and the
/// writer translates indices against its own slice regardless of depth.
pub(crate) fn collect_window_state_operators<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    out: &mut Vec<&'a PartitionedBoundedWindowAggExec>,
) {
    if let Some(op) = plan.downcast_ref::<PartitionedBoundedWindowAggExec>() {
        out.push(op);
    }
    for child in plan.children() {
        collect_window_state_operators(child, out);
    }
}

/// Shared body of every writer's `collect_window_state`: walk `plan` for
/// window-state collectors and translate each capture's task-local partition
/// index against `global_output_partition_ids`.
///
/// `writer` names the caller in the error, since the failure is a plan/slice
/// mismatch and which writer produced it is the first thing worth knowing.
fn collect_window_state_against_slice(
    plan: &Arc<dyn ExecutionPlan>,
    global_output_partition_ids: &[usize],
    writer: &str,
) -> Result<Vec<(usize, ObservedWindowState)>> {
    let mut found: Vec<&PartitionedBoundedWindowAggExec> = Vec::new();
    collect_window_state_operators(plan, &mut found);
    found
        .into_iter()
        .flat_map(|op| op.observed_window_state())
        .map(|observation| {
            let global = global_output_partition_ids
                .get(observation.partition_idx)
                .copied()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "{writer}: window state for local partition {} \
                         has no global id (slice covers {global_output_partition_ids:?})",
                        observation.partition_idx
                    ))
                })?;
            Ok((global, observation))
        })
        .collect()
}

#[cfg(test)]
#[allow(dead_code, unused_imports)] // clippy false positive with local imports
mod tests {
    use super::*;
    use crate::error::BallistaError;
    use crate::execution_plans::ChaosExec;
    use crate::execution_plans::sort_shuffle::SortShuffleConfig;
    use crate::execution_plans::test_util::{drive_partition_results, two_by_two_input};
    use crate::execution_plans::{RangeShuffleWriterExec, SortShuffleWriterExec};
    use datafusion::arrow::array::{
        AsArray, StringArray, StringViewArray, StructArray, UInt32Array, UInt64Array,
    };
    use datafusion::arrow::ipc::reader::StreamReader;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::display::DefaultDisplay;
    use datafusion::physical_plan::expressions::Column;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::test::exec::BlockingExec;
    use datafusion::prelude::SessionContext;
    use std::time::Duration;
    use tempfile::TempDir;

    /// Spawn K parallel `plan.execute(N, ctx)` calls, collect each stream's
    /// batches, and return them concatenated in partition order. Mirrors
    /// what `DefaultQueryStageExec::execute_query_stage` does in production:
    /// the writer's coordinator only runs once every oneshot receiver has
    /// been taken.
    async fn drive_all_partitions(
        plan: Arc<ShuffleWriterExec>,
        task_ctx: Arc<TaskContext>,
    ) -> Result<Vec<RecordBatch>> {
        let mut all = Vec::new();
        for result in drive_partition_results(plan, task_ctx).await {
            all.extend(result.map_err(|e| DataFusionError::Execution(format!("{e:?}")))?);
        }
        Ok(all)
    }

    fn assert_shared_structural_error(err: &BallistaError) {
        let BallistaError::DataFusionError(e) = err else {
            panic!("expected DataFusionError, got {err:?}");
        };
        assert!(
            matches!(e.as_ref(), DataFusionError::Shared(_)),
            "expected shared DataFusionError, got {e:?}"
        );
        let DataFusionError::External(inner) = e.find_root() else {
            panic!("expected External root, got {:?}", e.find_root());
        };
        assert!(
            inner.downcast_ref::<BallistaError>().is_some(),
            "expected External BallistaError, got {inner:?}"
        );
    }

    #[tokio::test]
    async fn test() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();

        // No output partitioning: passthrough writer, one file per one of
        // the input plan's 2 partitions.
        let input_plan = two_by_two_input()?;
        let work_dir = TempDir::new()?;
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobOne"),
            1,
            input_plan,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);
        let batches = drive_all_partitions(query_stage, task_ctx).await?;
        // K=2 output partitions -> one metadata batch per execute(N) call
        // (drive_all_partitions collects one per K).
        assert_eq!(2, batches.len());
        for batch in &batches {
            assert_eq!(4, batch.num_columns());
            let path = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let f = path.value(row);
                assert!(
                    (0..2).any(|p| f.ends_with(&format!("/jobOne/1/{p}/data-0.arrow"))
                        || f.ends_with(&format!("\\jobOne\\1\\{p}\\data-0.arrow"))),
                    "unexpected shuffle file path: {f}"
                );
            }
        }

        let total: u64 = batches
            .iter()
            .flat_map(|b| {
                let stats = b.column(3).as_any().downcast_ref::<StructArray>().unwrap();
                let num_rows = stats
                    .column_by_name("num_rows")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .clone();
                (0..b.num_rows()).map(move |i| num_rows.value(i))
            })
            .sum();
        // Row conservation: 2 input partitions × 2 batches × 2 rows = 8.
        assert_eq!(8, total);

        Ok(())
    }

    #[tokio::test]
    async fn display_renders_child_operator_metrics() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();

        let input_plan = Arc::new(CoalescePartitionsExec::new(two_by_two_input()?));
        let work_dir = TempDir::new()?;
        let query_stage = ShuffleWriterExec::try_new(
            JobId::new("jobDisplay"),
            1,
            input_plan,
            work_dir.path().to_str().unwrap().to_owned(),
        )?;
        let mut stream = query_stage.execute(0, task_ctx)?;
        let _ = utils::collect_stream(&mut stream)
            .await
            .map_err(|e| DataFusionError::Execution(format!("{e:?}")))?;

        let rendered = format!("{query_stage}");
        assert!(
            rendered.contains("metrics="),
            "expected child-operator metrics in rendered plan:\n{rendered}"
        );
        assert!(
            rendered.contains("elapsed_compute"),
            "expected populated elapsed_compute metric in rendered plan:\n{rendered}"
        );
        Ok(())
    }

    /// The rendered partitioning has to track the input plan, not be a constant.
    /// Two plans with different partitioning must render differently.
    #[tokio::test]
    async fn display_as_reports_real_partitioning() -> Result<()> {
        fn render(input: Arc<dyn ExecutionPlan>) -> Result<String> {
            let work_dir = TempDir::new()?;
            let writer = ShuffleWriterExec::try_new(
                JobId::new("jobPartitioning"),
                1,
                input,
                work_dir.path().to_str().unwrap().to_owned(),
            )?;
            Ok(format!("{}", DefaultDisplay(writer)))
        }

        // the passthrough case: the writer inherits its input's partitioning
        let passthrough = render(two_by_two_input()?)?;
        assert!(
            passthrough.contains("UnknownPartitioning(2)"),
            "expected the input plan's 2 partitions:\n{passthrough}"
        );

        // a hash-partitioned input has to come through as such, exprs and all
        let hashed = render(Arc::new(RepartitionExec::try_new(
            two_by_two_input()?,
            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4),
        )?))?;
        assert!(
            hashed.contains("Hash([a@0], 4)"),
            "expected the input plan's hash partitioning:\n{hashed}"
        );

        Ok(())
    }

    /// TopK, SortPreservingMergeExec and LIMIT can emit a few rows that still
    /// hold the data buffers of every row they were taken from. The IPC writer
    /// serializes whole data buffers, so the file has to be written from
    /// compacted columns.
    #[tokio::test]
    async fn writes_only_referenced_view_bytes() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Utf8View,
            false,
        )]));
        let strings = StringViewArray::from_iter_values(
            (0..1000).map(|i| format!("a string too long to inline {i:04}")),
        );
        // 2 rows backed by a data buffer that holds all 1000 strings
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(strings)])?.slice(10, 2);
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], schema, None)?;
        let work_dir = TempDir::new()?;
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobViews"),
            1,
            input,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);

        let summaries = drive_all_partitions(query_stage, task_ctx).await?;
        let path = summaries[0].column(1).as_string::<i32>().value(0);
        let read_back = StreamReader::try_new(std::fs::File::open(path)?, None)?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        assert_eq!(read_back, vec![batch.clone()]);
        let written = read_back[0].column(0).as_string_view();
        let written_bytes: usize = written.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(
            written_bytes,
            batch.column(0).as_string_view().total_buffer_bytes_used()
        );
        Ok(())
    }

    #[tokio::test]
    async fn write_failure_is_shared_to_all_output_partitions() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();

        let input_plan: Arc<dyn ExecutionPlan> = Arc::new(ChaosExec::new(
            two_by_two_input()?,
            1.0,
            "transient",
            Some(42),
        )?);
        let work_dir = TempDir::new()?;
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            "jobOne".into(),
            1,
            input_plan,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);
        let results = drive_partition_results(query_stage, task_ctx).await;
        assert_eq!(2, results.len());
        for result in results {
            let err = result.expect_err("expected injected write failure");
            assert_shared_structural_error(&err);
        }
        Ok(())
    }

    #[tokio::test]
    async fn execute_same_partition_twice_or_out_of_range_errors() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();

        let work_dir = TempDir::new()?;
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobTwice"),
            1,
            two_by_two_input()?,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);
        drive_all_partitions(query_stage.clone(), task_ctx.clone()).await?;

        for partition in [0, 2] {
            let err = match query_stage.execute(partition, task_ctx.clone()) {
                Ok(_) => panic!("execute({partition}) must error"),
                Err(err) => err,
            };
            assert!(
                err.to_string().contains(&format!(
                    "ShuffleWriterExec: execute({partition}) called twice or out of range (have 2 partitions)"
                )),
                "error should name the exec and the invariant, got: {err}"
            );
        }
        Ok(())
    }

    /// An out-of-range first call must error before the coordinator is
    /// spawned. Otherwise it would spawn the coordinator and drop its only
    /// share, and every later valid call would fail.
    #[tokio::test]
    async fn later_calls_succeed_after_an_out_of_range_first_call() -> Result<()> {
        let task_ctx = SessionContext::new().task_ctx();
        let work_dir = TempDir::new()?;
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobOutOfRange"),
            1,
            two_by_two_input()?,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);
        let Err(_) = query_stage.execute(2, task_ctx.clone()) else {
            panic!("execute(2) must error");
        };

        let batches = drive_all_partitions(query_stage, task_ctx).await?;
        assert_eq!(2, batches.len());
        Ok(())
    }

    /// The stream that spawned the coordinator may be dropped before the other
    /// streams are taken. The coordinator sends every summary before it
    /// finishes, so the later streams still receive theirs.
    #[tokio::test]
    async fn later_calls_succeed_after_the_first_stream_completed() -> Result<()> {
        let task_ctx = SessionContext::new().task_ctx();
        let work_dir = TempDir::new()?;
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobSequential"),
            1,
            two_by_two_input()?,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);

        let first = {
            let mut stream = query_stage.execute(0, task_ctx.clone())?;
            utils::collect_stream(&mut stream).await
        }
        .map_err(BallistaError::into_datafusion)?;
        let coordinator = query_stage
            .state
            .lock()
            .expect("the writer state is not poisoned")
            .coordinator
            .clone()
            .expect("the first call spawned the coordinator");
        assert_eq!(
            0,
            coordinator.strong_count(),
            "the finished stream dropped its share"
        );

        let mut stream = query_stage.execute(1, task_ctx)?;
        let second = utils::collect_stream(&mut stream)
            .await
            .map_err(BallistaError::into_datafusion)?;
        assert_eq!(1, first.len());
        assert_eq!(1, second.len());
        Ok(())
    }

    #[tokio::test]
    async fn test_create_dir_failure_propagates() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();

        // Place a regular file at the stage_id path component so
        // create_dir_all fails when the writer tries to create the
        // output partition subdirectory underneath it.
        // Path structure: work_dir / job_id / stage_id / ...
        let tmp = tempfile::TempDir::new().unwrap();
        let job_dir = tmp.path().join("jobOne");
        std::fs::create_dir_all(&job_dir).unwrap();
        let stage_id_as_file = job_dir.join("1");
        std::fs::File::create(&stage_id_as_file).unwrap();
        let work_dir = tmp.path().to_str().unwrap().to_owned();

        let input_plan = Arc::new(CoalescePartitionsExec::new(two_by_two_input()?));
        let query_stage = Arc::new(ShuffleWriterExec::try_new(
            "jobOne".into(),
            1,
            input_plan,
            work_dir,
        )?);
        let result = drive_all_partitions(query_stage, task_ctx).await;
        assert!(
            result.is_err(),
            "expected create_dir_all failure in writer to propagate"
        );
        Ok(())
    }

    // Only plain column references among hash keys are sketched, once each.
    #[test]
    fn sketched_columns_are_the_hash_key_columns() {
        use datafusion::physical_expr::expressions::{BinaryExpr, lit};
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let a_plus_one: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            datafusion::logical_expr::Operator::Plus,
            lit(1),
        ));
        let hash = Partitioning::Hash(vec![b.clone(), a_plus_one, b], 4);
        assert_eq!(sketched_columns(&hash, true), vec![1]);
        assert!(sketched_columns(&hash, false).is_empty());
        assert!(sketched_columns(&Partitioning::RoundRobinBatch(4), true).is_empty());
    }

    // Null counts are summed over every partition the task drains, per column
    // of the written schema.
    #[tokio::test]
    async fn column_null_counts_fold_across_partitions() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt32Array::from(vec![None, Some(3), None])),
                Arc::new(StringArray::from(vec![Some("x"), Some("y"), None])),
            ],
        )?;
        let partitions = vec![vec![batch.clone(), batch.clone()], vec![batch]];
        let input = MemorySourceConfig::try_new_exec(&partitions, schema, None)?;

        let work_dir = TempDir::new()?;
        let writer = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobOne"),
            1,
            input,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);
        assert!(writer.column_null_counts().is_empty());

        drive_all_partitions(writer.clone(), SessionContext::new().task_ctx()).await?;

        assert_eq!(writer.column_null_counts(), vec![6, 3]);
        Ok(())
    }

    /// Drive a passthrough writer over a hash repartition of column "a"
    /// (100 distinct values over 1000 rows, 4 partitions) and return the
    /// column stats it reports.
    async fn child_hash_key_column_stats(
        task_ctx: Arc<TaskContext>,
    ) -> Result<Vec<TaskColumnStats>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt32, false),
            Field::new("b", DataType::UInt32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt32Array::from_iter_values((0..1000).map(|i| i % 100))),
                Arc::new(UInt32Array::from_iter_values(0..1000)),
            ],
        )?;
        let source = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
        let input = Arc::new(RepartitionExec::try_new(
            source,
            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4),
        )?);

        let work_dir = TempDir::new()?;
        let writer = Arc::new(ShuffleWriterExec::try_new(
            JobId::new("jobOne"),
            1,
            input,
            work_dir.path().to_str().unwrap().to_owned(),
        )?);
        drive_all_partitions(writer.clone(), task_ctx).await?;
        Ok(writer.column_stats())
    }

    // A passthrough writer over a hash repartition sketches the hash key, and
    // the sketch counts distinct values across every partition it drained.
    #[tokio::test]
    async fn column_stats_sketch_the_child_hash_key() -> Result<()> {
        let stats = child_hash_key_column_stats(SessionContext::new().task_ctx()).await?;
        assert_eq!(stats.len(), 2);
        let [sketch] = stats[0].sketches.as_slice() else {
            panic!("expected one sketch on the hash key, got {:?}", stats[0]);
        };
        let hll = crate::hll::HyperLogLog::from_bytes(&sketch.data).unwrap();
        assert_eq!(hll.precision(), crate::hll::DEFAULT_PRECISION);
        let distinct = hll.count();
        assert!((95..=105).contains(&distinct), "estimated {distinct}");
        assert!(stats[1].sketches.is_empty());
        Ok(())
    }

    fn range_of(stats: &TaskColumnStats) -> (ScalarValue, ScalarValue) {
        (
            ScalarValue::try_from(stats.min_value.as_ref().unwrap()).unwrap(),
            ScalarValue::try_from(stats.max_value.as_ref().unwrap()).unwrap(),
        )
    }

    // Only the hash key gets a range.
    #[tokio::test]
    async fn column_stats_report_the_min_and_max_of_the_hash_key() -> Result<()> {
        let stats = child_hash_key_column_stats(SessionContext::new().task_ctx()).await?;
        assert_eq!(
            range_of(&stats[0]),
            (ScalarValue::UInt32(Some(0)), ScalarValue::UInt32(Some(99)))
        );
        assert!(stats[1].min_value.is_none() && stats[1].max_value.is_none());
        Ok(())
    }

    #[test]
    fn min_max_skips_strings_binary_and_floats() {
        for data_type in [DataType::Int32, DataType::UInt64, DataType::Date32] {
            assert!(has_min_max(&data_type), "{data_type}");
        }
        for data_type in [DataType::Utf8, DataType::Binary, DataType::Float64] {
            assert!(!has_min_max(&data_type), "{data_type}");
        }
    }

    // The sketch is made at the precision the session asks for.
    #[tokio::test]
    async fn column_stats_sketch_at_the_configured_precision() -> Result<()> {
        use crate::extension::SessionConfigExt;
        use datafusion::prelude::SessionConfig;

        let config = SessionConfig::new_with_ballista().set_usize(
            crate::config::BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS_PRECISION,
            10,
        );
        let task_ctx = SessionContext::new_with_config(config).task_ctx();
        let stats = child_hash_key_column_stats(task_ctx).await?;
        let [sketch] = stats[0].sketches.as_slice() else {
            panic!("expected one sketch on the hash key, got {:?}", stats[0]);
        };
        let hll = crate::hll::HyperLogLog::from_bytes(&sketch.data).unwrap();
        assert_eq!(hll.precision(), 10);
        let distinct = hll.count();
        // Standard error is 3.3% here.
        assert!((80..=120).contains(&distinct), "estimated {distinct}");
        Ok(())
    }

    #[test]
    fn range_sort_shuffle_output_ids_do_not_follow_the_input_slice() -> Result<()> {
        use crate::execution_plans::sort_shuffle::SortShuffleConfig;
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::{
            LexOrdering, PhysicalSortExpr, RangePartitioning, SplitPoint,
        };

        let split = |v| SplitPoint::new(vec![ScalarValue::UInt32(Some(v))]);
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        ))])
        .unwrap();
        let range = RangePartitioning::try_new(ordering, vec![split(10), split(20)])?;
        let writer: Arc<dyn ExecutionPlan> = Arc::new(SortShuffleWriterExec::try_new(
            "job".into(),
            1,
            two_by_two_input()?,
            String::new(),
            Partitioning::Range(range),
            SortShuffleConfig::default(),
        )?);

        assert_eq!(
            compute_global_output_partition_ids(&writer, &[5, 6]),
            vec![0, 1, 2]
        );
        Ok(())
    }

    /// A cancelled task dropped its `execute(N)` streams, but the coordinator
    /// kept draining the input until the input ended.
    #[tokio::test]
    async fn dropping_every_output_stream_stops_the_write() -> Result<()> {
        let (input, input_refs) = blocking_input();
        let work_dir = TempDir::new()?;
        let writer = ShuffleWriterExec::try_new(
            JobId::new("jobOne"),
            1,
            input,
            work_dir.path().to_str().unwrap().to_owned(),
        )?;
        assert_dropping_output_streams_stops_input(&writer, &input_refs).await
    }

    /// The sort writer runs its own coordinator, which also kept draining the
    /// input after its `execute(N)` streams were dropped.
    #[tokio::test]
    async fn dropping_every_sort_shuffle_output_stream_stops_the_write() -> Result<()> {
        let (input, input_refs) = blocking_input();
        let work_dir = TempDir::new()?;
        let writer = SortShuffleWriterExec::try_new(
            JobId::new("jobOne"),
            1,
            input,
            work_dir.path().to_str().unwrap().to_owned(),
            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 2),
            SortShuffleConfig::default(),
        )?;
        assert_dropping_output_streams_stops_input(&writer, &input_refs).await
    }

    /// The range writer's coordinator also kept draining the input after its
    /// `execute(N)` streams were dropped.
    #[tokio::test]
    async fn dropping_every_range_shuffle_output_stream_stops_the_write() -> Result<()> {
        let (input, input_refs) = blocking_input();
        // The range writer requires an ordered input. `SortExec` keeps each
        // input stream open while it waits for the input to end.
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        ))])
        .expect("one sort expression is a valid ordering");
        let input =
            Arc::new(SortExec::new(ordering, input).with_preserve_partitioning(true));
        let work_dir = TempDir::new()?;
        let writer = RangeShuffleWriterExec::try_new(
            JobId::new("jobOne"),
            1,
            input,
            work_dir.path().to_str().unwrap().to_owned(),
        )?;
        assert_dropping_output_streams_stops_input(&writer, &input_refs).await
    }

    /// A two-partition `BlockingExec`, whose streams never end, and a count of
    /// the input plan and every stream opened from it.
    fn blocking_input() -> (Arc<dyn ExecutionPlan>, Weak<()>) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::UInt32, true)]));
        let input = Arc::new(BlockingExec::new(schema, 2));
        let input_refs = input.refs();
        (input, input_refs)
    }

    /// Opens every output stream of `writer`, waits until the writer has opened
    /// both input streams, drops the output streams, and waits until the input
    /// streams are dropped too. The caller keeps `writer` alive. The executor
    /// also keeps the plan after a cancel, to collect its metrics.
    async fn assert_dropping_output_streams_stops_input(
        writer: &dyn ExecutionPlan,
        input_refs: &Weak<()>,
    ) -> Result<()> {
        let k = writer.properties().output_partitioning().partition_count();
        let task_ctx = SessionContext::new().task_ctx();
        {
            let _streams = (0..k)
                .map(|n| writer.execute(n, task_ctx.clone()))
                .collect::<Result<Vec<_>>>()?;
            // The input plan and one stream per input partition.
            assert_strong_count_reaches(input_refs, 3).await;
        }
        assert_strong_count_reaches(input_refs, 1).await;
        Ok(())
    }

    /// Waits until `refs` has `expected` strong references, and fails after
    /// 10 seconds.
    async fn assert_strong_count_reaches<T>(refs: &Weak<T>, expected: usize) {
        let reached = tokio::time::timeout(Duration::from_secs(10), async {
            while refs.strong_count() != expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "expected {expected} strong references, got {}",
            refs.strong_count()
        );
    }
}
