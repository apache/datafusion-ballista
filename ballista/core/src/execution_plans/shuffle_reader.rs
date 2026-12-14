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

use crate::client::BallistaClient;
use crate::client_pool::BallistaClientPool;
use crate::error::BallistaError;
use crate::execution_plans::broadcast_cache::{BroadcastKey, BroadcastReadCache};
use crate::execution_plans::range_filter::WidenedBound;
use crate::execution_plans::range_shuffle::{
    SORT_OPTIONS_METADATA, byte_ranges_for, count_record_batches, is_ipc_file,
    open_ipc_file, schema_message, select_record_batches,
};
use crate::execution_plans::sort_shuffle::{
    get_index_path, is_sort_shuffle_output, stream_sort_shuffle_partition,
};
use crate::extension::{BallistaConfigGrpcEndpoint, SessionConfigExt};
use crate::serde::scheduler::{PartitionLocation, PartitionStats, ShuffleFileKind};
use crate::utils::{GrpcClientConfig, with_retry};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::coalesce::{LimitedBatchCoalescer, PushBatchStatus};
use datafusion::physical_plan::metrics::{
    self, BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ColumnStatistics, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PlanProperties, RecordBatchStream, SendableRecordBatchStream, Statistics,
};
use datafusion::prelude::SessionConfig;
use futures::{Stream, StreamExt, TryStreamExt, ready};
use log::{debug, error, trace};
use rand::prelude::SliceRandom;
use rand::rng;
use std::collections::HashMap;
use std::fmt::Debug;
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::pin::Pin;
use std::result;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;

/// Coalesce plan attached to a `ShuffleReaderExec` or `UnresolvedShuffleExec`.
///
/// Produced by the AQE `CoalescePartitionsRule` and round-tripped through
/// proto so it survives stage retries. Absent (`None` on the parent operator)
/// means "no coalesce" — the existing one-to-one read behavior.
///
/// `K = self.groups.len()` is the post-coalesce partition count.
/// `M = self.upstream_partition_count` is the original upstream partition count.
/// EXPLAIN renders this as `coalesce: K of M` (see `DisplayAs::fmt_as`).
///
/// Note: `Default` is intentionally NOT derived. Callers must construct explicitly
/// to keep "absent coalesce" (`Option::None`) semantically distinct from "empty plan".
#[derive(Debug, Clone, PartialEq)]
pub struct CoalescePlan {
    /// Original upstream partition count (M) before coalescing.
    pub upstream_partition_count: u32,
    /// Output partition groups. Length is K (the post-coalesce partition count).
    pub groups: Vec<PartitionGroup>,
}

/// One output partition's upstream-index list.
///
/// Each value is an index into the M-shape `Vec<Vec<PartitionLocation>>` produced by
/// the upstream `ShuffleWriterExec` (or `SortShuffleWriterExec`). The default
/// `split_size_list_by_target_size` algorithm produces only contiguous ranges,
/// but proto permits arbitrary index sets for future strategies.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionGroup {
    /// Indices into the upstream `Vec<Vec<PartitionLocation>>` that this output
    /// partition concatenates.
    pub upstream_indices: Vec<u32>,
}

/// Matched mapper ranges for one side of a skewed join. Both sides have the
/// same number of shards; entries at the same index execute together.
#[derive(Debug, Clone, PartialEq)]
pub struct SkewJoinPlan {
    /// Number of hash buckets before splitting.
    pub upstream_partition_count: u32,
    /// Location ranges in downstream partition order.
    pub shards: Vec<SkewJoinShard>,
}

/// One output partition's slice of an upstream hash bucket's location list.
/// An unsplit bucket covers the entire list; replication repeats its range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkewJoinShard {
    /// Original hash bucket containing this shard.
    pub upstream_idx: u32,
    /// Inclusive location index.
    pub start_map_idx: u32,
    /// Exclusive location index.
    pub end_map_idx: u32,
}

/// ShuffleReaderExec reads partitions that have already been materialized by a ShuffleWriterExec
/// being executed by an executor
#[derive(Debug, Clone)]
pub struct ShuffleReaderExec {
    /// The query stage id to read from
    pub stage_id: usize,
    pub(crate) schema: SchemaRef,
    /// Each partition of a shuffle can read data from multiple locations
    pub partition: Vec<Vec<PartitionLocation>>,
    /// When true, every call to `execute(partition)` reads `partition[0]`
    /// (which holds the flattened concatenation of all upstream partition
    /// locations) regardless of the partition index. Used for the
    /// distributed broadcast hash-join lowering.
    pub broadcast: bool,
    /// Number of shuffle output partitions on the upstream stage. Useful for
    /// metrics and EXPLAIN output. For non-broadcast readers this equals
    /// `partition.len()` (or, when coalesced, `coalesce.upstream_partition_count`).
    pub upstream_partition_count: usize,
    /// Optional coalesce metadata. `None` means the reader behaves identically to
    /// the legacy one-to-one read (no coalescing). When `Some`, `partition.len()` equals
    /// `coalesce.groups.len()` (= K, the post-coalesce partition count); the rule
    /// is responsible for pre-concatenating the M-shape upstream
    /// `Vec<Vec<PartitionLocation>>` into K-shape before invoking `try_new_coalesced`.
    pub coalesce: Option<CoalescePlan>,
    /// Skew-join decision for EXPLAIN and scheduler inspection. Execution uses
    /// the already-sliced `partition` lists, including after task serialization.
    pub skew_join: Option<SkewJoinPlan>,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
    work_dir: Option<String>,
    client_pool: Option<Arc<dyn BallistaClientPool>>,
    /// Executor-wide cache that broadcast reads share, set by the executor.
    broadcast_cache: Option<Arc<BroadcastReadCache>>,
}

impl ShuffleReaderExec {
    /// Create a new ShuffleReaderExec for a standard one-to-one
    /// per-partition read.
    pub fn try_new(
        stage_id: usize,
        partition: Vec<Vec<PartitionLocation>>,
        schema: SchemaRef,
        partitioning: Partitioning,
    ) -> Result<Self> {
        let upstream_partition_count = partition.len();
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
            partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Ok(Self {
            stage_id,
            schema,
            partition,
            broadcast: false,
            upstream_partition_count,
            coalesce: None,
            skew_join: None,
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
            work_dir: None,    // to be updated at the executor side
            client_pool: None, // to be updated at the executor side
            broadcast_cache: None,
        })
    }

    /// Create a broadcast ShuffleReaderExec. `all_locations` is the
    /// flattened concatenation of every upstream partition's locations.
    /// The reader has one logical output partition that fans in all of
    /// them.
    pub fn try_new_broadcast(
        stage_id: usize,
        all_locations: Vec<PartitionLocation>,
        schema: SchemaRef,
        upstream_partition_count: usize,
    ) -> Result<Self> {
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Ok(Self {
            stage_id,
            schema,
            partition: vec![all_locations],
            broadcast: true,
            upstream_partition_count,
            coalesce: None,
            skew_join: None,
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
            work_dir: None,    // to be updated at the executor side
            client_pool: None, // to be updated at the executor side
            broadcast_cache: None,
        })
    }

    /// Create a new coalesced ShuffleReaderExec.
    ///
    /// `partition` MUST be the K-shape, pre-concatenated `Vec<Vec<PartitionLocation>>`
    /// produced by the AQE rule: each output index `idx` in `0..K` holds the
    /// concatenation of the upstream `Vec<PartitionLocation>`s named by
    /// `coalesce.groups[idx].upstream_indices`. `partitioning` MUST
    /// be `Partitioning::Hash(keys, K)` (or another `Partitioning` of width K) so
    /// `partition_count() == K` and `Partitioning::Hash` co-partitioning is preserved
    /// across joins.
    ///
    /// In debug builds this constructor asserts `partition.len() == coalesce.groups.len()`
    /// and `partitioning.partition_count() == coalesce.groups.len()` to catch
    /// rule-side mistakes early; release builds skip the check.
    pub fn try_new_coalesced(
        stage_id: usize,
        partition: Vec<Vec<PartitionLocation>>,
        coalesce: CoalescePlan,
        schema: SchemaRef,
        partitioning: Partitioning,
    ) -> Result<Self> {
        debug_assert_eq!(
            partition.len(),
            coalesce.groups.len(),
            "K-shape partition vector length must equal coalesce.groups.len()",
        );
        debug_assert_eq!(
            partitioning.partition_count(),
            coalesce.groups.len(),
            "partitioning.partition_count() must equal coalesce.groups.len() (= K)",
        );
        let upstream_partition_count = coalesce.upstream_partition_count as usize;
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
            partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Ok(Self {
            stage_id,
            schema,
            partition,
            broadcast: false,
            upstream_partition_count,
            coalesce: Some(coalesce),
            skew_join: None,
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
            work_dir: None,    // to be updated at the executor side
            client_pool: None, // to be updated at the executor side
            broadcast_cache: None,
        })
    }

    /// Create a reader from the mapper ranges selected by the skew-join rule.
    /// The adapter supplies one location list per shard. Splitting hash buckets
    /// invalidates hash partitioning, even though the two join inputs stay aligned.
    pub fn try_new_skew_join(
        stage_id: usize,
        partition: Vec<Vec<PartitionLocation>>,
        skew_join: SkewJoinPlan,
        schema: SchemaRef,
    ) -> Result<Self> {
        let partitioning = Partitioning::UnknownPartitioning(partition.len());
        let mut reader = Self::try_new(stage_id, partition, schema, partitioning)?;
        reader.upstream_partition_count = skew_join.upstream_partition_count as usize;
        reader.skew_join = Some(skew_join);
        Ok(reader)
    }

    /// changes work dir where shuffle files are located
    pub fn with_work_dir(&self, work_dir: String) -> Self {
        Self {
            stage_id: self.stage_id,
            schema: self.schema.clone(),
            partition: self.partition.clone(),
            broadcast: self.broadcast,
            upstream_partition_count: self.upstream_partition_count,
            coalesce: self.coalesce.clone(),
            skew_join: self.skew_join.clone(),
            metrics: self.metrics.clone(),
            properties: self.properties.clone(),
            work_dir: Some(work_dir),
            client_pool: self.client_pool.clone(),
            broadcast_cache: self.broadcast_cache.clone(),
        }
    }
    /// Fetches and decodes `partition`'s locations (`partition[0]` for a
    /// broadcast reader) without going through the broadcast cache.
    fn fetch(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let task_id = context.task_id().unwrap_or_else(|| partition.to_string());

        let config = context.session_config();
        let batch_size = config.batch_size();

        if config.ballista_shuffle_reader_force_remote_read() {
            debug!(
                "All shuffle partitions will be read as remote partitions! To disable this behavior set: `{}=false`",
                crate::config::BALLISTA_SHUFFLE_READER_FORCE_REMOTE_READ
            );
        }

        log::debug!(
            "ShuffleReaderExec::execute({task_id}) max_request_num: {}, max_message_size: {}",
            config.ballista_shuffle_reader_maximum_concurrent_requests(),
            config.ballista_grpc_client_max_message_size()
        );
        let mut partition_locations: Vec<PartitionLocation> =
            self.partition[partition].clone();
        // Shuffle partitions for evenly send fetching partition requests to avoid hot executors within multiple tasks
        partition_locations.shuffle(&mut rng());

        let work_dir = self
            .work_dir
            .as_ref()
            .ok_or(DataFusionError::Configuration(
                "ShuffleReader work dir should have been set by executor".to_owned(),
            ))?;

        let read_metrics = ShuffleReadMetrics::new(partition, &self.metrics);

        let response_receiver = send_fetch_partitions(
            work_dir,
            partition_locations,
            config,
            self.client_pool.clone(),
            read_metrics,
        );

        let input_stream = Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            response_receiver.try_flatten(),
        ));

        Ok(Box::pin(CoalescedShuffleReaderStream::new(
            input_stream,
            batch_size,
            None,
            &self.metrics,
            partition,
        )))
    }

    /// Shares this reader's fetched batches, when it is a broadcast reader,
    /// with the other tasks on the executor through `cache`. See
    /// [`BroadcastReadCache`].
    pub fn with_broadcast_cache(&self, cache: Arc<BroadcastReadCache>) -> Self {
        Self {
            broadcast_cache: Some(cache),
            ..self.clone()
        }
    }

    /// creates new shuffle reader with client pool
    pub fn with_client_pool(&self, client_pool: Arc<dyn BallistaClientPool>) -> Self {
        Self {
            stage_id: self.stage_id,
            schema: self.schema.clone(),
            partition: self.partition.clone(),
            broadcast: self.broadcast,
            upstream_partition_count: self.upstream_partition_count,
            coalesce: self.coalesce.clone(),
            skew_join: self.skew_join.clone(),
            metrics: self.metrics.clone(),
            properties: self.properties.clone(),
            work_dir: self.work_dir.clone(),
            client_pool: Some(client_pool),
            broadcast_cache: self.broadcast_cache.clone(),
        }
    }

    /// Advertise the ordering the upstream stage guaranteed for this read.
    ///
    /// Only a one-to-one read preserves it: a broadcast, coalesced or skew-join
    /// reader concatenates several sources per output partition, and even a
    /// plain reader does so whenever a partition holds more than one location
    /// (a repartitioning upstream). In those cases the request is ignored. A
    /// `None` ordering leaves the reader unchanged.
    pub fn with_output_ordering(mut self, ordering: Option<LexOrdering>) -> Self {
        let Some(ordering) = ordering else {
            return self;
        };
        if self.broadcast
            || self.coalesce.is_some()
            || self.skew_join.is_some()
            || self.partition.iter().any(|locations| locations.len() > 1)
        {
            return self;
        }
        self.properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new_with_orderings(
                self.schema.clone(),
                vec![ordering],
            ),
            self.properties.partitioning.clone(),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        self
    }
}

impl DisplayAs for ShuffleReaderExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                if self.broadcast {
                    write!(
                        f,
                        "ShuffleReaderExec: upstream_stage: {}, broadcast: true, upstream_partition_count: {}",
                        self.stage_id, self.upstream_partition_count,
                    )
                } else {
                    write!(
                        f,
                        "ShuffleReaderExec: upstream_stage: {}, partitioning: {}",
                        self.stage_id, self.properties.partitioning,
                    )?;
                    if let Some(c) = &self.coalesce {
                        write!(
                            f,
                            ", coalesce: {} of {}",
                            c.groups.len(),
                            c.upstream_partition_count,
                        )?;
                    }
                    if let Some(sj) = &self.skew_join {
                        write!(
                            f,
                            ", skew_join: {} of {}",
                            sj.shards.len(),
                            sj.upstream_partition_count,
                        )?;
                    }
                    Ok(())
                }
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "upstream_stage={}", self.stage_id)?;
                writeln!(f, "partitioning={}", self.properties.partitioning)
            }
        }
    }
}

impl ExecutionPlan for ShuffleReaderExec {
    fn name(&self) -> &str {
        "ShuffleReaderExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    /// Owns no expressions — it replays batches written by an upstream stage.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(Arc::new(Self {
                stage_id: self.stage_id,
                schema: self.schema.clone(),
                partition: self.partition.clone(),
                broadcast: self.broadcast,
                upstream_partition_count: self.upstream_partition_count,
                coalesce: self.coalesce.clone(),
                skew_join: self.skew_join.clone(),
                metrics: ExecutionPlanMetricsSet::new(),
                properties: self.properties.clone(),
                work_dir: self.work_dir.clone(),
                client_pool: self.client_pool.clone(),
                broadcast_cache: self.broadcast_cache.clone(),
            }))
        } else {
            Err(DataFusionError::Plan(
                "Ballista ShuffleReaderExec does not support children plans".to_owned(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let task_id = context.task_id().unwrap_or_else(|| partition.to_string());
        debug!("ShuffleReaderExec::execute({task_id})");
        // Broadcast readers have a single logical output partition; always
        // serve from partition[0] regardless of which physical partition the
        // caller asked for.
        let partition = if self.broadcast { 0 } else { partition };

        if self.broadcast
            && let Some(cache) = &self.broadcast_cache
            && context
                .session_config()
                .ballista_config()
                .shuffle_cache_broadcast_reads()
            && let Some(first) = self.partition[0].first()
        {
            let key = BroadcastKey::new(
                first.partition_id.job_id.as_str(),
                self.stage_id,
                &self.partition[0],
            );
            let reader = self.clone();
            let fetched = Arc::new(AtomicBool::new(false));
            let fetcher = Arc::clone(&fetched);
            let stream = cache.stream(key, self.schema.clone(), move || {
                fetcher.store(true, Ordering::Relaxed);
                reader.fetch(0, context)
            });
            // The task that fetched records its output rows in `fetch`. A
            // task served from the cache records them here, so every task's
            // reader reports the rows it produced.
            let baseline = BaselineMetrics::new(&self.metrics, partition);
            let stream = stream.inspect_ok(move |batch| {
                if !fetched.load(Ordering::Relaxed) {
                    baseline.record_output(batch.num_rows());
                }
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream,
            )))
        } else {
            self.fetch(partition, context)
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        if self.broadcast {
            if let Some(idx) = partition
                && idx != 0
            {
                return datafusion::common::internal_err!(
                    "Broadcast ShuffleReaderExec: invalid partition index {idx}, only partition 0 exists"
                );
            }
            let all_locations: &[PartitionLocation] =
                self.partition.first().map(|v| v.as_slice()).unwrap_or(&[]);
            let stats = stats_for_partitions(
                self.schema.fields().len(),
                all_locations.iter().map(|loc| loc.partition_stats),
            );
            trace!(
                "broadcast shuffle reader at stage {} returned aggregated statistics: {:?}",
                self.stage_id, stats
            );
            return Ok(Arc::new(stats));
        }
        if let Some(idx) = partition {
            let partition_count = self.properties().partitioning.partition_count();
            if idx >= partition_count {
                return datafusion::common::internal_err!(
                    "Invalid partition index: {}, the partition count is {}",
                    idx,
                    partition_count
                );
            }
            // K-shape (coalesced): self.partition[idx] is the inner Vec holding
            // the concatenated upstream PartitionLocations for output partition
            // `idx`. Sum across that inner Vec.
            // M-shape (legacy): outer = replicas, inner = partition index.
            // Use the existing axis-flipped helper.
            let stat_for_partition = if self.coalesce.is_some() {
                Ok(stats_for_partitions(
                    self.schema.fields().len(),
                    self.partition[idx].iter().map(|loc| loc.partition_stats),
                ))
            } else {
                stats_for_partition(idx, self.schema.fields().len(), &self.partition)
            };

            trace!(
                "shuffle reader at stage: {} and partition {} returned statistics: {:?}",
                self.stage_id, idx, stat_for_partition
            );
            stat_for_partition.map(Arc::new)
        } else {
            let stats_for_partitions = stats_for_partitions(
                self.schema.fields().len(),
                self.partition
                    .iter()
                    .flatten()
                    .map(|loc| loc.partition_stats),
            );
            trace!(
                "shuffle reader at stage: {} returned statistics for all partitions: {:?}",
                self.stage_id, stats_for_partitions
            );
            Ok(Arc::new(stats_for_partitions))
        }
    }
}
/// Calculates stats for partition
pub fn stats_for_partition(
    partition: usize,
    num_fields: usize,
    partition_locations: &[Vec<PartitionLocation>],
) -> Result<Statistics> {
    let (num_rows, total_byte_size) = partition_locations
        .iter()
        .map(|location| {
            // extract requested partitions
            location
                .get(partition)
                .map(|p| p.partition_stats)
                .map(|p| (p.num_rows, p.num_bytes))
                .unwrap_or_default()
        })
        .fold(
            (Some(0), Some(0)),
            |(num_rows, total_byte_size), (rows, bytes)| {
                (
                    num_rows.zip(rows).map(|(a, b)| a + b as usize),
                    total_byte_size.zip(bytes).map(|(a, b)| a + b as usize),
                )
            },
        );

    Ok(Statistics {
        num_rows: num_rows.map(Precision::Exact).unwrap_or(Precision::Absent),
        total_byte_size: total_byte_size
            .map(Precision::Exact)
            .unwrap_or(Precision::Absent),
        column_statistics: vec![ColumnStatistics::new_unknown(); num_fields],
    })
}

/// Calculates stats for partitions
pub fn stats_for_partitions(
    num_fields: usize,
    partition_stats: impl Iterator<Item = PartitionStats>,
) -> Statistics {
    let (num_rows, total_byte_size) =
        partition_stats.fold((Some(0), Some(0)), |(num_rows, total_byte_size), part| {
            // if any statistic is unkown it makes the entire statistic unkown
            let num_rows = num_rows.zip(part.num_rows).map(|(a, b)| a + b as usize);
            let total_byte_size = total_byte_size
                .zip(part.num_bytes)
                .map(|(a, b)| a + b as usize);
            (num_rows, total_byte_size)
        });
    Statistics {
        num_rows: num_rows.map(Precision::Exact).unwrap_or(Precision::Absent),
        total_byte_size: total_byte_size
            .map(Precision::Exact)
            .unwrap_or(Precision::Absent),
        column_statistics: vec![ColumnStatistics::new_unknown(); num_fields],
    }
}

/// Streams batches off a node-local shuffle file.
///
/// Generic over the decoder because the two shuffle formats need different
/// ones — `StreamReader` for the IPC stream the passthrough shuffle writes,
/// `FileReader` for the IPC file the range shuffle writes — and they share no
/// arrow trait beyond `Iterator`. The schema is captured at construction
/// rather than delegated for the same reason.
pub(crate) struct LocalShuffleStream<R> {
    reader: R,
    schema: SchemaRef,
}

impl<R> LocalShuffleStream<R>
where
    R: Iterator<Item = std::result::Result<RecordBatch, ArrowError>>,
{
    pub(crate) fn new(reader: R, schema: SchemaRef) -> Self {
        LocalShuffleStream { reader, schema }
    }
}

impl<R> Stream for LocalShuffleStream<R>
where
    R: Iterator<Item = std::result::Result<RecordBatch, ArrowError>> + Unpin,
{
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if let Some(batch) = self.reader.next() {
            return Poll::Ready(Some(batch.map_err(|e| e.into())));
        }
        Poll::Ready(None)
    }
}

impl<R> RecordBatchStream for LocalShuffleStream<R>
where
    R: Iterator<Item = std::result::Result<RecordBatch, ArrowError>> + Unpin,
{
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Adapter for a tokio ReceiverStream that implements the SendableRecordBatchStream interface
struct AbortableReceiverStream {
    inner: ReceiverStream<result::Result<SendableRecordBatchStream, BallistaError>>,

    #[allow(dead_code)]
    drop_helper: Vec<SpawnedTask<()>>,
}

impl AbortableReceiverStream {
    /// Construct a new SendableRecordBatchReceiverStream which will send batches of the specified schema from inner
    pub fn create(
        rx: tokio::sync::mpsc::Receiver<
            result::Result<SendableRecordBatchStream, BallistaError>,
        >,
        spawned_tasks: Vec<SpawnedTask<()>>,
    ) -> AbortableReceiverStream {
        let inner = ReceiverStream::new(rx);
        Self {
            inner,
            drop_helper: spawned_tasks,
        }
    }
}

impl Stream for AbortableReceiverStream {
    type Item = result::Result<SendableRecordBatchStream, DataFusionError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner
            .poll_next_unpin(cx)
            .map_err(BallistaError::into_datafusion)
    }
}

/// In-flight bytes charged to the governor for a block. Uses the partition's
/// recorded byte size, falling back to `default` when stats carry none. Never 0,
/// so every block occupies at least one permit.
fn block_size(location: &PartitionLocation, default: u64) -> u64 {
    location
        .partition_stats
        .num_bytes()
        .unwrap_or(default)
        .max(1)
}

/// Size of the byte semaphore. tokio permits are `usize`; clamp so it is at least
/// 1 and never exceeds `u32::MAX` (the `acquire_many` argument type).
fn byte_permits_cap(max_bytes: u64) -> usize {
    max_bytes.clamp(1, u32::MAX as u64) as usize
}

/// Byte permits to acquire for a block: `min(size, max_bytes)`, clamped to
/// `[1, u32::MAX]`. Capping at `max_bytes` means an oversized block requests the
/// entire budget and can only proceed once all other fetches drain — the
/// application-layer analog of Spark's `bytesInFlight == 0` progress clause.
fn byte_permits_for(size: u64, max_bytes: u64) -> u32 {
    let cap = max_bytes.clamp(1, u32::MAX as u64);
    size.clamp(1, cap) as u32
}

/// Wraps a fetched partition stream and holds the governor permits for its
/// lifetime. Dropping the stream — on normal end, consumer cancellation, or a
/// mid-body error — releases all three permits, freeing budget for the next
/// fetch. This is the release-on-body-completion behavior the governor needs.
struct GovernedStream {
    inner: SendableRecordBatchStream,
    _byte_permit: OwnedSemaphorePermit,
    _req_permit: OwnedSemaphorePermit,
    _addr_permit: OwnedSemaphorePermit,
}

impl GovernedStream {
    fn new(
        inner: SendableRecordBatchStream,
        byte_permit: OwnedSemaphorePermit,
        req_permit: OwnedSemaphorePermit,
        addr_permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            inner,
            _byte_permit: byte_permit,
            _req_permit: req_permit,
            _addr_permit: addr_permit,
        }
    }
}

impl Stream for GovernedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.inner.poll_next_unpin(cx)
    }
}

impl RecordBatchStream for GovernedStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

/// Splits the provided partition locations into local and remote partitions.
/// Local partitions are read directly from local Arrow IPC files,
/// while remote partitions are fetched using the Arrow Flight client.
/// If `force_remote_read` is true, all partitions are treated as remote.
pub(crate) fn local_remote_read_split(
    work_dir: &str,
    partition_locations: Vec<PartitionLocation>,
    force_remote_read: bool,
) -> (Vec<PartitionLocation>, Vec<PartitionLocation>) {
    if !force_remote_read {
        partition_locations
            .into_iter()
            .partition(|p| p.path(work_dir).map(|p| p.exists()).unwrap_or(false))
    } else {
        (vec![], partition_locations)
    }
}

/// Fetch-side metrics for `ShuffleReaderExec`, recorded per output partition.
///
/// NOTE: the reader's `BaselineMetrics::elapsed_compute` measures poll time of
/// the consuming stream, which overlaps with background fetching. `fetch_time`
/// here is *additive* wall-time spent inside the fetch tasks — do not sum the
/// two. `decoded_bytes` is the in-memory Arrow footprint of fetched batches,
/// not compressed wire bytes. `fetch_time` and `permit_wait_time` are each
/// summed across every concurrent remote fetch task, so their totals can
/// exceed the operator's wall-clock elapsed time — read them as aggregate
/// cost, not wall-clock.
#[derive(Debug, Clone)]
struct ShuffleReadMetrics {
    /// Wall-time opening remote partition fetches and receiving their first
    /// batch, including retries. The rest of each body streams to the consumer.
    fetch_time: metrics::Time,
    /// Wall-time opening node-local shuffle files.
    local_read_time: metrics::Time,
    /// Wall-time blocked acquiring the reduce-side in-flight governor permits
    /// (request + per-address + byte semaphores, #1951).
    permit_wait_time: metrics::Time,
    /// Decoded (in-memory Arrow) bytes of fetched remote partitions.
    decoded_bytes: metrics::Count,
    /// Number of remote fetch attempts issued, including retries.
    fetch_requests: metrics::Count,
    /// Extra fetch attempts taken by the reduce-side retry loop.
    fetch_retries: metrics::Count,
    /// Partitions served from node-local shuffle files.
    local_partitions: metrics::Count,
    /// Partitions fetched from a remote executor.
    remote_partitions: metrics::Count,
}

impl ShuffleReadMetrics {
    fn new(partition: usize, metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            fetch_time: MetricBuilder::new(metrics).subset_time("fetch_time", partition),
            local_read_time: MetricBuilder::new(metrics)
                .subset_time("local_read_time", partition),
            permit_wait_time: MetricBuilder::new(metrics)
                .subset_time("permit_wait_time", partition),
            decoded_bytes: MetricBuilder::new(metrics)
                .counter("decoded_bytes", partition),
            fetch_requests: MetricBuilder::new(metrics)
                .counter("fetch_requests", partition),
            fetch_retries: MetricBuilder::new(metrics)
                .counter("fetch_retries", partition),
            local_partitions: MetricBuilder::new(metrics)
                .counter("local_partitions", partition),
            remote_partitions: MetricBuilder::new(metrics)
                .counter("remote_partitions", partition),
        }
    }
}

fn send_fetch_partitions(
    work_dir: &str,
    partition_locations: Vec<PartitionLocation>,
    config: &SessionConfig,
    client_pool: Option<Arc<dyn BallistaClientPool>>,
    read_metrics: ShuffleReadMetrics,
) -> AbortableReceiverStream {
    let ballista_config = config.ballista_config();
    let max_reqs = config.ballista_shuffle_reader_maximum_concurrent_requests();
    let max_bytes = ballista_config.shuffle_reader_max_bytes_in_flight();
    let max_blocks_per_addr =
        ballista_config.shuffle_reader_max_blocks_in_flight_per_address();
    let default_block_size = ballista_config.shuffle_reader_default_block_size_bytes();

    let (response_sender, response_receiver) = mpsc::channel(max_reqs.max(1));

    // Reduce-side in-flight governor. Each remote fetch acquires:
    //   * `byte_sem`  — min(block_size, max_bytes) permits (in-flight-bytes budget)
    //   * `req_sem`   — 1 permit (in-flight-request count)
    //   * an addr semaphore — 1 permit (per-address in-flight cap)
    // All three are held for the lifetime of the returned stream (see
    // GovernedStream), so budget is released only when the body is fully
    // consumed. Bodies stream as the consumer reads them, and each open stream
    // keeps its pooled connection to itself (see PooledClient::lease_stream), so a stream
    // waiting to be read cannot starve another stream's flow-control window.
    let byte_sem = Arc::new(Semaphore::new(byte_permits_cap(max_bytes)));
    let req_sem = Arc::new(Semaphore::new(max_reqs.max(1)));
    let addr_sems: Arc<std::sync::Mutex<HashMap<String, Arc<Semaphore>>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));

    let mut spawned_tasks: Vec<SpawnedTask<()>> = vec![];

    let (local_locations, remote_locations): (Vec<_>, Vec<_>) = local_remote_read_split(
        work_dir,
        partition_locations,
        config.ballista_shuffle_reader_force_remote_read(),
    );

    debug!(
        "local shuffle file counts:{}, remote shuffle file count:{}.",
        local_locations.len(),
        remote_locations.len()
    );

    read_metrics.local_partitions.add(local_locations.len());
    read_metrics.remote_partitions.add(remote_locations.len());

    // keep local shuffle files reading in serial order for memory control.
    let response_sender_c = response_sender.clone();
    let work_dir = work_dir.to_string();
    let local_read_time = read_metrics.local_read_time.clone();
    spawned_tasks.push(SpawnedTask::spawn_blocking({
        move || {
            for p in local_locations {
                let r = {
                    let _timer = local_read_time.timer();
                    fetch_partition_local(&work_dir, &p)
                };
                if let Err(e) = response_sender_c.blocking_send(r) {
                    error!("Fail to send response event to the channel due to {e}");
                }
            }
        }
    }));

    let grpc_config: Arc<GrpcClientConfig> = Arc::new((&config.ballista_config()).into());
    let customize_endpoint = config.ballista_override_create_grpc_client_endpoint();
    let prefer_flight = config.ballista_shuffle_reader_remote_prefer_flight();

    // The reduce-side with_retry owns fetch retries; disable the client's inner
    // establish-retry loop (set to a single attempt) so the two layers don't
    // multiply. Read the retry budget BEFORE overriding it for the client.
    let outer_retries = grpc_config.io_retries_times;
    let io_wait = grpc_config.io_retry_wait_time_ms;
    let client_grpc_config: Arc<GrpcClientConfig> = {
        let mut c = (*grpc_config).clone();
        c.io_retries_times = 1;
        Arc::new(c)
    };

    for p in remote_locations.into_iter() {
        let byte_sem = byte_sem.clone();
        let req_sem = req_sem.clone();
        let addr_sems = addr_sems.clone();
        let response_sender = response_sender.clone();
        let customize_endpoint = customize_endpoint.clone();
        let client_grpc_config = client_grpc_config.clone();
        let client_pool = client_pool.clone();
        let read_metrics = read_metrics.clone();

        spawned_tasks.push(SpawnedTask::spawn(async move {
            let addr = p.executor_meta.id.clone();
            let size = block_size(&p, default_block_size);

            // Time spent blocked acquiring the three governor permits (#1951).
            let (req_permit, addr_permit, byte_permit) = {
                let _permit_timer = read_metrics.permit_wait_time.timer();
                let req_permit = req_sem.acquire_owned().await.unwrap();
                let addr_sem = {
                    let mut map = addr_sems.lock().unwrap();
                    map.entry(addr.clone())
                        .or_insert_with(|| {
                            Arc::new(Semaphore::new(max_blocks_per_addr.max(1)))
                        })
                        .clone()
                };
                let addr_permit = addr_sem.acquire_owned().await.unwrap();
                let byte_permit = byte_sem
                    .acquire_many_owned(byte_permits_for(size, max_bytes))
                    .await
                    .unwrap();
                (req_permit, addr_permit, byte_permit)
            };

            let mut attempts = 0usize;
            // Cloned (rather than used by reference) to avoid a partial move of
            // `read_metrics`, which is still needed below for
            // `fetch_requests`/`fetch_retries`.
            let decoded_bytes = read_metrics.decoded_bytes.clone();
            let r = {
                let _fetch_timer = read_metrics.fetch_time.timer();
                with_retry(outer_retries, io_wait, is_retriable_fetch_error, || {
                    attempts += 1;
                    open_remote_partition(
                        &p,
                        client_grpc_config.clone(),
                        prefer_flight,
                        customize_endpoint.clone(),
                        client_pool.clone(),
                    )
                })
                .await
            }
            .map(|(stream, first)| {
                Box::pin(GovernedStream::new(
                    remote_body_stream(p, stream, first, decoded_bytes),
                    byte_permit,
                    req_permit,
                    addr_permit,
                )) as SendableRecordBatchStream
            });
            // Total wire attempts (initial + retries), recorded only after
            // `with_retry` has finished retrying.
            read_metrics.fetch_requests.add(attempts);
            read_metrics.fetch_retries.add(attempts.saturating_sub(1));

            if let Err(e) = response_sender.send(r).await {
                error!("Fail to send response event to the channel due to {e}");
            }
        }));
    }

    AbortableReceiverStream::create(response_receiver, spawned_tasks)
}

/// Transport/fetch failures worth refetching an idempotent shuffle block for.
/// Deterministic failures (bad config, schema/decoding logic errors) are not
/// retried. Mirrors the transport-only retry policy of the client's inner loop.
fn is_retriable_fetch_error(e: &BallistaError) -> bool {
    matches!(
        e,
        BallistaError::GrpcConnectionError(_) | BallistaError::FetchFailed(..)
    )
}

/// A shuffle fetch failure for `location`, which the scheduler turns into a
/// re-run of the map stage that produced it.
fn fetch_failed(location: &PartitionLocation, desc: String) -> BallistaError {
    BallistaError::FetchFailed(
        location.executor_meta.id.clone(),
        location.partition_id.stage_id,
        location.partition_id.partition_id,
        desc,
    )
}

/// Open a remote partition and receive its first batch.
///
/// This is the retriable part of a fetch: nothing has been yielded downstream
/// yet, so a failure to connect, or a transport error before the first batch
/// arrives, can be recovered by fetching again. The rest of the body is
/// streamed by [`remote_body_stream`] and never buffered, because a partition
/// can be far larger than the memory available to hold it (#2656).
async fn open_remote_partition(
    location: &PartitionLocation,
    config: Arc<GrpcClientConfig>,
    prefer_flight: bool,
    customize_endpoint: Option<Arc<BallistaConfigGrpcEndpoint>>,
    client_pool: Option<Arc<dyn BallistaClientPool>>,
) -> result::Result<(SendableRecordBatchStream, Option<RecordBatch>), BallistaError> {
    let mut stream = fetch_partition_remote(
        location,
        config,
        prefer_flight,
        customize_endpoint,
        client_pool,
    )
    .await?;
    let first = stream
        .next()
        .await
        .transpose()
        .map_err(|e| fetch_failed(location, e.to_string()))?;
    Ok((stream, first))
}

/// Stream the body of a remote partition opened by [`open_remote_partition`]:
/// its first batch, then the remaining batches as the consumer pulls them.
///
/// A failure after the first batch cannot be retried here without yielding
/// duplicate batches, so it is reported as `FetchFailed` and fails the task;
/// the scheduler then re-runs it.
fn remote_body_stream(
    location: PartitionLocation,
    stream: SendableRecordBatchStream,
    first: Option<RecordBatch>,
    decoded_bytes: metrics::Count,
) -> SendableRecordBatchStream {
    let schema = stream.schema();
    let rest =
        stream.map_err(move |e| fetch_failed(&location, e.to_string()).into_datafusion());
    let body = futures::stream::iter(first.map(Ok))
        .chain(rest)
        .inspect_ok(move |batch| decoded_bytes.add(batch.get_array_memory_size()));
    Box::pin(RecordBatchStreamAdapter::new(schema, body))
}

pub(crate) async fn new_ballista_client(
    host: &str,
    port: u16,
    config: &GrpcClientConfig,
    customize_endpoint: Option<Arc<BallistaConfigGrpcEndpoint>>,
) -> result::Result<BallistaClient, BallistaError> {
    let max_message_size = config.max_message_size;
    let use_tls = config.use_tls;
    let io_retries_times = config.io_retries_times;
    let io_retry_wait_time_ms = config.io_retry_wait_time_ms;

    BallistaClient::try_new(
        host,
        port,
        max_message_size,
        use_tls,
        customize_endpoint,
        io_retries_times,
        io_retry_wait_time_ms,
        config.initial_connection_window_size,
        config.initial_stream_window_size,
    )
    .await
}

pub(crate) async fn fetch_partition_remote(
    location: &PartitionLocation,
    config: Arc<GrpcClientConfig>,
    prefer_flight: bool,
    customize_endpoint: Option<Arc<BallistaConfigGrpcEndpoint>>,
    client_pool: Option<Arc<dyn BallistaClientPool>>,
) -> result::Result<SendableRecordBatchStream, BallistaError> {
    let metadata = &location.executor_meta;
    let partition_id = &location.partition_id;
    let file_id = location.file_id;
    let layout = location.layout();
    let host = metadata.host.as_str();
    let port = metadata.port;

    if let Some(pool) = client_pool {
        let mut pooled = pool
            .acquire(host, port, &config, customize_endpoint)
            .await
            .map_err(|error| match error {
                BallistaError::GrpcConnectionError(msg) => BallistaError::FetchFailed(
                    metadata.id.clone(),
                    partition_id.stage_id,
                    partition_id.partition_id,
                    msg,
                ),
                other => other,
            })?;

        match pooled
            .fetch_partition(&metadata.id, partition_id, file_id, layout, prefer_flight)
            .await
        {
            Ok(stream) => Ok(pooled.lease_stream(stream)),
            Err(e) => {
                pooled.discard();
                Err(e)
            }
        }
    } else {
        // TODO for shuffle client connections, we should avoid creating new connections again and again.
        // And we should also avoid to keep alive too many connections for long time.
        let mut ballista_client =
            new_ballista_client(host, port, &config, customize_endpoint)
                .await
                .map_err(|error| match error {
                    BallistaError::GrpcConnectionError(msg) => {
                        BallistaError::FetchFailed(
                            metadata.id.clone(),
                            partition_id.stage_id,
                            partition_id.partition_id,
                            msg,
                        )
                    }
                    other => other,
                })?;

        ballista_client
            .fetch_partition(&metadata.id, partition_id, file_id, layout, prefer_flight)
            .await
    }
}

/// Fetch a remote range shuffle source down to the bytes `[lo, hi)` covers.
///
/// Two round trips: the index, then the ranges it points at. The searching
/// happens here rather than on the executor, so the executor stays a byte
/// server and the same two steps work against object storage.
///
/// Falls back to fetching the whole partition when the source has no index to
/// search — the answer is the same, only the volume differs.
pub(crate) async fn fetch_range_remote(
    location: &PartitionLocation,
    bound: WidenedBound,
    schema: SchemaRef,
    config: Arc<GrpcClientConfig>,
    customize_endpoint: Option<Arc<BallistaConfigGrpcEndpoint>>,
    client_pool: Option<Arc<dyn BallistaClientPool>>,
) -> result::Result<SendableRecordBatchStream, BallistaError> {
    let metadata = &location.executor_meta;
    let partition_id = &location.partition_id;

    if let Some(pool) = client_pool {
        let mut pooled = pool
            .acquire(
                metadata.host.as_str(),
                metadata.port,
                &config,
                customize_endpoint,
            )
            .await
            .map_err(|error| as_fetch_failed(metadata, partition_id, error))?;
        match fetch_ranges_with(&mut pooled, location, bound, schema).await {
            Ok(stream) => Ok(pooled.lease_stream(stream)),
            Err(e) => {
                pooled.discard();
                Err(e)
            }
        }
    } else {
        let mut client = new_ballista_client(
            metadata.host.as_str(),
            metadata.port,
            &config,
            customize_endpoint,
        )
        .await
        .map_err(|error| as_fetch_failed(metadata, partition_id, error))?;
        fetch_ranges_with(&mut client, location, bound, schema).await
    }
}

/// The two-step fetch itself, over an already-connected client.
async fn fetch_ranges_with(
    client: &mut BallistaClient,
    location: &PartitionLocation,
    bound: WidenedBound,
    schema: SchemaRef,
) -> result::Result<SendableRecordBatchStream, BallistaError> {
    let metadata = &location.executor_meta;
    let partition_id = &location.partition_id;
    let (lo, hi) = bound;

    let mut index_stream = client
        .fetch_byte_ranges(
            &metadata.id,
            partition_id,
            location.file_id,
            location.layout(),
            ShuffleFileKind::Index,
            vec![],
            None,
        )
        .await?;
    let index = crate::utils::collect_stream(&mut index_stream).await?;
    let [index] = index.as_slice() else {
        return Err(BallistaError::General(format!(
            "range shuffle index for {partition_id:?} came back as {} batches",
            index.len()
        )));
    };

    let descending = index
        .schema()
        .metadata()
        .get(SORT_OPTIONS_METADATA)
        .and_then(|options| options.split(',').next())
        .is_some_and(|options| options.starts_with("desc"));

    let selected =
        match select_record_batches(index, lo.as_ref(), hi.as_ref(), descending)? {
            Some(selected) => selected,
            // The index declined to narrow, so take everything it lists.
            None => (0..count_record_batches(index)?).collect(),
        };

    let Some(ranges) = byte_ranges_for(index, &selected)? else {
        // Nothing in this file falls inside the range.
        return Ok(Box::pin(RecordBatchStreamAdapter::new(
            index.schema(),
            futures::stream::empty(),
        )));
    };

    debug!(
        "range shuffle fetching {} ranges of {:?} from {}",
        ranges.len(),
        partition_id,
        metadata.id,
    );

    client
        .fetch_byte_ranges(
            &metadata.id,
            partition_id,
            location.file_id,
            location.layout(),
            ShuffleFileKind::Data,
            ranges,
            Some(schema_message(schema.as_ref())?),
        )
        .await
}

/// Report a transport failure as a fetch failure, which is what lets the
/// scheduler retry the task rather than fail the query.
fn as_fetch_failed(
    metadata: &crate::serde::scheduler::ExecutorEndpoint,
    partition_id: &crate::serde::scheduler::PartitionId,
    error: BallistaError,
) -> BallistaError {
    match error {
        BallistaError::GrpcConnectionError(msg) => BallistaError::FetchFailed(
            metadata.id.clone(),
            partition_id.stage_id,
            partition_id.partition_id,
            msg,
        ),
        other => other,
    }
}

pub(crate) fn fetch_partition_local(
    work_dir: &str,
    location: &PartitionLocation,
) -> result::Result<SendableRecordBatchStream, BallistaError> {
    let path = &location.path(work_dir)?;
    let metadata = &location.executor_meta;
    let partition_id = &location.partition_id;
    let data_path = std::path::Path::new(path);

    // TODO: we check if file is there then we open it alter
    //       replace this check with open, and check for error
    //
    // Check if this is a sort-based shuffle output (has index file)
    if is_sort_shuffle_output(data_path) {
        // A stage's on-disk layout is authoritative: sort-shuffle outputs have a
        // companion index file. Standard single-partition outputs do not, so a
        // missing index means this is a plain Arrow IPC file.
        debug!(
            "Reading sort-based shuffle for partition {} from {:?}",
            partition_id.partition_id, data_path
        );
        let index_path = get_index_path(data_path);
        return stream_sort_shuffle_partition(
            data_path,
            &index_path,
            partition_id.partition_id,
        )
        .map_err(|e| {
            BallistaError::FetchFailed(
                metadata.id.clone(),
                partition_id.stage_id,
                partition_id.partition_id,
                e.to_string(),
            )
        });
    }
    if is_ipc_file(data_path) {
        // Range shuffle output. The two IPC framings are not
        // interchangeable — a stream decoder rejects a file's leading magic —
        // so the format is read off the file itself rather than carried on
        // `PartitionLocation`, keeping it out of the wire protocol.
        debug!("fetch local range shuffle file: {data_path:?}");
        let reader = open_ipc_file(data_path).map_err(|e| {
            BallistaError::FetchFailed(
                metadata.id.clone(),
                partition_id.stage_id,
                partition_id.partition_id,
                e.to_string(),
            )
        })?;
        let schema = reader.schema();
        return Ok(Box::pin(LocalShuffleStream::new(reader, schema)));
    }

    debug!("fetch local partition file: {data_path:?} ");
    // Standard single-file shuffle output - read the file directly
    let reader = fetch_partition_local_inner(path).map_err(|e| {
        // return BallistaError::FetchFailed may let scheduler retry this task.
        BallistaError::FetchFailed(
            metadata.id.clone(),
            partition_id.stage_id,
            partition_id.partition_id,
            e.to_string(),
        )
    })?;
    let schema = reader.schema();
    Ok(Box::pin(LocalShuffleStream::new(reader, schema)))
}

fn fetch_partition_local_inner(
    path: &Path,
) -> result::Result<StreamReader<BufReader<File>>, BallistaError> {
    let file = File::open(path).map_err(|e| {
        BallistaError::General(format!(
            "Failed to open partition file at {path:?}: {e:?}"
        ))
    })?;
    // TODO: make this configurable
    let file = BufReader::with_capacity(256 * 1024, file);
    // Safety: setting `skip_validation` requires `unsafe`, user assures data is valid
    let reader = unsafe {
        StreamReader::try_new(file, None)
            .map_err(|e| {
                BallistaError::General(format!(
                    "Failed to create new arrow StreamReader at {path:?}: {e:?}"
                ))
            })?
            .with_skip_validation(cfg!(feature = "arrow-ipc-optimizations"))
    };

    Ok(reader)
}

struct CoalescedShuffleReaderStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    coalescer: LimitedBatchCoalescer,
    completed: bool,
    baseline_metrics: BaselineMetrics,
}

impl CoalescedShuffleReaderStream {
    pub fn new(
        input: SendableRecordBatchStream,
        batch_size: usize,
        limit: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Self {
        let schema = input.schema();
        Self {
            schema: schema.clone(),
            input,
            coalescer: LimitedBatchCoalescer::new(schema, batch_size, limit),
            completed: false,
            baseline_metrics: BaselineMetrics::new(metrics, partition),
        }
    }
}

impl Stream for CoalescedShuffleReaderStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let _timer = elapsed_compute.timer();

        loop {
            // If there is already a completed batch ready, return it directly
            if let Some(batch) = self.coalescer.next_completed_batch() {
                self.baseline_metrics.record_output(batch.num_rows());
                return Poll::Ready(Some(Ok(batch)));
            }

            // If the upstream is completed, then it is completed for this stream too
            if self.completed {
                return Poll::Ready(None);
            }

            // Pull from upstream
            match ready!(self.input.poll_next_unpin(cx)) {
                // If upstream is completed, then flush remaning buffered batches
                None => {
                    self.completed = true;
                    if let Err(e) = self.coalescer.finish() {
                        return Poll::Ready(Some(Err(e)));
                    }
                }
                // If upstream is not completed, then push to coalescer
                Some(Ok(batch)) => {
                    if batch.num_rows() > 0 {
                        // Try to push to coalescer
                        match self.coalescer.push_batch(batch) {
                            // If push is successful, then continue
                            Ok(PushBatchStatus::Continue) => {
                                continue;
                            }
                            // If limit is reached, then finish coalescer and set completed to true
                            Ok(PushBatchStatus::LimitReached) => {
                                self.completed = true;
                                if let Err(e) = self.coalescer.finish() {
                                    return Poll::Ready(Some(Err(e)));
                                }
                            }
                            Err(e) => return Poll::Ready(Some(Err(e))),
                        }
                    }
                }
                Some(Err(e)) => return Poll::Ready(Some(Err(e))),
            }
        }
    }
}

impl RecordBatchStream for CoalescedShuffleReaderStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution_plans::test_util::{
        int32_schema, test_location, two_by_two_input, write_ipc_stream,
    };
    use crate::execution_plans::{ShuffleWriterExec, create_shuffle_path};
    use crate::serde::scheduler::{ExecutorEndpoint, PartitionId};
    use crate::utils;
    use datafusion::arrow::array::{Int32Array, StringArray, UInt32Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::DataFusionError;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::StatisticsArgs;
    use datafusion::physical_plan::common;
    use datafusion::physical_plan::statistics::StatisticsContext;
    use datafusion::prelude::SessionContext;
    use tempfile::{TempDir, tempdir};

    /// Build an M-shape upstream `Vec<Vec<PartitionLocation>>` with per-partition
    /// `num_bytes` and `num_rows` taken from parallel slices.
    ///
    /// `bytes_per_partition.len()` and `rows_per_partition.len()` define M and must
    /// be equal. Used by tests that require distinct per-partition stats so the
    /// test cannot accidentally pass under a wrong-axis aggregation.
    fn make_upstream_partitions_nonuniform(
        stage_id: usize,
        bytes_per_partition: &[u64],
        rows_per_partition: &[u64],
    ) -> Vec<Vec<PartitionLocation>> {
        assert_eq!(bytes_per_partition.len(), rows_per_partition.len());
        let job_id = "test_job_coalesce_nonuniform";
        bytes_per_partition
            .iter()
            .zip(rows_per_partition.iter())
            .enumerate()
            .map(|(i, (&bytes, &rows))| {
                vec![PartitionLocation {
                    partition_stats: PartitionStats {
                        num_rows: Some(rows),
                        num_batches: None,
                        num_bytes: Some(bytes),
                    },
                    ..test_location(job_id, stage_id, i)
                }]
            })
            .collect()
    }

    /// Concatenate selected upstream M-shape inner-Vecs into a K-shape inner-Vec.
    ///
    /// Used by the coalesce tests to mirror what the rule does at
    /// construction time.
    fn coalesce_upstream(
        upstream: &[Vec<PartitionLocation>],
        indices: &[u32],
    ) -> Vec<PartitionLocation> {
        let mut out = Vec::new();
        for &i in indices {
            out.extend(upstream[i as usize].iter().cloned());
        }
        out
    }

    /// The sort key the ordering tests claim on the single column of
    /// [`int32_schema`].
    fn int32_ordering() -> LexOrdering {
        LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(Column::new(
            "a", 0,
        )))])
        .unwrap()
    }

    #[test]
    fn one_to_one_reader_reports_the_upstream_ordering() {
        let ordering = int32_ordering();
        let partition = vec![
            vec![test_location("job", 1, 0)],
            vec![test_location("job", 1, 1)],
        ];
        let reader = ShuffleReaderExec::try_new(
            1,
            partition,
            int32_schema(),
            Partitioning::UnknownPartitioning(2),
        )
        .unwrap()
        .with_output_ordering(Some(ordering.clone()));
        assert_eq!(reader.properties().output_ordering(), Some(&ordering));
        // Cloning helpers rebuild the reader but must keep the claim.
        let moved = reader.with_work_dir("/tmp/shuffle".to_owned());
        assert_eq!(moved.properties().output_ordering(), Some(&ordering));
    }

    #[test]
    fn reader_drops_ordering_when_a_partition_fans_in_several_files() {
        let partition = vec![
            vec![test_location("job", 1, 0)],
            vec![test_location("job", 1, 1), test_location("job", 1, 1)],
        ];
        let reader = ShuffleReaderExec::try_new(
            1,
            partition,
            int32_schema(),
            Partitioning::UnknownPartitioning(2),
        )
        .unwrap()
        .with_output_ordering(Some(int32_ordering()));
        assert_eq!(reader.properties().output_ordering(), None);
    }

    #[test]
    fn broadcast_and_coalesced_readers_ignore_ordering() {
        let broadcast = ShuffleReaderExec::try_new_broadcast(
            1,
            vec![test_location("job", 1, 0)],
            int32_schema(),
            1,
        )
        .unwrap()
        .with_output_ordering(Some(int32_ordering()));
        assert_eq!(broadcast.properties().output_ordering(), None);

        let coalesce = CoalescePlan {
            upstream_partition_count: 2,
            groups: vec![
                PartitionGroup {
                    upstream_indices: vec![0],
                },
                PartitionGroup {
                    upstream_indices: vec![1],
                },
            ],
        };
        let coalesced = ShuffleReaderExec::try_new_coalesced(
            1,
            vec![
                vec![test_location("job", 1, 0)],
                vec![test_location("job", 1, 1)],
            ],
            coalesce,
            int32_schema(),
            Partitioning::UnknownPartitioning(2),
        )
        .unwrap()
        .with_output_ordering(Some(int32_ordering()));
        assert_eq!(coalesced.properties().output_ordering(), None);
    }

    /// The pass-through writer's ordering claim must match the bytes on disk:
    /// reading the written shuffle back through `ShuffleReaderExec` yields
    /// partitions whose rows are ordered by the advertised key.
    #[tokio::test]
    async fn sorted_input_reads_back_sorted_under_the_advertised_ordering() -> Result<()>
    {
        use datafusion::physical_plan::sorts::sort::SortExec;

        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();
        let work_dir = TempDir::new().unwrap();
        let work_dir = work_dir.path().to_str().unwrap().to_owned();
        let job_id: crate::JobId = "sorted_job".into();
        let stage_id = 1;

        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        ))])
        .unwrap();
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ordering.clone(), two_by_two_input()?)
                .with_preserve_partitioning(true),
        );
        let schema = input.schema();
        let partitions = input.properties().output_partitioning().partition_count();
        let writer = Arc::new(ShuffleWriterExec::try_new(
            job_id.clone(),
            stage_id,
            input,
            work_dir.clone(),
        )?);
        assert_eq!(writer.properties().output_ordering(), Some(&ordering));

        for partition in 0..partitions {
            let mut stream = writer.execute(partition, task_ctx.clone())?;
            utils::collect_stream(&mut stream).await.map_err(|e| {
                DataFusionError::Execution(format!("write partition {partition}: {e:?}"))
            })?;
        }

        let locations = (0..partitions)
            .map(|partition| {
                // The writer names its file after the producing task id
                // (`data-<task_id>.arrow`), which defaults to 0 here.
                let mut location = test_location(job_id.as_str(), stage_id, partition);
                location.file_id = Some(0);
                vec![location]
            })
            .collect();
        let reader = ShuffleReaderExec::try_new(
            stage_id,
            locations,
            schema,
            Partitioning::UnknownPartitioning(partitions),
        )?
        .with_work_dir(work_dir)
        .with_output_ordering(Some(ordering.clone()));
        assert_eq!(reader.properties().output_ordering(), Some(&ordering));

        for partition in 0..partitions {
            let batches =
                utils::collect_stream(&mut reader.execute(partition, task_ctx.clone())?)
                    .await
                    .map_err(|e| {
                        DataFusionError::Execution(format!(
                            "read partition {partition}: {e:?}"
                        ))
                    })?;
            let mut values = vec![];
            for batch in &batches {
                let array = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .unwrap();
                values.extend(array.values().iter().copied());
            }
            assert!(
                values.windows(2).all(|window| window[0] <= window[1]),
                "partition {partition} must be sorted, got {values:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_stats_for_partitions_empty() {
        let result = stats_for_partitions(0, std::iter::empty());

        let exptected = Statistics {
            num_rows: Precision::Exact(0),
            total_byte_size: Precision::Exact(0),
            column_statistics: vec![],
        };

        assert_eq!(result, exptected);
    }

    #[tokio::test]
    async fn test_stats_for_partitions_full() {
        let part_stats = vec![
            PartitionStats {
                num_rows: Some(10),
                num_bytes: Some(84),
                num_batches: Some(1),
            },
            PartitionStats {
                num_rows: Some(4),
                num_bytes: Some(65),
                num_batches: None,
            },
        ];

        let result = stats_for_partitions(0, part_stats.into_iter());

        let exptected = Statistics {
            num_rows: Precision::Exact(14),
            total_byte_size: Precision::Exact(149),
            column_statistics: vec![],
        };

        assert_eq!(result, exptected);
    }

    #[tokio::test]
    async fn test_stats_for_partitions_missing() {
        let part_stats = vec![
            PartitionStats {
                num_rows: Some(10),
                num_bytes: Some(84),
                num_batches: Some(1),
            },
            PartitionStats {
                num_rows: None,
                num_bytes: None,
                num_batches: None,
            },
        ];

        let result = stats_for_partitions(0, part_stats.into_iter());

        let exptected = Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: vec![],
        };

        assert_eq!(result, exptected);
    }
    /// Four upstream partitions of stage 2 of `test_job_1`, each reporting `stats`.
    fn four_partitions(stats: PartitionStats) -> Vec<PartitionLocation> {
        (0..4)
            .map(|partition_id| PartitionLocation {
                partition_stats: stats,
                ..test_location("test_job_1", 2, partition_id)
            })
            .collect()
    }

    /// A reader over two copies of [`four_partitions`] of stage 2, each
    /// partition reporting one row over ten bytes.
    fn four_partition_reader() -> Result<ShuffleReaderExec> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let partitions = four_partitions(PartitionStats {
            num_rows: Some(1),
            num_batches: None,
            num_bytes: Some(10),
        });

        ShuffleReaderExec::try_new(
            2,
            vec![partitions.clone(), partitions],
            Arc::new(schema),
            Partitioning::UnknownPartitioning(4),
        )
    }

    #[tokio::test]
    async fn test_stats_for_partition_statistics_no_specific_partition() -> Result<()> {
        let stats = StatisticsContext::new()
            .compute(&four_partition_reader()?, &StatisticsArgs::new())?;
        assert_eq!(8, *stats.num_rows.get_value().unwrap());
        assert_eq!(80, *stats.total_byte_size.get_value().unwrap());

        Ok(())
    }

    #[tokio::test]
    async fn test_stats_for_partition_statistics_specific_partition() -> Result<()> {
        let stats = StatisticsContext::new().compute(
            &four_partition_reader()?,
            &StatisticsArgs::new().with_partition(Some(3)),
        )?;
        assert_eq!(2, *stats.num_rows.get_value().unwrap());
        assert_eq!(20, *stats.total_byte_size.get_value().unwrap());

        Ok(())
    }

    #[tokio::test]
    async fn test_stats_for_partition_statistics_specific_partition_out_of_range()
    -> Result<()> {
        let stats = StatisticsContext::new().compute(
            &four_partition_reader()?,
            &StatisticsArgs::new().with_partition(Some(4)),
        );
        assert!(stats.is_err());

        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_partitions_error_mapping() -> Result<()> {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);

        let input_stage_id = 2;
        let partitions = four_partitions(PartitionStats::default());
        let work_dir = TempDir::new().unwrap();

        let work_dir = work_dir.path().to_str().unwrap().to_owned();
        let shuffle_reader_exec = ShuffleReaderExec::try_new(
            input_stage_id,
            vec![partitions],
            Arc::new(schema),
            Partitioning::UnknownPartitioning(4),
        )?
        .with_work_dir(work_dir);
        let mut stream = shuffle_reader_exec.execute(0, task_ctx)?;
        let batches = utils::collect_stream(&mut stream).await;

        assert!(batches.is_err());

        // BallistaError::FetchFailed -> DataFusionError::External -> BallistaError::FetchFailed
        let ballista_error = batches.unwrap_err();
        assert!(matches!(
            ballista_error,
            BallistaError::FetchFailed(_, _, _, _)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn fetch_partitions_error_path_records_metrics() -> Result<()> {
        // A single remote partition location pointing at a host with no Flight
        // server listening, so every wire attempt fails with a
        // `GrpcConnectionError` (remapped to `FetchFailed` by
        // `fetch_partition_remote`), which `is_retriable_fetch_error` treats
        // as retriable. Unlike `test_fetch_partitions_error_mapping` (which
        // fans out 4 upstream locations into 4 concurrent remote tasks), this
        // test uses exactly one location so there is a single fetch task and
        // the attempt/retry counters are deterministic: with several
        // concurrent tasks racing to error out first, the stream can return
        // as soon as the fastest task fails, aborting the others mid-retry
        // and making their counters nondeterministic.
        let retries: usize = 2;
        let config = SessionConfig::new_with_ballista()
            .set_usize(crate::config::BALLISTA_CLIENT_IO_RETRIES_TIMES, retries)
            .set_usize(crate::config::BALLISTA_CLIENT_IO_RETRY_WAIT_TIME_MS, 0);

        let session_ctx = SessionContext::new_with_config(config);
        let task_ctx = session_ctx.task_ctx();

        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);

        let input_stage_id = 2;
        let partition = test_location("test_job_metrics", input_stage_id, 0);
        let work_dir = TempDir::new().unwrap();
        let work_dir = work_dir.path().to_str().unwrap().to_owned();

        let shuffle_reader_exec = ShuffleReaderExec::try_new(
            input_stage_id,
            vec![vec![partition]],
            Arc::new(schema),
            Partitioning::UnknownPartitioning(1),
        )?
        .with_work_dir(work_dir);

        let mut stream = shuffle_reader_exec.execute(0, task_ctx)?;
        let batches = utils::collect_stream(&mut stream).await;
        assert!(batches.is_err());
        let ballista_error = batches.unwrap_err();
        assert!(matches!(
            ballista_error,
            BallistaError::FetchFailed(_, _, _, _)
        ));

        // The injected error is retriable (see `is_retriable_fetch_error`), so
        // `with_retry` runs the initial attempt plus `retries` retries before
        // giving up: total wire attempts = 1 + retries.
        let expected_attempts = retries + 1;
        let expected_retries = retries;

        let metrics = shuffle_reader_exec
            .metrics()
            .expect("ShuffleReaderExec should report metrics");
        let count = |name: &str| metrics.sum_by_name(name).map(|v| v.as_usize());

        assert_eq!(count("fetch_requests"), Some(expected_attempts));
        assert_eq!(count("fetch_retries"), Some(expected_retries));
        assert!(
            metrics.sum_by_name("fetch_time").is_some(),
            "fetch_time metric should be registered"
        );
        assert!(
            metrics.sum_by_name("permit_wait_time").is_some(),
            "permit_wait_time metric should be registered"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_send_fetch_partitions_1() {
        test_send_fetch_partitions(1, 10).await;
    }

    #[tokio::test]
    async fn test_send_fetch_partitions_n() {
        test_send_fetch_partitions(4, 10).await;
    }

    #[tokio::test]
    async fn test_read_local_shuffle() {
        let session_ctx = SessionContext::new();
        let task_ctx = session_ctx.task_ctx();
        let work_dir = TempDir::new().unwrap();
        let input = ShuffleWriterExec::try_new(
            "local_file".into(),
            1,
            create_test_data_plan().unwrap(),
            work_dir.path().to_str().unwrap().to_owned(),
        )
        .unwrap();

        let mut stream = input.execute(0, task_ctx).unwrap();

        let batches = utils::collect_stream(&mut stream)
            .await
            .map_err(|e| DataFusionError::Execution(format!("{e:?}")))
            .unwrap();

        let path = batches[0].columns()[1]
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        // from to input partitions test the first one with two batches
        let file_path = Path::new(path.value(0));
        let reader = fetch_partition_local_inner(file_path).unwrap();
        let schema = reader.schema();

        let mut stream: Pin<Box<dyn RecordBatchStream + Send>> =
            async { Box::pin(LocalShuffleStream::new(reader, schema)) }.await;

        let result = utils::collect_stream(&mut stream)
            .await
            .map_err(|e| DataFusionError::Execution(format!("{e:?}")))
            .unwrap();

        // With single-partition (None) output, executing input partition 0
        // writes just that partition's 2 batches to a single output file.
        assert_eq!(result.len(), 2);
        for b in result {
            assert_eq!(b, create_test_batch())
        }
    }

    // tests if force remote read configuration option will
    // qualify all partitions as remote
    #[tokio::test]
    async fn test_remote_local_read() {
        let tmp_dir = tempdir().unwrap();
        let work_dir = tmp_dir.path();
        write_local_shuffle_files(work_dir, 1);

        let partition_locations = get_test_partition_locations(1, None);

        let (local, remote) = local_remote_read_split(
            work_dir.to_string_lossy().as_ref(),
            partition_locations.clone(),
            false,
        );

        assert!(!local.is_empty());
        assert!(remote.is_empty());

        let (local, remote) = local_remote_read_split(
            work_dir.to_string_lossy().as_ref(),
            partition_locations,
            true,
        );

        assert!(local.is_empty());
        assert!(!remote.is_empty());
    }

    async fn test_send_fetch_partitions(max_request_num: usize, partition_num: usize) {
        let tmp_dir = tempdir().unwrap();
        let work_dir = tmp_dir.path();
        let schema = write_local_shuffle_files(work_dir, partition_num);

        let partition_locations = get_test_partition_locations(partition_num, None);
        let config = SessionConfig::new_with_ballista()
            .with_ballista_shuffle_reader_maximum_concurrent_requests(max_request_num);

        let metrics_set = ExecutionPlanMetricsSet::new();
        let response_receiver = send_fetch_partitions(
            &work_dir.to_string_lossy(),
            partition_locations,
            &config,
            None,
            ShuffleReadMetrics::new(0, &metrics_set),
        );

        let stream = RecordBatchStreamAdapter::new(
            Arc::new(schema),
            response_receiver.try_flatten(),
        );

        let result = common::collect(Box::pin(stream)).await.unwrap();
        assert_eq!(partition_num, result.len());
    }

    #[tokio::test]
    async fn broadcast_cache_hits_record_output_rows() -> Result<()> {
        let tmp_dir = tempdir().unwrap();
        let work_dir = tmp_dir.path().to_string_lossy().to_string();
        let partition_num = 3usize;
        let schema = Arc::new(write_local_shuffle_files(tmp_dir.path(), partition_num));
        let cache = Arc::new(BroadcastReadCache::default());
        let ctx = SessionContext::new_with_config(SessionConfig::new_with_ballista());

        // Two tasks of the joining stage, each with its own plan: the first
        // fetches the broadcast read and the second is served from the cache.
        let mut output_rows = vec![];
        for _ in 0..2 {
            let reader = ShuffleReaderExec::try_new_broadcast(
                1,
                get_test_partition_locations(partition_num, None),
                schema.clone(),
                partition_num,
            )?
            .with_work_dir(work_dir.clone())
            .with_broadcast_cache(cache.clone());
            let batches = common::collect(reader.execute(0, ctx.task_ctx())?).await?;
            assert_eq!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                partition_num
            );
            output_rows.push(reader.metrics().unwrap().output_rows());
        }
        assert_eq!(output_rows, vec![Some(partition_num), Some(partition_num)]);
        assert_eq!(cache.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn send_fetch_partitions_records_local_metrics() {
        let tmp_dir = tempdir().unwrap();
        let work_dir = tmp_dir.path();
        let partition_num = 3usize;
        let schema = write_local_shuffle_files(work_dir, partition_num);
        let partition_locations = get_test_partition_locations(partition_num, None);
        let config = SessionConfig::new_with_ballista();
        let metrics_set = ExecutionPlanMetricsSet::new();
        let read_metrics = ShuffleReadMetrics::new(0, &metrics_set);

        let response_receiver = send_fetch_partitions(
            &work_dir.to_string_lossy(),
            partition_locations,
            &config,
            None,
            read_metrics,
        );
        let stream = RecordBatchStreamAdapter::new(
            Arc::new(schema),
            response_receiver.try_flatten(),
        );
        let result = common::collect(Box::pin(stream)).await.unwrap();
        assert_eq!(partition_num, result.len());

        let metrics = metrics_set.clone_inner();
        let count =
            |name: &str| metrics.sum_by_name(name).map(|v| v.as_usize()).unwrap_or(0);
        assert_eq!(count("local_partitions"), partition_num);
        assert_eq!(count("remote_partitions"), 0);
        assert!(
            metrics.sum_by_name("local_read_time").is_some(),
            "local_read_time metric should be registered"
        );
    }

    #[tokio::test]
    async fn send_fetch_partitions_counts_remote_split() {
        let tmp_dir = tempdir().unwrap();
        let work_dir = tmp_dir.path();
        // No files on disk => all partitions are treated as remote.
        let partition_locations = get_test_partition_locations(2, None);
        let config = SessionConfig::new_with_ballista();
        let metrics_set = ExecutionPlanMetricsSet::new();
        let read_metrics = ShuffleReadMetrics::new(0, &metrics_set);

        // Drop the receiver without polling; the split counts are recorded
        // synchronously inside send_fetch_partitions.
        let _rx = send_fetch_partitions(
            &work_dir.to_string_lossy(),
            partition_locations,
            &config,
            None,
            read_metrics,
        );

        let metrics = metrics_set.clone_inner();
        assert_eq!(
            metrics
                .sum_by_name("remote_partitions")
                .map(|v| v.as_usize()),
            Some(2)
        );
        assert_eq!(
            metrics
                .sum_by_name("local_partitions")
                .map(|v| v.as_usize()),
            Some(0)
        );
    }

    /// Writes `n` single-row local shuffle files under `work_dir`, returning
    /// the schema they share.
    fn write_local_shuffle_files(work_dir: &std::path::Path, n: usize) -> Schema {
        let schema = get_test_partition_schema();
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        for p in 0..n {
            let path =
                create_shuffle_path(work_dir, &"job".into(), 1, p, None, false).unwrap();
            write_ipc_stream(&path, std::slice::from_ref(&batch));
        }
        schema
    }

    fn get_test_partition_locations(
        n: usize,
        file_id: Option<u64>,
    ) -> Vec<PartitionLocation> {
        (0..n)
            .map(|partition_id| PartitionLocation {
                map_partition_id: 0,
                partition_id: PartitionId {
                    job_id: "job".into(),
                    stage_id: 1,
                    partition_id,
                },
                executor_meta: Arc::new(ExecutorEndpoint {
                    id: format!("exec{partition_id}"),
                    host: "localhost".to_string(),
                    port: 50051,
                }),
                partition_stats: Default::default(),
                file_id,
                is_sort_shuffle: false,
            })
            .collect()
    }

    fn get_test_partition_schema() -> Schema {
        Schema::new(vec![Field::new("id", DataType::Int32, false)])
    }

    // create two partitions each has two same batches
    fn create_test_data_plan() -> Result<Arc<dyn ExecutionPlan>> {
        let batch = create_test_batch();
        let partition = vec![batch.clone(), batch];
        let partitions = vec![partition.clone(), partition];
        Ok(MemorySourceConfig::try_new_exec(
            &partitions,
            create_test_schema(),
            None,
        )?)
    }

    fn create_test_batch() -> RecordBatch {
        RecordBatch::try_new(
            create_test_schema(),
            vec![
                Arc::new(UInt32Array::from(vec![Some(1), Some(2), Some(3)])),
                Arc::new(StringArray::from(vec![
                    Some("rust"),
                    Some("datafusion"),
                    Some("ballista"),
                ])),
            ],
        )
        .unwrap()
    }

    fn create_custom_test_batch(rows: usize) -> RecordBatch {
        let schema = create_test_schema();

        // 1. Create number column (0, 1, 2, ..., rows-1)
        let number_vec: Vec<u32> = (0..rows as u32).collect();
        let number_array = UInt32Array::from(number_vec);

        // 2. Create string column ("s0", "s1", ..., "s{rows-1}")
        // Just to fill data, the content is not important
        let string_vec: Vec<String> = (0..rows).map(|i| format!("s{}", i)).collect();
        let string_array = StringArray::from(string_vec);

        RecordBatch::try_new(schema, vec![Arc::new(number_array), Arc::new(string_array)])
            .unwrap()
    }

    fn create_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("number", DataType::UInt32, true),
            Field::new("str", DataType::Utf8, true),
        ]))
    }

    use datafusion::physical_plan::memory::MemoryStream;

    #[tokio::test]
    async fn test_coalesce_stream_logic() -> Result<()> {
        // 1. Create test data - 10 small batches, each with 3 rows
        let schema = create_test_schema();
        let small_batch = create_test_batch();
        let batches = vec![small_batch.clone(); 10];

        // 2. Create mock upstream stream (Input Stream)
        let input_stream = MemoryStream::try_new(batches, schema.clone(), None)?;
        let input_stream = Box::pin(input_stream) as SendableRecordBatchStream;

        // 3. Configure Coalescer: target batch size to 10 rows
        let target_batch_size = 10;

        // 4. Manually build the CoalescedShuffleReaderStream
        let coalesced_stream = CoalescedShuffleReaderStream::new(
            input_stream,
            target_batch_size,
            None,
            &ExecutionPlanMetricsSet::new(),
            0,
        );

        // 5. Execute stream and collect results
        let output_batches = common::collect(Box::pin(coalesced_stream)).await?;

        // 6. Assertions
        // Assert A: Data total not lost (30 rows)
        let total_rows: usize = output_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 30);

        // Assert B: Batch count reduced (10 -> 3)
        assert_eq!(output_batches.len(), 3);

        // Assert C: Each batch size is correct (all should be 10)
        assert_eq!(output_batches[0].num_rows(), 10);
        assert_eq!(output_batches[1].num_rows(), 10);
        assert_eq!(output_batches[2].num_rows(), 10);

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_stream_remainder_flush() -> Result<()> {
        let schema = create_test_schema();
        // Create 10 small batch, each with 3 rows. Total 30 rows.
        let small_batch = create_test_batch();
        let batches = vec![small_batch.clone(); 10];

        let input_stream = MemoryStream::try_new(batches, schema.clone(), None)?;
        let input_stream = Box::pin(input_stream) as SendableRecordBatchStream;

        // Target set to 100 rows.
        // Because 30 < 100, it can never be filled. Must depend on the `finish()` mechanism to flush out these 30 rows at the end of the stream.
        let target_batch_size = 100;

        let coalesced_stream = CoalescedShuffleReaderStream::new(
            input_stream,
            target_batch_size,
            None,
            &ExecutionPlanMetricsSet::new(),
            0,
        );

        let output_batches = common::collect(Box::pin(coalesced_stream)).await?;

        // Assertions
        assert_eq!(output_batches.len(), 1); // Should only have 1 batch
        assert_eq!(output_batches[0].num_rows(), 30); // Should contain all 30 rows

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_stream_large_batch() -> Result<()> {
        let schema = create_test_schema();

        // 1. Create a large batch (20 rows)
        let big_batch = create_custom_test_batch(20);
        let batches = vec![big_batch.clone(); 10]; // Total 200 rows

        let input_stream = MemoryStream::try_new(batches, schema.clone(), None)?;
        let input_stream = Box::pin(input_stream) as SendableRecordBatchStream;

        // 2. Target set to small size, 10 rows
        let target_batch_size = 10;

        let coalesced_stream = CoalescedShuffleReaderStream::new(
            input_stream,
            target_batch_size,
            None,
            &ExecutionPlanMetricsSet::new(),
            0,
        );

        let output_batches = common::collect(Box::pin(coalesced_stream)).await?;

        // 3. Validation: It should not split the large batch, but directly output it
        // Coalescer will not split the batch if size > (max_batch_size / 2)
        assert_eq!(output_batches.len(), 10);
        assert_eq!(output_batches[0].num_rows(), 20);

        Ok(())
    }

    use futures::stream;

    #[tokio::test]
    async fn test_coalesce_stream_error_propagation() -> Result<()> {
        let schema = create_test_schema();
        let small_batch = create_test_batch(); // 3行

        // 1. Construct a stream with error
        let batches = vec![
            Ok(small_batch),
            Err(DataFusionError::Execution(
                "Network connection failed".to_string(),
            )),
        ];

        // 2. Construct a stream with error
        let stream = stream::iter(batches);
        let input_stream =
            Box::pin(RecordBatchStreamAdapter::new(schema.clone(), stream));

        // 3. Configure Coalescer
        let target_batch_size = 10;

        let coalesced_stream = CoalescedShuffleReaderStream::new(
            input_stream,
            target_batch_size,
            None,
            &ExecutionPlanMetricsSet::new(),
            0,
        );

        // 4. Execute stream
        let result = common::collect(Box::pin(coalesced_stream)).await;

        // 5. Validation
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Network connection failed")
        );

        Ok(())
    }

    #[test]
    fn broadcast_reader_aggregates_stats_across_upstream_partitions() {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));

        let locs: Vec<PartitionLocation> = (0..3)
            .map(|partition_id| PartitionLocation {
                partition_stats: PartitionStats::new(Some(100), Some(1), Some(1024)),
                ..test_location("j", 7, partition_id)
            })
            .collect();

        let reader = ShuffleReaderExec::try_new_broadcast(7, locs, schema, 3).unwrap();

        assert!(reader.broadcast);
        assert_eq!(reader.upstream_partition_count, 3);
        assert_eq!(reader.properties().partitioning.partition_count(), 1);
        assert_eq!(reader.partition[0].len(), 3);

        let stats = StatisticsContext::new()
            .compute(&reader, &StatisticsArgs::new().with_partition(Some(0)))
            .unwrap();
        assert_eq!(stats.num_rows.get_value().copied(), Some(300));
        assert_eq!(stats.total_byte_size.get_value().copied(), Some(3072));
    }

    #[test]
    fn broadcast_reader_rejects_out_of_range_partition_index() {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));
        let reader = ShuffleReaderExec::try_new_broadcast(7, vec![], schema, 3).unwrap();
        let err = StatisticsContext::new()
            .compute(&reader, &StatisticsArgs::new().with_partition(Some(1)))
            .unwrap_err();
        let msg = err.to_string();
        // DataFusion bounds-checks the partition index inside
        // `StatisticsContext::compute` before dispatching to the operator, so
        // this is upstream's assertion rather than the broadcast guard in
        // `partition_statistics`. Pin the index so the test still fails if the
        // out-of-range request stops being rejected.
        assert!(
            msg.contains("Invalid partition index: 1"),
            "unexpected error message: {msg}"
        );
    }

    #[tokio::test]
    async fn test_shuffle_reader_exec_display_with_coalesce_renders_k_of_m() -> Result<()>
    {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let coalesce = CoalescePlan {
            upstream_partition_count: 8,
            groups: vec![
                PartitionGroup {
                    upstream_indices: vec![0, 1, 2],
                },
                PartitionGroup {
                    upstream_indices: vec![3, 4],
                },
                PartitionGroup {
                    upstream_indices: vec![5, 6, 7],
                },
            ],
        };
        let exec = ShuffleReaderExec::try_new_coalesced(
            1,
            vec![vec![], vec![], vec![]],
            coalesce,
            schema,
            Partitioning::UnknownPartitioning(3),
        )?;
        // Exercise propagation through with_work_dir to verify the field survives a
        // builder chain (Self-literal propagation pitfall).
        let exec = exec.with_work_dir("/tmp".to_string());
        let s = format!(
            "{}",
            datafusion::physical_plan::displayable(&exec).indent(false)
        );
        assert!(
            s.contains(", coalesce: 3 of 8"),
            "expected ', coalesce: 3 of 8' annotation; got: {s}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesced_reader_partition_statistics_sums_concatenated_bytes()
    -> Result<()> {
        // Non-uniform group sizes [3,2] over M=5, with non-uniform per-partition
        // byte counts [10,20,30,40,50]. Distinct expected totals (60 vs 90) ensure
        // the wrong axis cannot accidentally produce the right result.
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let stage_id = 16;
        let bytes = [10u64, 20, 30, 40, 50];
        let rows_per_partition = [1u64, 2, 3, 4, 5];
        let m = bytes.len();
        let upstream =
            make_upstream_partitions_nonuniform(stage_id, &bytes, &rows_per_partition);
        let groups = vec![
            PartitionGroup {
                upstream_indices: vec![0, 1, 2],
            },
            PartitionGroup {
                upstream_indices: vec![3, 4],
            },
        ];
        let k = groups.len();
        let coalesce = CoalescePlan {
            upstream_partition_count: m as u32,
            groups: groups.clone(),
        };
        let k_shape: Vec<Vec<PartitionLocation>> = groups
            .iter()
            .map(|g| coalesce_upstream(&upstream, &g.upstream_indices))
            .collect();

        let exec = ShuffleReaderExec::try_new_coalesced(
            stage_id,
            k_shape,
            coalesce,
            schema,
            Partitioning::UnknownPartitioning(k),
        )?;

        // partition[0] = upstream [0,1,2] -> 10+20+30 = 60 bytes, 1+2+3 = 6 rows
        let stats0 = StatisticsContext::new()
            .compute(&exec, &StatisticsArgs::new().with_partition(Some(0)))?;
        assert_eq!(60, *stats0.total_byte_size.get_value().unwrap());
        assert_eq!(6, *stats0.num_rows.get_value().unwrap());
        // partition[1] = upstream [3,4] -> 40+50 = 90 bytes, 4+5 = 9 rows
        let stats1 = StatisticsContext::new()
            .compute(&exec, &StatisticsArgs::new().with_partition(Some(1)))?;
        assert_eq!(90, *stats1.total_byte_size.get_value().unwrap());
        assert_eq!(9, *stats1.num_rows.get_value().unwrap());
        Ok(())
    }
}

#[cfg(test)]
mod governor_tests {
    use super::*;
    use crate::execution_plans::test_util::{int32_batch, int32_schema, test_location};
    use crate::utils;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

    #[test]
    fn byte_permits_for_caps_at_budget() {
        // A block larger than the budget requests exactly the whole budget,
        // so it can only run when all other fetches have drained.
        assert_eq!(byte_permits_for(10, 100), 10);
        assert_eq!(byte_permits_for(500, 100), 100);
        // Never zero (a zero acquire is a no-op and would under-account).
        assert_eq!(byte_permits_for(0, 100), 1);
    }

    #[test]
    fn byte_permits_cap_is_nonzero_and_bounded() {
        assert_eq!(byte_permits_cap(0), 1);
        assert_eq!(byte_permits_cap(48 * 1024 * 1024), 48 * 1024 * 1024);
    }

    #[tokio::test]
    async fn governed_stream_releases_permits_on_drop() {
        let byte_sem = Arc::new(Semaphore::new(100));
        let req_sem = Arc::new(Semaphore::new(4));
        let addr_sem = Arc::new(Semaphore::new(2));

        let byte = byte_sem.clone().acquire_many_owned(30).await.unwrap();
        let req = req_sem.clone().acquire_owned().await.unwrap();
        let addr = addr_sem.clone().acquire_owned().await.unwrap();
        assert_eq!(byte_sem.available_permits(), 70);
        assert_eq!(req_sem.available_permits(), 3);
        assert_eq!(addr_sem.available_permits(), 1);

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let empty = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::empty(),
        )) as SendableRecordBatchStream;
        let governed = GovernedStream::new(empty, byte, req, addr);
        drop(governed);

        assert_eq!(byte_sem.available_permits(), 100);
        assert_eq!(req_sem.available_permits(), 4);
        assert_eq!(addr_sem.available_permits(), 2);
    }

    fn remote_location() -> PartitionLocation {
        test_location("test_job", 3, 5)
    }

    fn int_batch(value: i32) -> RecordBatch {
        int32_batch(&[value; 1024])
    }

    fn batch_stream(
        batches: impl Stream<Item = Result<RecordBatch>> + Send + 'static,
    ) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(int32_schema(), batches))
    }

    #[tokio::test]
    async fn remote_body_stream_pulls_batches_on_demand() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let pulled = Arc::new(AtomicUsize::new(0));
        let mut stream = batch_stream({
            let pulled = pulled.clone();
            futures::stream::iter(0..4).map(move |i| {
                pulled.fetch_add(1, Ordering::SeqCst);
                Ok(int_batch(i))
            })
        });

        // Opening a fetch receives only its first batch.
        let first = stream.next().await.transpose().unwrap();
        assert_eq!(pulled.load(Ordering::SeqCst), 1);

        let decoded_bytes = metrics::Count::new();
        let mut body =
            remote_body_stream(remote_location(), stream, first, decoded_bytes.clone());
        assert_eq!(pulled.load(Ordering::SeqCst), 1);

        // The first batch is served without reading further, and each later
        // batch is read from the wire only when the consumer asks for it.
        let mut expected_bytes = 0;
        for i in 0..4 {
            let batch = body.next().await.unwrap().unwrap();
            assert_eq!(batch, int_batch(i));
            assert_eq!(pulled.load(Ordering::SeqCst), i as usize + 1);
            expected_bytes += batch.get_array_memory_size();
        }
        assert!(body.next().await.is_none());
        assert_eq!(decoded_bytes.value(), expected_bytes);
    }

    #[tokio::test]
    async fn remote_body_stream_reports_mid_body_error_as_fetch_failed() {
        let mut stream = batch_stream(futures::stream::iter(vec![
            Ok(int_batch(1)),
            Err(DataFusionError::Execution("connection reset".to_string())),
        ]));
        let first = stream.next().await.transpose().unwrap();

        let mut body =
            remote_body_stream(remote_location(), stream, first, metrics::Count::new());
        let err = utils::collect_stream(&mut body).await.unwrap_err();

        match err {
            BallistaError::FetchFailed(executor_id, stage_id, partition_id, desc) => {
                assert_eq!(executor_id, "executor_1");
                assert_eq!(stage_id, 3);
                assert_eq!(partition_id, 5);
                assert!(desc.contains("connection reset"), "{desc}");
            }
            other => panic!("expected FetchFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn with_retry_succeeds_after_transient_failures() {
        use std::sync::atomic::{AtomicU8, Ordering};
        let calls = AtomicU8::new(0);
        let result: result::Result<u32, BallistaError> =
            with_retry(3, 0, is_retriable_fetch_error, || {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n < 2 {
                        Err(BallistaError::GrpcConnectionError("transient".to_string()))
                    } else {
                        Ok(42)
                    }
                }
            })
            .await;
        assert_eq!(result.unwrap(), 42);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn with_retry_gives_up_after_max_attempts() {
        use std::sync::atomic::{AtomicU8, Ordering};
        let calls = AtomicU8::new(0);
        let result: result::Result<u32, BallistaError> =
            with_retry(2, 0, is_retriable_fetch_error, || {
                calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    Err(BallistaError::GrpcConnectionError("always".to_string()))
                }
            })
            .await;
        assert!(result.is_err());
        // initial attempt + 2 retries = 3 calls
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn with_retry_does_not_retry_non_retriable() {
        use std::sync::atomic::{AtomicU8, Ordering};
        let calls = AtomicU8::new(0);
        let result: result::Result<u32, BallistaError> =
            with_retry(3, 0, is_retriable_fetch_error, || {
                calls.fetch_add(1, Ordering::SeqCst);
                async move { Err(BallistaError::General("deterministic".to_string())) }
            })
            .await;
        assert!(result.is_err());
        // A non-retriable error must not trigger any retry attempts.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
