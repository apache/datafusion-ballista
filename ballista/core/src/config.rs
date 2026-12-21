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
//

//! Ballista configuration

use crate::error::{BallistaError, Result};
use crate::execution_plans::DEFAULT_SHUFFLE_CHANNEL_CAPACITY;
use datafusion::arrow::ipc::CompressionType;
use datafusion::error::DataFusionError;
use datafusion::{
    arrow::datatypes::DataType, common::config_err, config::ConfigExtension,
};
use std::result;
use std::{collections::HashMap, fmt::Display};

/// Configuration key for setting the job name displayed in the web UI.
pub const BALLISTA_JOB_NAME: &str = "ballista.job.name";
/// Configuration key for standalone processing parallelism.
pub const BALLISTA_STANDALONE_PARALLELISM: &str = "ballista.standalone.parallelism";
/// Configuration key for the task scheduling policy of a standalone cluster.
pub const BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY: &str =
    "ballista.standalone.task_scheduling_policy";
/// Configuration key for disabling default cache extension node.
pub const BALLISTA_CACHE_NOOP: &str = "ballista.cache.noop";
/// Configuration key for maximum concurrent shuffle read requests.
pub const BALLISTA_SHUFFLE_READER_MAX_REQUESTS: &str =
    "ballista.shuffle.max_concurrent_read_requests";
/// Configuration key to force remote reads even for local partitions.
pub const BALLISTA_SHUFFLE_READER_FORCE_REMOTE_READ: &str =
    "ballista.shuffle.force_remote_read";
/// Configuration key controlling whether the tasks of a stage running on the
/// same executor share one fetch of each broadcast read. Enabled by default.
pub const BALLISTA_SHUFFLE_CACHE_BROADCAST_READS: &str =
    "ballista.shuffle.cache_broadcast_reads";
/// Configuration key to prefer Flight protocol for remote shuffle reads.
pub const BALLISTA_SHUFFLE_READER_REMOTE_PREFER_FLIGHT: &str =
    "ballista.shuffle.remote_read_prefer_flight";
/// Configuration key for the reduce-side in-flight-bytes governor budget.
pub const BALLISTA_SHUFFLE_READER_MAX_BYTES_IN_FLIGHT: &str =
    "ballista.shuffle.reader.max_bytes_in_flight";
/// Configuration key for the per-address in-flight block cap.
pub const BALLISTA_SHUFFLE_READER_MAX_BLOCKS_PER_ADDRESS: &str =
    "ballista.shuffle.reader.max_blocks_in_flight_per_address";
/// Configuration key for the assumed block size when partition stats lack a byte count.
pub const BALLISTA_SHUFFLE_READER_DEFAULT_BLOCK_SIZE: &str =
    "ballista.shuffle.reader.default_block_size_bytes";
/// Configuration key for the gRPC client HTTP/2 initial connection-level flow-control window.
pub const BALLISTA_CLIENT_INITIAL_CONNECTION_WINDOW_SIZE: &str =
    "ballista.client.initial_connection_window_size";
/// Configuration key for the gRPC client HTTP/2 initial stream-level flow-control window.
pub const BALLISTA_CLIENT_INITIAL_STREAM_WINDOW_SIZE: &str =
    "ballista.client.initial_stream_window_size";
/// max message size for gRPC clients
pub const BALLISTA_CLIENT_GRPC_MAX_MESSAGE_SIZE: &str =
    "ballista.client.grpc_max_message_size";
/// Configuration key for gRPC client connection timeout in seconds.
pub const BALLISTA_CLIENT_GRPC_CONNECT_TIMEOUT_SECONDS: &str =
    "ballista.client.grpc_connect_timeout_seconds";
/// Configuration key for gRPC client request timeout in seconds.
pub const BALLISTA_CLIENT_GRPC_TIMEOUT_SECONDS: &str =
    "ballista.client.grpc_timeout_seconds";
/// Configuration key for TCP keep-alive interval for gRPC clients in seconds.
pub const BALLISTA_CLIENT_GRPC_TCP_KEEPALIVE_SECONDS: &str =
    "ballista.client.grpc_tcp_keepalive_seconds";
/// Configuration key for HTTP/2 keep-alive interval for gRPC clients in seconds.
pub const BALLISTA_CLIENT_GRPC_HTTP2_KEEPALIVE_INTERVAL_SECONDS: &str =
    "ballista.client.grpc_http2_keepalive_interval_seconds";
/// Should client employ pull or push job tracking strategy
pub const BALLISTA_CLIENT_PULL: &str = "ballista.client.pull";
/// Should client use tls connection
pub const BALLISTA_CLIENT_USE_TLS: &str = "ballista.client.use_tls";
/// Number of retries for IO operations in the Ballista client
pub const BALLISTA_CLIENT_IO_RETRIES_TIMES: &str = "ballista.client.io_retries_times";
/// Wait time in milliseconds between IO retries in the Ballista client
pub const BALLISTA_CLIENT_IO_RETRY_WAIT_TIME_MS: &str =
    "ballista.client.io_retry_wait_time_ms";
/// Enables adaptive query planning
pub const BALLISTA_ADAPTIVE_PLANNER_ENABLED: &str = "ballista.planner.adaptive.enabled";
/// Lets the adaptive planner run a repeated subplan's stage once and have
/// every consumer read the same shuffle output (Spark's `ReuseExchange`).
pub const BALLISTA_REUSE_EXCHANGE_ENABLED: &str =
    "ballista.planner.reuse_exchange.enabled";
/// Configuration key for sort shuffle target batch size in rows.
pub const BALLISTA_SHUFFLE_SORT_BASED_BATCH_SIZE: &str =
    "ballista.shuffle.sort_based.batch_size";
/// Configuration key for shuffle writer bounded-channel capacity.
pub const BALLISTA_SHUFFLE_WRITER_CHANNEL_CAPACITY: &str =
    "ballista.shuffle.writer_channel_capacity";
/// Configuration key for the per-task buffered-bytes budget at which the
/// sort shuffle writer spills its in-memory batches to disk. Set to 0 to
/// disable the per-task budget and spill only under memory-pool pressure.
pub const BALLISTA_SHUFFLE_SORT_BASED_MEMORY_LIMIT_PER_TASK_BYTES: &str =
    "ballista.shuffle.sort_based.memory_limit_per_task_bytes";
/// Configuration key for the byte-size threshold below which a hash join's
/// smaller side is promoted to `CollectLeft` and lowered via the broadcast
/// pattern in the distributed planner. It also caps null-aware anti joins with
/// a known build size because they require single-task `CollectLeft` execution.
/// Set to `0` to disable promotion and reject null-aware anti joins.
pub const BALLISTA_BROADCAST_JOIN_THRESHOLD_BYTES: &str =
    "ballista.optimizer.broadcast_join_threshold_bytes";

/// Configuration key for the row-count threshold below which a hash join's
/// smaller side is promoted to `CollectLeft` and lowered via the broadcast
/// pattern. Used as a fallback when byte-size statistics are unavailable.
/// Set to `0` to disable promotion via the row-count path.
pub const BALLISTA_BROADCAST_JOIN_THRESHOLD_ROWS: &str =
    "ballista.optimizer.broadcast_join_threshold_rows";

/// Configuration key for the maximum per-partition hash-join build-side bytes
/// permitted for a Partitioned hash join under AQE. When a build partition
/// exceeds this, the join falls back to SortMergeJoin (spillable). Defaults to
/// 64 MiB. `0` disables the check (hash join is used regardless of build size);
/// because AQE does not consult `datafusion.optimizer.prefer_hash_join`, that
/// also makes SortMergeJoin unreachable for a Partitioned join.
pub const BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES: &str =
    "ballista.optimizer.hash_join_max_build_partition_bytes";

/// Configuration key controlling whether AQE stages a join's prospective build
/// side as its own shuffle before deciding how to run the join. When a build
/// side's size is only an estimate and the probe side is far larger, shuffling
/// both sides commits to the expensive shuffle before any measurement exists.
/// With this enabled the planner shuffles the smaller side alone, reads back
/// its measured size, and only then chooses broadcast or repartition. Enabled
/// by default; set to `false` to always shuffle both sides at once.
pub const BALLISTA_STAGE_BUILD_SIDE: &str = "ballista.optimizer.stage_build_side";

/// Configuration key for how many times larger the probe side must be before
/// AQE stages a join's build side on its own. Staging serialises two shuffles
/// that would otherwise run concurrently, so the deferral costs at most the
/// smaller side's runtime; this ratio is what bounds the cost of being wrong.
/// Only consulted when `ballista.optimizer.stage_build_side` is enabled.
pub const BALLISTA_STAGE_BUILD_SIDE_MIN_PROBE_RATIO: &str =
    "ballista.optimizer.stage_build_side_min_probe_ratio";

/// Configuration key for how far over `broadcast_join_threshold_bytes` an
/// *estimated* build side may sit and still be worth measuring. Past this
/// multiple the side is large on any reading and no measurement brings it back
/// under budget, so it is shuffled without the extra round trip. Only consulted
/// when `ballista.optimizer.stage_build_side` is enabled.
pub const BALLISTA_STAGE_BUILD_SIDE_MAX_ESTIMATE_MULTIPLE: &str =
    "ballista.optimizer.stage_build_side_max_estimate_multiple";

/// Configuration key controlling the logical rewrite of uncorrelated
/// `NOT IN (subquery)` filter predicates into a plain anti join plus a
/// one-row count aggregate. The rewrite avoids DataFusion's null-aware hash
/// join, which Ballista must otherwise execute in a single task. Enabled by
/// default; set to `false` to keep the null-aware join and its single-task
/// lowering.
pub const BALLISTA_NOT_IN_SUBQUERY_REWRITE: &str =
    "ballista.optimizer.not_in_subquery_rewrite";

/// Configuration key controlling whether semi and anti joins are pushed below
/// inner joins and projections during logical optimization, so they
/// filter one join input instead of the joined result. Enabled by default.
pub const BALLISTA_SEMI_JOIN_PUSHDOWN: &str = "ballista.optimizer.semi_join_pushdown";

/// Configuration key controlling whether an inner join against a small,
/// selectively filtered dimension table also adds a semi join against that
/// dimension below the joins between it and the table its key comes from.
/// Enabled by default.
pub const BALLISTA_SEMI_JOIN_REDUCTION: &str = "ballista.optimizer.semi_join_reduction";

/// Configuration key controlling whether scan files are pruned by statistics
/// during planning and the surviving files are spread evenly over the scan's
/// file groups. Enabled by default; set to `false` to leave file groups as
/// DataFusion built them.
pub const BALLISTA_BALANCE_SCAN_FILE_GROUPS: &str =
    "ballista.optimizer.balance_scan_file_groups";

/// Enable cross-stage hash-join runtime filters (AQE only).
pub const BALLISTA_RUNTIME_FILTER_ENABLED: &str =
    "ballista.planner.runtime_filter.enabled";

/// Configuration key to enable AQE coalesce-shuffle-partitions rule.
/// Disabled by default — opt in when the workload benefits from larger
/// downstream tasks more than from preserved parallelism.
pub const BALLISTA_COALESCE_ENABLED: &str = "ballista.planner.coalesce.enabled";
/// Configuration key to enable AQE propagate empty exec rule.
/// This could benefit the workload by injecting EmptyExec in the plan (i.e during joins)
pub const BALLISTA_PROPAGATE_EMPTY_ENABLED: &str =
    "ballista.planner.propagate_empty.enabled";
/// Configuration key to enable the AQE `ParallelWindowRule`, which rewrites
/// bounded-RANGE-frame windows into a distributed range-shuffle so BWAG's
/// single-partition constraint isn't a serial bottleneck. Opt-in.
pub const BALLISTA_PARALLEL_WINDOW_ENABLED: &str =
    "ballista.planner.parallel_window.enabled";
/// Configuration key for the target post-coalesce partition byte size (bytes).
/// Mirrors Spark's `spark.sql.adaptive.advisoryPartitionSizeInBytes`.
pub const BALLISTA_COALESCE_TARGET_PARTITION_BYTES: &str =
    "ballista.planner.coalesce.target_partition_bytes";
/// Configuration key for the small-partition merge factor (Spark legacy semantics).
pub const BALLISTA_COALESCE_SMALL_PARTITION_FACTOR: &str =
    "ballista.planner.coalesce.small_partition_factor";
/// Configuration key for the merged-partition early-flush factor (Spark legacy semantics).
pub const BALLISTA_COALESCE_MERGED_PARTITION_FACTOR: &str =
    "ballista.planner.coalesce.merged_partition_factor";
/// Configuration key for enabling the AQE dynamic join-selection rule.
/// When disabled, `SelectJoinRule` is a no-op and `DynamicJoinSelectionExec`
/// nodes are left in the plan (which will fail at execution — disable only for debugging).
pub const BALLISTA_ADAPTIVE_JOIN_ENABLED: &str = "ballista.planner.adaptive_join.enabled";
/// Configuration key to enable chaos-monkey execution injection for robustness testing.
pub const BALLISTA_CHAOS_EXECUTION_ENABLED: &str =
    "ballista.testing.chaos_execution.enabled";
/// Configuration key for the per-node failure probability used by chaos-monkey execution.
pub const BALLISTA_CHAOS_EXECUTION_PROBABILITY: &str =
    "ballista.testing.chaos_execution.probability";
/// Configuration key controlling the fault type injected by chaos-monkey execution.
/// Valid values: `"transient"` (IoError), `"fatal"` (Execution error), `"panic"`, `"delay"`.
pub const BALLISTA_CHAOS_EXECUTION_FAULT_TYPE: &str =
    "ballista.testing.chaos_execution.fault_type";
/// Configuration key for the optional RNG seed used by chaos-monkey execution.
/// An empty string (default) means non-deterministic; set to a `u64` value for reproducibility.
pub const BALLISTA_CHAOS_EXECUTION_SEED: &str = "ballista.testing.chaos_execution.seed";
/// Configuration key for the compression codec used in the shuffle write process
/// Valid values are: none, lz4, zstd
pub const BALLISTA_SHUFFLE_COMPRESSION_CODEC: &str = "ballista.shuffle.compression.codec";
/// Configuration key controlling whether shuffle writers sketch the distinct
/// counts of their hash-partitioning key columns for the adaptive planner.
pub const BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS: &str =
    "ballista.shuffle.collect_distinct_counts";
/// Configuration key for the precision of the HyperLogLog sketches that
/// [`BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS`] collects.
pub const BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS_PRECISION: &str =
    "ballista.shuffle.collect_distinct_counts_precision";

/// Configuration key for the scheduler's per-task partition-slice cap.
pub const BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK: &str =
    "ballista.scheduler.max_partitions_per_task";

/// Configuration key controlling whether the scheduler plans a session's jobs
/// with the file statistics cache it shares across sessions. Enabled by
/// default; set to `false` to keep the session's jobs off the shared cache.
pub const BALLISTA_SCHEDULER_SHARE_FILE_STATISTICS_CACHE: &str =
    "ballista.scheduler.share_file_statistics_cache";

/// Configuration key selecting how a job's stages exchange data. See
/// [`ExecutionMode`] for the values.
pub const BALLISTA_EXECUTION_MODE: &str = "ballista.execution.mode";

/// Configuration key for the regular expression that marks a configuration
/// key as naming a secret. The values of matching keys are redacted wherever
/// Ballista logs or serves a session configuration. Like Spark's
/// `spark.redaction.regex`.
pub const BALLISTA_REDACTION_REGEX: &str = "ballista.redaction.regex";

/// Default for [`BALLISTA_REDACTION_REGEX`]. A key is sensitive if any part of
/// it matches, ignoring case.
pub const DEFAULT_REDACTION_REGEX: &str =
    "(?i)secret|password|token|credential|access[._-]?key|api[_-]?key|private[_-]?key";

/// Configuration key for how many batches each output partition of a
/// pipelined stage buffers before its producer waits for the consumer.
pub const BALLISTA_PIPELINED_QUEUE_CAPACITY: &str = "ballista.pipelined.queue_capacity";

/// Configuration key for how long a pipelined fetch waits for its producer task
/// to start on the executor before failing.
pub const BALLISTA_PIPELINED_REGISTRATION_TIMEOUT_SECONDS: &str =
    "ballista.pipelined.registration_timeout_seconds";

/// Configuration key for the HTTP/2 stream window of the connections that
/// pipelined readers share, in bytes.
pub const BALLISTA_PIPELINED_STREAM_WINDOW_BYTES: &str =
    "ballista.pipelined.stream_window_bytes";

/// The largest flow-control window HTTP/2 allows, for a stream or a
/// connection.
pub const HTTP2_MAX_WINDOW_BYTES: u32 = (1 << 31) - 1;

/// The smallest stream window HTTP/2 starts from.
const HTTP2_DEFAULT_WINDOW_BYTES: u32 = 65_535;

/// Configuration key to enable AQE optimize-skewed-join rule (Spark's
/// `OptimizeSkewedJoin`). Disabled by default — opt in for workloads where
/// per-key skew creates straggler tasks on join inputs.
pub const BALLISTA_SKEW_JOIN_ENABLED: &str = "ballista.planner.skew_join.enabled";
/// Multiplier over the per-side median below which a partition is not
/// considered skewed. Mirrors Spark's
/// `spark.sql.adaptive.skewJoin.skewedPartitionFactor`.
pub const BALLISTA_SKEW_JOIN_SKEWED_PARTITION_FACTOR: &str =
    "ballista.planner.skew_join.skewed_partition_factor";
/// Absolute byte threshold below which a partition is never split, even when
/// the ratio-to-median qualifies. Mirrors Spark's
/// `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`.
pub const BALLISTA_SKEW_JOIN_PARTITION_THRESHOLD_BYTES: &str =
    "ballista.planner.skew_join.partition_threshold_bytes";
/// Advisory target sub-shard byte size used by the bin-packer when splitting
/// a skewed partition's per-mapper outputs. Decoupled from the coalesce
/// target so the two rules can be tuned independently.
pub const BALLISTA_SKEW_JOIN_ADVISORY_PARTITION_BYTES: &str =
    "ballista.planner.skew_join.advisory_partition_bytes";
/// Tail-merge factor: a trailing sub-shard whose size is below
/// `small_partition_factor * advisory` folds back into its predecessor
/// (Spark's `splitSizeListByTargetSize` legacy).
pub const BALLISTA_SKEW_JOIN_SMALL_PARTITION_FACTOR: &str =
    "ballista.planner.skew_join.small_partition_factor";

/// Result type for configuration parsing operations.
pub type ParseResult<T> = result::Result<T, String>;
use std::sync::LazyLock;

static CONFIG_ENTRIES: LazyLock<HashMap<String, ConfigEntry>> = LazyLock::new(|| {
    let entries = vec![
        ConfigEntry::new(BALLISTA_JOB_NAME.to_string(),
                         "Sets the job name that will appear in the web user interface for any submitted jobs".to_string(),
                         DataType::Utf8, None),
        ConfigEntry::new(BALLISTA_STANDALONE_PARALLELISM.to_string(),
                         "Number of vcores advertised by the standalone in-process executor.".to_string(),
                         DataType::UInt16, Some(std::thread::available_parallelism().map(|v| v.get()).unwrap_or(1).to_string()))
            .with_doc_default("number of available CPU cores"),
        ConfigEntry::new(BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY.to_string(),
                         "Task scheduling policy of a standalone in-process cluster: `pull-staged`, where the executor polls the scheduler for work, or `push-staged`, where the scheduler pushes tasks to the executor. `ballista.execution.mode = pipelined` always uses `push-staged`.".to_string(),
                         DataType::Utf8, Some(TaskSchedulingPolicy::PullStaged.to_string())),
        ConfigEntry::new(BALLISTA_CACHE_NOOP.to_string(),
                         "When true (the default), DataFrame::cache() does nothing. When false, the first action on a cached DataFrame materializes it in the cluster, and later actions read it back instead of recomputing it".to_string(),
                         DataType::Boolean,
                         Some((true).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_READER_MAX_REQUESTS.to_string(),
                         "Maximum concurrent requests shuffle reader can process".to_string(),
                         DataType::UInt64,
                         Some((64).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_READER_FORCE_REMOTE_READ.to_string(),
                         "Forces the shuffle reader to always read partitions via the Arrow Flight client, even when partitions are local to the node.".to_string(),
                         DataType::Boolean,
                         Some((false).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_CACHE_BROADCAST_READS.to_string(),
                         "Lets the tasks on an executor share one fetch of each broadcast shuffle read (the build side of a broadcast hash join): the first task fetches and decodes it, the others reuse the batches. Without it every task fetches the whole build side, which at high partition counts multiplies the fetches by the number of tasks. Set to false to fetch per task.".to_string(),
                         DataType::Boolean,
                         Some((true).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_READER_REMOTE_PREFER_FLIGHT.to_string(),
                         "Forces the shuffle reader to use flight reader instead of block reader for remote read. Block reader usually has better performance and resource utilization".to_string(),
                         DataType::Boolean,
                         Some((false).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_READER_MAX_BYTES_IN_FLIGHT.to_string(),
                         "Reduce-side shuffle governor: maximum total in-flight bytes across concurrent remote partition fetches. Mirrors Spark's spark.reducer.maxSizeInFlight. Values above 4 GiB are clamped to 4 GiB (u32 semaphore limit).".to_string(),
                         DataType::UInt64,
                         Some((50331648).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_READER_MAX_BLOCKS_PER_ADDRESS.to_string(),
                         "Reduce-side shuffle governor: maximum concurrent in-flight partition fetches to a single executor address.".to_string(),
                         DataType::UInt64,
                         Some((128).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_READER_DEFAULT_BLOCK_SIZE.to_string(),
                         "Assumed per-partition byte size charged to the shuffle governor when partition stats carry no byte count.".to_string(),
                         DataType::UInt64,
                         Some((1048576).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_INITIAL_CONNECTION_WINDOW_SIZE.to_string(),
                         "HTTP/2 initial connection-level flow-control window for gRPC data-plane clients, in bytes. Should be >= the shuffle governor byte budget so the governor, not the transport window, is the binding backpressure. 0 leaves the tonic default.".to_string(),
                         DataType::UInt64,
                         Some((67108864).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_INITIAL_STREAM_WINDOW_SIZE.to_string(),
                         "HTTP/2 initial stream-level flow-control window for gRPC data-plane clients, in bytes. 0 leaves the tonic default.".to_string(),
                         DataType::UInt64,
                         Some((16777216).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_GRPC_MAX_MESSAGE_SIZE.to_string(),
                         "Configuration for max message size in gRPC clients".to_string(),
                         DataType::UInt64,
                         Some((16 * 1024 * 1024).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_GRPC_CONNECT_TIMEOUT_SECONDS.to_string(),
                         "Connection timeout for gRPC client in seconds".to_string(),
                         DataType::UInt64,
                         Some((20).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_GRPC_TIMEOUT_SECONDS.to_string(),
                         "Request timeout for gRPC client in seconds".to_string(),
                         DataType::UInt64,
                         Some((20).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_GRPC_TCP_KEEPALIVE_SECONDS.to_string(),
                         "TCP keep-alive interval for gRPC client in seconds (0 disables)".to_string(),
                         DataType::UInt64,
                         Some((3600).to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_GRPC_HTTP2_KEEPALIVE_INTERVAL_SECONDS.to_string(),
                         "HTTP/2 keep-alive interval for gRPC client in seconds".to_string(),
                         DataType::UInt64,
                         Some((300).to_string())),
        ConfigEntry::new(BALLISTA_ADAPTIVE_PLANNER_ENABLED.to_string(),
                         "Enables Adaptive Query Planning: joins and partition counts are \
                         chosen from measured runtime statistics instead of planning-time \
                         estimates. Set to false to use the static distributed planner.".to_string(),
                         DataType::Boolean,
                         Some(true.to_string())),
        ConfigEntry::new(BALLISTA_REUSE_EXCHANGE_ENABLED.to_string(),
                         "With adaptive query planning, runs the stage of a subplan that \
                         appears more than once in a query, such as a common table \
                         expression read twice, only once. Every reader of the subplan \
                         reads the same shuffle output.".to_string(),
                         DataType::Boolean,
                         Some(true.to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_SORT_BASED_BATCH_SIZE.to_string(),
                         "Target batch size in rows for coalescing small batches in sort shuffle".to_string(),
                         DataType::UInt64,
                         Some((8192).to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_WRITER_CHANNEL_CAPACITY.to_string(),
                         "Bounded channel capacity for async-to-blocking I/O bridge in shuffle writer".to_string(),
                         DataType::UInt32,
                         Some(DEFAULT_SHUFFLE_CHANNEL_CAPACITY.to_string())),
        ConfigEntry::new(BALLISTA_SHUFFLE_SORT_BASED_MEMORY_LIMIT_PER_TASK_BYTES.to_string(),
                         "Per-task buffered-bytes budget at which the sort shuffle writer spills its \
                         in-memory batches to disk. Counted independently of the runtime memory pool, so \
                         spilling kicks in even when the pool is unbounded. Total worst-case sort shuffle \
                         memory per executor is approximately vcores * this value. Set to 0 to disable the \
                         per-task budget and rely solely on runtime memory-pool pressure to trigger spilling; \
                         this is safe only with a bounded memory pool, otherwise the writer never spills and \
                         may run out of memory.".to_string(),
                         DataType::UInt64,
                         Some((256 * 1024 * 1024).to_string())),
        ConfigEntry::new(BALLISTA_BROADCAST_JOIN_THRESHOLD_BYTES.to_string(),
                         "Byte-size threshold below which a hash join's smaller side is \
                          promoted to CollectLeft and lowered via the broadcast pattern. \
                          Governs broadcast selection under both the static distributed \
                          planner and adaptive query planning (AQE). It also caps \
                          null-aware anti joins with a known build size because they require \
                          single-task CollectLeft execution. Set to 0 to disable promotion \
                          and reject null-aware anti joins.".to_string(),
                         DataType::UInt64,
                         Some((128 * 1024 * 1024).to_string())),
        ConfigEntry::new(BALLISTA_BROADCAST_JOIN_THRESHOLD_ROWS.to_string(),
                         "Row-count threshold below which a hash join's smaller side is \
                          promoted to CollectLeft and lowered via the broadcast pattern, \
                          used as a fallback when byte-size statistics are unavailable. \
                          Applies to adaptive query planning (AQE). Set to 0 to disable \
                          promotion via the row-count path.".to_string(),
                         DataType::UInt64,
                         Some((1_000_000).to_string())),
        ConfigEntry::new(BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES.to_string(),
                         "Maximum per-partition hash-join build-side bytes for a Partitioned \
                         hash join under AQE. A build partition larger than this falls back to \
                         SortMergeJoin (spillable). Defaults to 64 MiB; 0 disables the check, \
                         which makes AQE use a hash join regardless of build size.".to_string(),
                         DataType::UInt64,
                         Some((64 * 1024 * 1024).to_string())),
        ConfigEntry::new(BALLISTA_STAGE_BUILD_SIDE.to_string(),
                         "Stages a join's prospective build side as its own shuffle before \
                          choosing the join strategy. Applies only when that side's size is \
                          an estimate rather than a measurement, and the probe side is far \
                          larger: an exact size over the broadcast budget is a fact that no \
                          further measurement can change. Lets AQE measure the build side and \
                          pick a broadcast join instead of committing to a full shuffle of \
                          the probe side up front. Set to false to always shuffle both sides \
                          at once.".to_string(),
                         DataType::Boolean,
                         Some(true.to_string())),
        ConfigEntry::new(BALLISTA_STAGE_BUILD_SIDE_MIN_PROBE_RATIO.to_string(),
                         "How many times larger the probe side must be before AQE stages a \
                          join's build side on its own. Staging serialises two shuffles that \
                          would otherwise run concurrently, so the deferral costs at most the \
                          smaller side's runtime; this ratio bounds the cost of being wrong. \
                          Only consulted when stage_build_side is enabled, and only for build \
                          sides whose size is an estimate rather than a measurement.".to_string(),
                         DataType::UInt64,
                         Some((10).to_string())),
        ConfigEntry::new(BALLISTA_STAGE_BUILD_SIDE_MAX_ESTIMATE_MULTIPLE.to_string(),
                         "How far over broadcast_join_threshold_bytes an estimated build side \
                          may sit and still be worth measuring. Past this multiple the side is \
                          large on any reading and no measurement brings it back under budget, \
                          so it is shuffled without the extra round trip. Only consulted when \
                          stage_build_side is enabled, and only for build sides whose size is \
                          an estimate rather than a measurement.".to_string(),
                         DataType::UInt64,
                         Some((32).to_string())),
        ConfigEntry::new(BALLISTA_NOT_IN_SUBQUERY_REWRITE.to_string(),
                         "Rewrites uncorrelated NOT IN (subquery) filter predicates into a \
                         plain anti join plus a one-row count aggregate during logical \
                         optimization. The rewrite avoids DataFusion's null-aware hash join, \
                         which Ballista must otherwise execute in a single task. Set to false \
                         to keep the null-aware join and its single-task lowering.".to_string(),
                         DataType::Boolean,
                         Some("true".to_string())),
        ConfigEntry::new(BALLISTA_SEMI_JOIN_PUSHDOWN.to_string(),
                         "Pushes semi and anti joins (from IN, EXISTS and NOT EXISTS subqueries) \
                         below inner joins and projections during logical optimization, \
                         onto the join input that holds their keys. The subquery then filters \
                         that input before it is joined and shuffled, instead of filtering the \
                         joined result. Set to false to leave semi and anti joins where subquery \
                         decorrelation placed them.".to_string(),
                         DataType::Boolean,
                         Some("true".to_string())),
        ConfigEntry::new(BALLISTA_SEMI_JOIN_REDUCTION.to_string(),
                         "For an inner join against a dimension table filtered by equality, IN \
                         or LIKE predicates on literals (such as a nation or part type), also \
                         semi-joins the dimension with the table the join key comes from, below \
                         the other joins in between. The filter then removes rows before they \
                         are joined and shuffled, like Spark's runtime filters. Only dimensions \
                         estimated at no more than ballista.optimizer.broadcast_join_threshold_rows \
                         rows are used (0 disables the reduction). Set to false to apply such \
                         filters only at the join that names them.".to_string(),
                         DataType::Boolean,
                         Some("true".to_string())),
        ConfigEntry::new(BALLISTA_BALANCE_SCAN_FILE_GROUPS.to_string(),
                         "Prunes scan files using their Parquet statistics while planning and \
                         deals the remaining files round-robin over the scan's file groups. \
                         DataFusion builds file groups before any predicate is applied, so when \
                         files are clustered by the filtered column (for example a date range \
                         over date-partitioned files) the files that survive pruning land in a \
                         few neighbouring groups and only those tasks have work to do. Set to \
                         false to keep the file groups as DataFusion built them.".to_string(),
                         DataType::Boolean,
                         Some("true".to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_PULL.to_string(),
                         "Should client employ pull or push job tracking. In pull mode client will make a request to server in the loop, until job finishes. Pull mode is kept for legacy clients.".to_string(),
                         DataType::Boolean,
                         Some(false.to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_USE_TLS.to_string(),
                         "Should connection between client, scheduler, and executors use TLS.".to_string(),
                         DataType::Boolean,
                         Some(false.to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_IO_RETRIES_TIMES.to_string(),
                         "Number of retries for IO operations in the Ballista client.".to_string(),
                         DataType::UInt16,
                         Some(3.to_string())),
        ConfigEntry::new(BALLISTA_CLIENT_IO_RETRY_WAIT_TIME_MS.to_string(),
                         "Wait time in milliseconds between IO retries in the Ballista client.".to_string(),
                         DataType::UInt64,
                         Some(3000.to_string())),
        ConfigEntry::new(BALLISTA_RUNTIME_FILTER_ENABLED.to_string(),
                         "Enables bounded distributed runtime filters for AQE inner and semi hash joins.".to_string(),
                         DataType::Boolean, Some(false.to_string())),
        ConfigEntry::new(BALLISTA_COALESCE_ENABLED.to_string(),
                         "Enables the AQE coalesce-shuffle-partitions rule. \
                          Disabled by default — opt in when fewer/larger \
                          downstream tasks matter more than parallelism.".to_string(),
                         DataType::Boolean,
                         Some(false.to_string())),
        ConfigEntry::new(BALLISTA_PROPAGATE_EMPTY_ENABLED.to_string(),
                        "Enables the AQE propagate-empty-relation rule. Injects EmptyExec \
                        into the plan where an input is known to be empty, such as one side \
                        of a join, allowing downstream work to be skipped.".to_string(),
                        DataType::Boolean,
                        Some(true.to_string())),
        ConfigEntry::new(BALLISTA_PARALLEL_WINDOW_ENABLED.to_string(),
                        "Enables the AQE parallel-window rule (ParallelWindowRule), which \
                        rewrites bounded-RANGE-frame windows into a distributed range-shuffle \
                        so BoundedWindowAggExec's single-partition constraint is not a serial \
                        bottleneck. Disabled by default — opt in when the workload contains \
                        matching window shapes.".to_string(),
                        DataType::Boolean,
                        Some(false.to_string())),
        ConfigEntry::new(
            BALLISTA_COALESCE_TARGET_PARTITION_BYTES.to_string(),
            "Target post-coalesce partition size in bytes. Mirrors Spark's \
             advisoryPartitionSizeInBytes."
                .to_string(),
            DataType::UInt64,
            Some((64 * 1024 * 1024_usize).to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_COALESCE_SMALL_PARTITION_FACTOR.to_string(),
            "A coalesced partition smaller than target_partition_bytes times this \
             factor counts as small and is merged into its neighbour. Mirrors \
             Spark's legacy coalesce semantics."
                .to_string(),
            DataType::Float64,
            Some("0.2".to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_COALESCE_MERGED_PARTITION_FACTOR.to_string(),
            "Two adjacent partitions are merged when their combined size is below \
             target_partition_bytes times this factor. Mirrors Spark's legacy \
             coalesce semantics."
                .to_string(),
            DataType::Float64,
            Some("1.2".to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_ADAPTIVE_JOIN_ENABLED.to_string(),
            "Enables the AQE dynamic join-selection rule (SelectJoinRule). \
             When true (default), DynamicJoinSelectionExec nodes are resolved to \
             concrete HashJoin or CollectLeft join implementations at runtime. \
             Disable only for debugging.".to_string(),
            DataType::Boolean,
            Some(true.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_CHAOS_EXECUTION_ENABLED.to_string(),
            "Enables chaos-monkey execution injection for robustness testing. \
             When true, ChaosExec is inserted at a random point in the plan \
             once per optimize call.".to_string(),
            DataType::Boolean,
            Some(false.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_CHAOS_EXECUTION_PROBABILITY.to_string(),
            "Failure probability (0.0–1.0) passed to ChaosExec when \
             chaos execution is enabled.".to_string(),
            DataType::Float64,
            Some("0.25".to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_CHAOS_EXECUTION_FAULT_TYPE.to_string(),
            "Fault type injected by chaos-monkey execution. \
             \"transient\": IoError (retryable); \"fatal\": Execution error (non-retryable); \
             \"panic\": panics the task thread; \
             \"delay\" or \"delay:N\": sleeps N ms per batch with no error (default N=1).".to_string(),
            DataType::Utf8,
            Some("transient".to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_CHAOS_EXECUTION_SEED.to_string(),
            "Optional u64 seed for the chaos RNG. \
             Empty string (default) means non-deterministic; set to a numeric value \
             to get reproducible fault injection across runs.".to_string(),
            DataType::Utf8,
            Some("".to_string()),
        )
        .with_doc_default("(empty)"),
        ConfigEntry::new(
            BALLISTA_SHUFFLE_COMPRESSION_CODEC.to_string(),
            "Compression codec used for shuffle data written to disk and \
            sent between executors. Possible values: none, lz4, zstd. \
            zstd (level 1) writes shuffle files about half the size of lz4 for \
            little extra CPU, which matters most when shuffles cross the network".to_string(),
            DataType::Utf8,
            Some("zstd".to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS.to_string(),
            "Sketch the approximate distinct count of each hash-partitioning key \
             column with HyperLogLog while writing shuffle output, so the adaptive \
             planner can estimate join cardinalities downstream of the shuffle. \
             Costs hashing every key value on the write path and one sketch per \
             key column in each task's status update (at most about 2 KiB with \
             the default precision).".to_string(),
            DataType::Boolean,
            Some(true.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS_PRECISION.to_string(),
            "Precision of the HyperLogLog sketches that \
             `ballista.shuffle.collect_distinct_counts` collects, from 4 to 16 \
             (values outside that range are clamped). A sketch has \
             2^precision registers, sent at 4 bits each, and a standard error of \
             about 1.04 / 2^(precision / 2): 10 is 512 B and 3.3%, 12 is 2 KiB \
             and 1.6%, 14 is 8 KiB and 0.8%. The scheduler keeps one sketch per \
             key column for every task of a stage, so lower it for stages with \
             many thousands of tasks.".to_string(),
            DataType::UInt16,
            Some(crate::hll::DEFAULT_PRECISION.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK.to_string(),
            "Upper bound on the number of input partitions packed into a single \
             task's `partition_slice`. `0` (default) means unbounded — the \
             scheduler fills each task up to the executor's free vcore count. \
             `1` means one task per input partition. Does not apply to collapse \
             stages, which must pack their full pending queue into a single \
             task for correctness."
                .to_string(),
            DataType::UInt64,
            Some(0.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SCHEDULER_SHARE_FILE_STATISTICS_CACHE.to_string(),
            "Shares one file statistics cache across all jobs the scheduler \
             plans, so a job reuses the statistics earlier jobs read from Parquet \
             footers instead of reading every footer again. A cached entry is \
             only used while the file's size and modification time still match, \
             which misses a file rewritten in place without changing either. Set \
             to false to keep this session's jobs off the shared cache."
                .to_string(),
            DataType::Boolean,
            Some(true.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_REDACTION_REGEX.to_string(),
            "Regular expression that marks a configuration key as naming a \
             secret. The values of matching keys are redacted in log lines, in \
             the scheduler's `/api/job/{job_id}/config` response and in the \
             event log. It is matched against the key only, and any part of \
             the key may match. It is a session setting, so a client can \
             widen or narrow it, and even turn redaction off, for its own jobs."
                .to_string(),
            DataType::Utf8,
            Some(DEFAULT_REDACTION_REGEX.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_EXECUTION_MODE.to_string(),
            "How a job's stages exchange data. `staged` runs stages one after \
             another and passes data between them through shuffle files. \
             `pipelined` (experimental) places every task of the job up front \
             and streams record batches between stages over Arrow Flight. It \
             has lower latency, but a failed task fails the job instead of \
             being retried, and a job waits until it can reserve the vcores \
             of its widest stage all at once. `pipelined` requires push-staged \
             scheduling."
                .to_string(),
            DataType::Utf8,
            Some(ExecutionMode::Staged.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_PIPELINED_QUEUE_CAPACITY.to_string(),
            "Number of batches each output partition of a pipelined stage \
             buffers before its producer waits for the consumer to read. Higher \
             values smooth out bursty consumers at the cost of memory. At least 1."
                .to_string(),
            DataType::UInt64,
            Some(2.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_PIPELINED_REGISTRATION_TIMEOUT_SECONDS.to_string(),
            "How long either side of a pipelined exchange waits for the other \
             before failing the query: a consumer for its producer task to \
             start, and a producer whose output queue is full for a consumer \
             to open it. All tasks of a pipelined job are launched together, \
             so either can be first. At least 1."
                .to_string(),
            DataType::UInt64,
            Some(60.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_PIPELINED_STREAM_WINDOW_BYTES.to_string(),
            "HTTP/2 flow-control window, in bytes, of each stream a pipelined \
             reader opens to another executor. The streams of every task on an \
             executor share one connection to each producer executor, whose \
             connection window is the largest HTTP/2 allows, so this bounds the \
             data a stalled stream can hold, and a connection can carry \
             2147483647 divided by this many streams before stalled streams could \
             starve the rest. It also caps a stream's throughput at this many \
             bytes per round trip, so raise it on high-latency links. Between \
             65535 and 2147483647."
                .to_string(),
            DataType::UInt64,
            Some((512 * 1024).to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SKEW_JOIN_ENABLED.to_string(),
            "Enables the AQE optimize-skewed-join rule (Spark's \
             OptimizeSkewedJoin). Disabled by default — opt in for workloads \
             where per-key skew creates straggler tasks on join inputs. Requires \
             datafusion.optimizer.enable_dynamic_filter_pushdown=false."
                .to_string(),
            DataType::Boolean,
            Some(false.to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SKEW_JOIN_SKEWED_PARTITION_FACTOR.to_string(),
            "Multiplier over per-side median below which a partition is not \
             considered skewed (Spark's skewedPartitionFactor)."
                .to_string(),
            DataType::Float64,
            Some("5.0".to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SKEW_JOIN_PARTITION_THRESHOLD_BYTES.to_string(),
            "Absolute byte threshold below which a partition is never split \
             (Spark's skewedPartitionThresholdInBytes)."
                .to_string(),
            DataType::UInt64,
            Some((256 * 1024 * 1024_usize).to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SKEW_JOIN_ADVISORY_PARTITION_BYTES.to_string(),
            "Advisory target sub-shard byte size used by the bin-packer when \
             splitting a skewed partition."
                .to_string(),
            DataType::UInt64,
            Some((64 * 1024 * 1024_usize).to_string()),
        ),
        ConfigEntry::new(
            BALLISTA_SKEW_JOIN_SMALL_PARTITION_FACTOR.to_string(),
            "Tail-merge factor for the skew-join sub-shard bin-packer \
             (Spark legacy)."
                .to_string(),
            DataType::Float64,
            Some("0.2".to_string()),
        ),
    ];
    entries
        .into_iter()
        .map(|e| (e.name.clone(), e))
        .collect::<HashMap<_, _>>()
});

/// Configuration option meta-data
#[derive(Debug, Clone)]
pub struct ConfigEntry {
    name: String,
    description: String,
    data_type: DataType,
    default_value: Option<String>,
    doc_default: Option<String>,
}

impl ConfigEntry {
    fn new(
        name: String,
        description: String,
        data_type: DataType,
        default_value: Option<String>,
    ) -> Self {
        Self {
            name,
            description,
            data_type,
            default_value,
            doc_default: None,
        }
    }

    /// Overrides the value shown as this setting's default in generated
    /// documentation. Use it when the real default is machine-dependent or
    /// otherwise unreadable, so that generated docs stay reproducible.
    fn with_doc_default(mut self, doc_default: impl Into<String>) -> Self {
        self.doc_default = Some(doc_default.into());
        self
    }

    /// The configuration key, for example `ballista.job.name`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Human-readable description of what this setting controls.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// The type that a value for this setting must parse as.
    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    /// The default value as a string, or `None` when the setting is optional
    /// with no default.
    pub fn default_value(&self) -> Option<&str> {
        self.default_value.as_deref()
    }

    /// The default value as it should appear in generated documentation.
    /// Falls back to [`ConfigEntry::default_value`] when no documentation
    /// override was set.
    pub fn doc_default(&self) -> Option<&str> {
        self.doc_default.as_deref().or(self.default_value())
    }
}

/// Ballista configuration
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BallistaConfig {
    /// Settings stored in map for easy serde
    settings: HashMap<String, String>,
}

impl Default for BallistaConfig {
    fn default() -> Self {
        Self::with_settings(HashMap::new()).unwrap()
    }
}

impl BallistaConfig {
    /// Create a new configuration based on key-value pairs
    fn with_settings(settings: HashMap<String, String>) -> Result<Self> {
        let supported_entries = BallistaConfig::valid_entries();
        for (name, entry) in supported_entries {
            if let Some(v) = settings.get(name) {
                // validate that we can parse the user-supplied value
                Self::parse_value(v.as_str(), entry.data_type.clone()).map_err(|e| BallistaError::General(format!("Failed to parse user-supplied value '{name}' for configuration setting '{v}': {e}")))?;
                Self::validate_value(name, v).map_err(|e| {
                    BallistaError::General(format!(
                        "Invalid value '{v}' for configuration setting '{name}': {e}"
                    ))
                })?;
            } else if let Some(v) = entry.default_value.clone() {
                Self::parse_value(v.as_str(), entry.data_type.clone()).map_err(|e| BallistaError::General(format!("Failed to parse default value '{name}' for configuration setting '{v}': {e}")))?;
            } else if entry.default_value.is_none() {
                // optional config
            } else {
                return Err(BallistaError::General(format!(
                    "No value specified for mandatory configuration setting '{name}'"
                )));
            }
        }

        Ok(Self { settings })
    }

    /// Checks a value against rules specific to configuration `key`, beyond
    /// what its data type requires.
    fn validate_value(key: &str, value: &str) -> ParseResult<()> {
        if key == BALLISTA_REDACTION_REGEX {
            regex::Regex::new(value).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Validates that a string value can be parsed as the specified data type.
    pub fn parse_value(val: &str, data_type: DataType) -> ParseResult<()> {
        match data_type {
            DataType::UInt16 => {
                val.to_string()
                    .parse::<usize>()
                    .map_err(|e| format!("{e:?}"))?;
            }
            DataType::UInt32 => {
                val.to_string()
                    .parse::<usize>()
                    .map_err(|e| format!("{e:?}"))?;
            }
            DataType::UInt64 => {
                val.to_string()
                    .parse::<usize>()
                    .map_err(|e| format!("{e:?}"))?;
            }
            DataType::Boolean => {
                val.to_string()
                    .parse::<bool>()
                    .map_err(|e| format!("{e:?}"))?;
            }
            DataType::Utf8 => {
                val.to_string();
            }
            DataType::Float64 => {
                val.to_string()
                    .parse::<f64>()
                    .map_err(|e| format!("{e:?}"))?;
            }
            _ => {
                return Err(format!("not support data type: {data_type}"));
            }
        }

        Ok(())
    }

    /// Returns all available configuration entries with their metadata.
    pub fn valid_entries() -> &'static HashMap<String, ConfigEntry> {
        &CONFIG_ENTRIES
    }

    /// Returns the current configuration settings as a map.
    pub fn settings(&self) -> &HashMap<String, String> {
        &self.settings
    }

    /// Returns the standalone processing parallelism level.
    pub fn standalone_parallelism(&self) -> usize {
        self.get_usize_setting(BALLISTA_STANDALONE_PARALLELISM)
    }

    /// Returns the task scheduling policy of a standalone in-process cluster.
    ///
    /// Pipelined execution places all of a job's tasks at once, which only
    /// push-staged scheduling can do, so it overrides the configured policy.
    pub fn standalone_task_scheduling_policy(
        &self,
    ) -> std::result::Result<TaskSchedulingPolicy, DataFusionError> {
        if self.execution_mode()? == ExecutionMode::Pipelined {
            return Ok(TaskSchedulingPolicy::PushStaged);
        }
        match self
            .get_string_setting(BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY)
            .trim()
            .to_lowercase()
            .as_str()
        {
            "pull-staged" => Ok(TaskSchedulingPolicy::PullStaged),
            "push-staged" => Ok(TaskSchedulingPolicy::PushStaged),
            other => Err(DataFusionError::Configuration(format!(
                "Got an invalid standalone task scheduling policy {other}: \
                Valid options are: pull-staged and push-staged"
            ))),
        }
    }

    /// Deprecated alias for [`Self::standalone_parallelism`].
    #[deprecated(since = "55.0.0", note = "renamed to `standalone_parallelism`")]
    pub fn default_standalone_parallelism(&self) -> usize {
        self.standalone_parallelism()
    }

    /// Returns the maximum number of concurrent shuffle reader requests.
    pub fn shuffle_reader_maximum_concurrent_requests(&self) -> usize {
        self.get_usize_setting(BALLISTA_SHUFFLE_READER_MAX_REQUESTS)
    }

    /// Reduce-side shuffle governor byte budget (`max_bytes_in_flight`).
    pub fn shuffle_reader_max_bytes_in_flight(&self) -> u64 {
        self.get_usize_setting(BALLISTA_SHUFFLE_READER_MAX_BYTES_IN_FLIGHT) as u64
    }

    /// Reduce-side shuffle governor per-address in-flight block cap.
    pub fn shuffle_reader_max_blocks_in_flight_per_address(&self) -> usize {
        self.get_usize_setting(BALLISTA_SHUFFLE_READER_MAX_BLOCKS_PER_ADDRESS)
    }

    /// Assumed block size charged to the governor when stats lack a byte count.
    pub fn shuffle_reader_default_block_size_bytes(&self) -> u64 {
        self.get_usize_setting(BALLISTA_SHUFFLE_READER_DEFAULT_BLOCK_SIZE) as u64
    }

    /// HTTP/2 initial connection-level flow-control window (bytes) for data-plane clients.
    pub fn grpc_client_initial_connection_window_size(&self) -> u32 {
        self.get_usize_setting(BALLISTA_CLIENT_INITIAL_CONNECTION_WINDOW_SIZE) as u32
    }

    /// HTTP/2 initial stream-level flow-control window (bytes) for data-plane clients.
    pub fn grpc_client_initial_stream_window_size(&self) -> u32 {
        self.get_usize_setting(BALLISTA_CLIENT_INITIAL_STREAM_WINDOW_SIZE) as u32
    }

    /// Returns the gRPC client connection timeout in seconds.
    pub fn grpc_client_connect_timeout_seconds(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_GRPC_CONNECT_TIMEOUT_SECONDS)
    }

    /// Returns the gRPC client request timeout in seconds.
    pub fn grpc_client_timeout_seconds(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_GRPC_TIMEOUT_SECONDS)
    }

    /// Returns the TCP keep-alive interval for gRPC clients in seconds.
    pub fn grpc_client_tcp_keepalive_seconds(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_GRPC_TCP_KEEPALIVE_SECONDS)
    }

    /// Returns the HTTP/2 keep-alive interval for gRPC clients in seconds.
    pub fn grpc_client_http2_keepalive_interval_seconds(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_GRPC_HTTP2_KEEPALIVE_INTERVAL_SECONDS)
    }

    /// Returns the maximum message size for gRPC clients in bytes.
    pub fn grpc_client_max_message_size(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_GRPC_MAX_MESSAGE_SIZE)
    }

    /// Returns whether the default cache node extension is disabled.
    pub fn cache_noop(&self) -> bool {
        self.get_bool_setting(BALLISTA_CACHE_NOOP)
    }

    /// Forces the shuffle reader to always read partitions via the Arrow Flight client,
    /// even when partitions are local to the node.
    ///
    /// Enabling forced remote read may significantly reduce performance,
    /// as all partition reads will go through the Arrow Flight client even for local data.
    /// Use only when necessary, like in tests
    pub fn shuffle_reader_force_remote_read(&self) -> bool {
        self.get_bool_setting(BALLISTA_SHUFFLE_READER_FORCE_REMOTE_READ)
    }

    /// Whether the tasks on an executor share one fetch of each broadcast read.
    pub fn shuffle_cache_broadcast_reads(&self) -> bool {
        self.get_bool_setting(BALLISTA_SHUFFLE_CACHE_BROADCAST_READS)
    }
    /// Forces the shuffle reader to prefer flight protocol over block protocol
    /// to read remote shuffle partition.
    ///
    /// Block protocol is usually more performant than flight protocol
    pub fn shuffle_reader_remote_prefer_flight(&self) -> bool {
        self.get_bool_setting(BALLISTA_SHUFFLE_READER_REMOTE_PREFER_FLIGHT)
    }

    /// Is Adaptive Query Planner enabled
    pub fn adaptive_query_planner_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_ADAPTIVE_PLANNER_ENABLED)
    }

    /// Whether the adaptive planner runs a repeated subplan's stage once.
    pub fn reuse_exchange_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_REUSE_EXCHANGE_ENABLED)
    }

    /// Returns the target batch size for sort-based shuffle.
    pub fn shuffle_sort_based_batch_size(&self) -> usize {
        self.get_usize_setting(BALLISTA_SHUFFLE_SORT_BASED_BATCH_SIZE)
    }

    /// Returns whether shuffle writers sketch the distinct counts of their
    /// hash-partitioning key columns.
    pub fn shuffle_collect_distinct_counts(&self) -> bool {
        self.get_bool_setting(BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS)
    }

    /// Returns the precision of the distinct-count sketches that shuffle
    /// writers collect. Clamped to the range a sketch supports, since the
    /// sketch is an optimization and an out-of-range value should not fail a
    /// shuffle write.
    pub fn shuffle_collect_distinct_counts_precision(&self) -> u8 {
        let precision =
            self.get_usize_setting(BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS_PRECISION);
        precision.clamp(
            crate::hll::MIN_PRECISION as usize,
            crate::hll::MAX_PRECISION as usize,
        ) as u8
    }

    /// Returns the bounded-channel capacity for the shuffle writer I/O bridge.
    pub fn shuffle_writer_channel_capacity(&self) -> usize {
        self.get_usize_setting(BALLISTA_SHUFFLE_WRITER_CHANNEL_CAPACITY)
    }

    /// Returns the per-task buffered-bytes budget at which the sort shuffle
    /// writer spills its in-memory batches to disk.
    pub fn shuffle_sort_based_memory_limit_per_task_bytes(&self) -> usize {
        self.get_usize_setting(BALLISTA_SHUFFLE_SORT_BASED_MEMORY_LIMIT_PER_TASK_BYTES)
    }

    /// Returns the byte-size threshold below which a hash join's smaller side
    /// is promoted to `CollectLeft` and lowered via the broadcast pattern.
    /// `0` disables promotion.
    pub fn broadcast_join_threshold_bytes(&self) -> usize {
        self.get_usize_setting(BALLISTA_BROADCAST_JOIN_THRESHOLD_BYTES)
    }

    /// Returns the row-count threshold below which a hash join's smaller side
    /// is promoted to `CollectLeft` and lowered via the broadcast pattern.
    /// Used as a fallback when byte-size statistics are unavailable. `0`
    /// disables promotion via the row-count path.
    pub fn broadcast_join_threshold_rows(&self) -> usize {
        self.get_usize_setting(BALLISTA_BROADCAST_JOIN_THRESHOLD_ROWS)
    }

    /// Maximum per-partition hash-join build-side bytes before falling back to SMJ.
    pub fn hash_join_max_build_partition_bytes(&self) -> usize {
        self.get_usize_setting(BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES)
    }

    /// Returns whether AQE stages a join's prospective build side as its own
    /// shuffle before choosing the join strategy.
    pub fn stage_build_side_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_STAGE_BUILD_SIDE)
    }

    /// How many times larger the probe side must be before AQE stages a join's
    /// build side on its own.
    pub fn stage_build_side_min_probe_ratio(&self) -> usize {
        self.get_usize_setting(BALLISTA_STAGE_BUILD_SIDE_MIN_PROBE_RATIO)
    }

    /// How far over `broadcast_join_threshold_bytes` an estimated build side may
    /// sit and still be worth measuring.
    pub fn stage_build_side_max_estimate_multiple(&self) -> usize {
        self.get_usize_setting(BALLISTA_STAGE_BUILD_SIDE_MAX_ESTIMATE_MULTIPLE)
    }

    /// Whether uncorrelated `NOT IN (subquery)` filter predicates are rewritten
    /// into a plain anti join plus a one-row count aggregate during logical
    /// optimization, avoiding the single-task null-aware hash join.
    pub fn not_in_subquery_rewrite_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_NOT_IN_SUBQUERY_REWRITE)
    }

    /// Whether semi and anti joins are pushed below inner joins and projections
    /// during logical optimization.
    pub fn semi_join_pushdown_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_SEMI_JOIN_PUSHDOWN)
    }

    /// Whether inner joins against selectively filtered dimension tables also
    /// add a semi join below the joins between the dimension and its key's table.
    pub fn semi_join_reduction_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_SEMI_JOIN_REDUCTION)
    }

    /// Whether scan files are pruned by statistics during planning and the
    /// surviving files are spread evenly over the scan's file groups.
    pub fn balance_scan_file_groups_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_BALANCE_SCAN_FILE_GROUPS)
    }

    /// Whether distributed runtime filtering is enabled.
    pub fn runtime_filter_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_RUNTIME_FILTER_ENABLED)
    }

    /// Returns whether the AQE coalesce-shuffle-partitions rule is enabled.
    pub fn coalesce_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_COALESCE_ENABLED)
    }

    /// Returns whether the AQE propagate empty rule is enabled.
    pub fn propagate_empty_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_PROPAGATE_EMPTY_ENABLED)
    }

    /// Returns whether the AQE parallel-window rule is enabled.
    pub fn parallel_window_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_PARALLEL_WINDOW_ENABLED)
    }

    /// Returns compression codec that will be used during write stage of shuffle
    pub fn shuffle_compression_codec(
        &self,
    ) -> std::result::Result<Option<CompressionType>, DataFusionError> {
        match self
            .get_string_setting(BALLISTA_SHUFFLE_COMPRESSION_CODEC)
            .to_lowercase()
            .trim()
        {
            "lz4" => Ok(Some(CompressionType::LZ4_FRAME)),
            "zstd" => Ok(Some(CompressionType::ZSTD)),
            "none" => Ok(None),
            other => Err(DataFusionError::Configuration(format!(
                "Got an invalid compression codec {other}: \
                Valid options are: lz4, zstd and none"
            ))),
        }
    }

    /// Returns the regular expression that marks a configuration key as naming
    /// a secret. See [`BALLISTA_REDACTION_REGEX`].
    pub fn redaction_regex(&self) -> String {
        self.get_string_setting(BALLISTA_REDACTION_REGEX)
    }

    /// Returns how a job's stages exchange data.
    pub fn execution_mode(&self) -> std::result::Result<ExecutionMode, DataFusionError> {
        self.get_string_setting(BALLISTA_EXECUTION_MODE).parse()
    }

    /// Returns how many batches each pipelined output partition buffers before
    /// its producer waits. Never zero, since a zero-capacity queue could never
    /// accept a batch.
    pub fn pipelined_queue_capacity(&self) -> usize {
        self.get_usize_setting(BALLISTA_PIPELINED_QUEUE_CAPACITY)
            .max(1)
    }

    /// Returns how long a pipelined consumer waits for its producer task to
    /// register, and a producer with a full queue for its consumer to open
    /// it, before failing. At least one second, since a zero timeout would
    /// fail every exchange whose two sides do not start at the same instant.
    pub fn pipelined_registration_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.get_usize_setting(BALLISTA_PIPELINED_REGISTRATION_TIMEOUT_SECONDS)
                .max(1) as u64,
        )
    }

    /// Returns the HTTP/2 stream window, in bytes, of the connections that
    /// pipelined readers share, clamped to what HTTP/2 allows.
    pub fn pipelined_stream_window_bytes(&self) -> u32 {
        self.get_usize_setting(BALLISTA_PIPELINED_STREAM_WINDOW_BYTES)
            .clamp(
                HTTP2_DEFAULT_WINDOW_BYTES as usize,
                HTTP2_MAX_WINDOW_BYTES as usize,
            ) as u32
    }

    /// Returns the target post-coalesce partition byte size in bytes
    /// (Spark's `advisoryPartitionSizeInBytes`).
    pub fn coalesce_target_partition_bytes(&self) -> usize {
        self.get_usize_setting(BALLISTA_COALESCE_TARGET_PARTITION_BYTES)
    }

    /// Returns the small-partition merge factor (Spark legacy).
    pub fn coalesce_small_partition_factor(&self) -> f64 {
        self.get_float_setting(BALLISTA_COALESCE_SMALL_PARTITION_FACTOR)
    }

    /// Returns the merged-partition early-flush factor (Spark legacy).
    pub fn coalesce_merged_partition_factor(&self) -> f64 {
        self.get_float_setting(BALLISTA_COALESCE_MERGED_PARTITION_FACTOR)
    }

    /// Returns whether the AQE dynamic join-selection rule is enabled.
    pub fn adaptive_join_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_ADAPTIVE_JOIN_ENABLED)
    }

    /// Returns the scheduler's per-task partition-slice cap. `0` means unbounded.
    pub fn max_partitions_per_task(&self) -> usize {
        self.get_usize_setting(BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK)
    }

    /// Returns whether the scheduler plans this session's jobs with the file
    /// statistics cache it shares across sessions.
    pub fn share_file_statistics_cache(&self) -> bool {
        self.get_bool_setting(BALLISTA_SCHEDULER_SHARE_FILE_STATISTICS_CACHE)
    }

    /// Returns whether chaos-monkey execution injection is enabled.
    pub fn chaos_execution_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_CHAOS_EXECUTION_ENABLED)
    }

    /// Returns the failure probability for chaos-monkey execution (0.0–1.0).
    pub fn chaos_execution_probability(&self) -> f64 {
        self.get_float_setting(BALLISTA_CHAOS_EXECUTION_PROBABILITY)
    }

    /// Returns the fault type injected by chaos-monkey execution (default `"transient"`).
    pub fn chaos_execution_fault_type(&self) -> String {
        self.get_string_setting(BALLISTA_CHAOS_EXECUTION_FAULT_TYPE)
    }

    /// Returns the optional RNG seed for chaos-monkey execution.
    /// `None` means non-deterministic (thread-local RNG); `Some(n)` gives reproducible runs.
    pub fn chaos_execution_seed(&self) -> Option<u64> {
        let s = self.get_string_setting(BALLISTA_CHAOS_EXECUTION_SEED);
        if s.is_empty() { None } else { s.parse().ok() }
    }

    /// Returns whether the AQE optimize-skewed-join rule is enabled.
    pub fn skew_join_enabled(&self) -> bool {
        self.get_bool_setting(BALLISTA_SKEW_JOIN_ENABLED)
    }

    /// Returns the skewed-partition factor (Spark's
    /// `skewedPartitionFactor`).
    pub fn skew_join_skewed_partition_factor(&self) -> f64 {
        self.get_float_setting(BALLISTA_SKEW_JOIN_SKEWED_PARTITION_FACTOR)
    }

    /// Returns the absolute skewed-partition byte threshold
    /// (Spark's `skewedPartitionThresholdInBytes`).
    pub fn skew_join_partition_threshold_bytes(&self) -> usize {
        self.get_usize_setting(BALLISTA_SKEW_JOIN_PARTITION_THRESHOLD_BYTES)
    }

    /// Returns the advisory target sub-shard byte size used by the bin-packer
    /// when splitting a skewed partition.
    pub fn skew_join_advisory_partition_bytes(&self) -> usize {
        self.get_usize_setting(BALLISTA_SKEW_JOIN_ADVISORY_PARTITION_BYTES)
    }

    /// Returns the tail-merge factor for the skew-join sub-shard bin-packer.
    pub fn skew_join_small_partition_factor(&self) -> f64 {
        self.get_float_setting(BALLISTA_SKEW_JOIN_SMALL_PARTITION_FACTOR)
    }

    /// Should client employ pull or push job tracking strategy
    pub fn client_pull(&self) -> bool {
        self.get_bool_setting(BALLISTA_CLIENT_PULL)
    }

    /// should client use TLS to communicate with ballista cluster
    pub fn use_tls(&self) -> bool {
        self.get_bool_setting(BALLISTA_CLIENT_USE_TLS)
    }

    /// Deprecated alias for [`Self::use_tls`].
    #[deprecated(since = "55.0.0", note = "renamed to `use_tls`")]
    pub fn client_use_tls(&self) -> bool {
        self.use_tls()
    }

    /// Returns the number of retries for IO operations in the Ballista client.
    pub fn io_retries_times(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_IO_RETRIES_TIMES)
    }

    /// Returns the wait time in milliseconds between IO retries in the Ballista client.
    pub fn io_retry_wait_time_ms(&self) -> usize {
        self.get_usize_setting(BALLISTA_CLIENT_IO_RETRY_WAIT_TIME_MS)
    }

    fn get_usize_setting(&self, key: &str) -> usize {
        if let Some(v) = self.settings.get(key) {
            // infallible because we validate all configs in the constructor
            v.parse().unwrap()
        } else {
            let entries = Self::valid_entries();
            // infallible because we validate all configs in the constructor
            let v = entries.get(key).unwrap().default_value.as_ref().unwrap();
            v.parse().unwrap()
        }
    }

    #[allow(dead_code)]
    fn get_bool_setting(&self, key: &str) -> bool {
        if let Some(v) = self.settings.get(key) {
            // infallible because we validate all configs in the constructor
            v.parse::<bool>().unwrap()
        } else {
            let entries = Self::valid_entries();
            // infallible because we validate all configs in the constructor
            let v = entries.get(key).unwrap().default_value.as_ref().unwrap();
            v.parse::<bool>().unwrap()
        }
    }
    #[allow(dead_code)]
    fn get_string_setting(&self, key: &str) -> String {
        if let Some(v) = self.settings.get(key) {
            // infallible because we validate all configs in the constructor
            v.to_string()
        } else {
            let entries = Self::valid_entries();
            // infallible because we validate all configs in the constructor
            let v = entries.get(key).unwrap().default_value.as_ref().unwrap();
            v.to_string()
        }
    }

    #[allow(dead_code)]
    fn get_float_setting(&self, key: &str) -> f64 {
        if let Some(v) = self.settings.get(key) {
            // infallible because we validate all configs in the constructor
            v.parse::<f64>().unwrap()
        } else {
            let entries = Self::valid_entries();
            // infallible because we validate all configs in the constructor
            let v = entries.get(key).unwrap().default_value.as_ref().unwrap();
            v.parse::<f64>().unwrap()
        }
    }
}

impl datafusion::config::ExtensionOptions for BallistaConfig {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn datafusion::config::ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> datafusion::error::Result<()> {
        let entries = Self::valid_entries();
        let k = format!("{}.{key}", BallistaConfig::PREFIX);

        if entries.contains_key(&k) {
            if let Err(e) = Self::validate_value(&k, value) {
                return config_err!(
                    "invalid value `{value}` for configuration key `{k}`: {e}"
                );
            }
            self.settings.insert(k, value.to_string());
            Ok(())
        } else {
            config_err!("configuration key `{}` does not exist", key)
        }
    }

    fn entries(&self) -> Vec<datafusion::config::ConfigEntry> {
        Self::valid_entries()
            .iter()
            .map(|(key, value)| datafusion::config::ConfigEntry {
                key: key.clone(),
                value: self
                    .settings
                    .get(key)
                    .cloned()
                    .or(value.default_value.clone()),
                description: &value.description,
            })
            .collect()
    }
}

impl datafusion::config::ConfigExtension for BallistaConfig {
    const PREFIX: &'static str = "ballista";
}

// an enum used to configure the scheduler policy

/// How a job's stages exchange data, set per session with
/// [`BALLISTA_EXECUTION_MODE`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExecutionMode {
    /// Stages run one after another. Each stage writes its output to shuffle
    /// files, and the next stage starts once every input stage has finished.
    #[default]
    Staged,
    /// Every task of the job is placed up front, and stages stream record
    /// batches to each other over Arrow Flight while they run. Requires
    /// push-staged scheduling. A failed task fails the job.
    Pipelined,
}

impl Display for ExecutionMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecutionMode::Staged => f.write_str("staged"),
            ExecutionMode::Pipelined => f.write_str("pipelined"),
        }
    }
}

impl std::str::FromStr for ExecutionMode {
    type Err = DataFusionError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_lowercase().as_str() {
            "staged" => Ok(ExecutionMode::Staged),
            "pipelined" => Ok(ExecutionMode::Pipelined),
            other => Err(DataFusionError::Configuration(format!(
                "Got an invalid execution mode {other}: \
                Valid options are: staged and pipelined"
            ))),
        }
    }
}

/// Ballista supports both push-based and pull-based task scheduling.
/// It is recommended that you try both to determine which is the best for your use case.
#[derive(Clone, Copy, Debug, serde::Deserialize, Default)]
#[cfg_attr(feature = "build-binary", derive(clap::ValueEnum))]
pub enum TaskSchedulingPolicy {
    /// Pull-based scheduling works in a similar way to Apache Spark
    PullStaged,
    /// push-based scheduling can result in lower latency.
    #[default]
    PushStaged,
}
impl Display for TaskSchedulingPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskSchedulingPolicy::PullStaged => f.write_str("pull-staged"),
            TaskSchedulingPolicy::PushStaged => f.write_str("push-staged"),
        }
    }
}

#[cfg(feature = "build-binary")]
impl std::str::FromStr for TaskSchedulingPolicy {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        clap::ValueEnum::from_str(s, true)
    }
}

/// Configures the log file rotation policy.
#[derive(Clone, Copy, Debug, serde::Deserialize, Default)]
#[cfg_attr(feature = "build-binary", derive(clap::ValueEnum))]
pub enum LogRotationPolicy {
    /// Rotate log files every minute.
    Minutely,
    /// Rotate log files every hour.
    Hourly,
    /// Rotate log files daily.
    Daily,
    /// Never rotate log files.
    #[default]
    Never,
}

impl Display for LogRotationPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogRotationPolicy::Minutely => f.write_str("minutely"),
            LogRotationPolicy::Hourly => f.write_str("hourly"),
            LogRotationPolicy::Daily => f.write_str("daily"),
            LogRotationPolicy::Never => f.write_str("never"),
        }
    }
}

#[cfg(feature = "build-binary")]
impl std::str::FromStr for LogRotationPolicy {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        clap::ValueEnum::from_str(s, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redaction_regex_must_be_valid() {
        use crate::extension::SessionConfigExt;
        use datafusion::config::ExtensionOptions;
        use datafusion::prelude::SessionConfig;

        let mut config = BallistaConfig::default();
        assert_eq!(config.redaction_regex(), DEFAULT_REDACTION_REGEX);
        assert!(config.set("redaction.regex", "(").is_err());
        assert_eq!(config.redaction_regex(), DEFAULT_REDACTION_REGEX);
        config.set("redaction.regex", "(?i)region").unwrap();
        assert_eq!(config.redaction_regex(), "(?i)region");

        let settings =
            HashMap::from([(BALLISTA_REDACTION_REGEX.to_string(), "(".to_string())]);
        assert!(BallistaConfig::with_settings(settings).is_err());

        let mut session = SessionConfig::new_with_ballista();
        assert!(
            session
                .options_mut()
                .set(BALLISTA_REDACTION_REGEX, "(")
                .is_err()
        );
        assert!(
            SessionConfig::new_with_ballista()
                .with_ballista_redaction_regex("(")
                .is_err()
        );
        let session = session
            .with_ballista_redaction_regex("secret|region")
            .unwrap();
        assert_eq!(session.ballista_redaction_regex(), "secret|region");
    }

    #[test]
    fn default_config() -> Result<()> {
        let config = BallistaConfig::default();
        assert_eq!(16777216, config.grpc_client_max_message_size());
        Ok(())
    }

    #[test]
    fn standalone_task_scheduling_policy_defaults_to_pull_staged() {
        use crate::extension::SessionConfigExt;
        use datafusion::prelude::SessionConfig;

        let mut config = SessionConfig::new_with_ballista();
        assert!(matches!(
            config
                .ballista_config()
                .standalone_task_scheduling_policy()
                .unwrap(),
            TaskSchedulingPolicy::PullStaged
        ));

        config
            .options_mut()
            .set(BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY, "Push-Staged")
            .unwrap();
        assert!(matches!(
            config
                .ballista_config()
                .standalone_task_scheduling_policy()
                .unwrap(),
            TaskSchedulingPolicy::PushStaged
        ));

        config
            .options_mut()
            .set(BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY, "eager")
            .unwrap();
        let err = config
            .ballista_config()
            .standalone_task_scheduling_policy()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid standalone task scheduling policy eager")
        );

        // Pipelined execution needs push-staged, whatever the policy says.
        config
            .options_mut()
            .set(BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY, "pull-staged")
            .unwrap();
        config
            .options_mut()
            .set(BALLISTA_EXECUTION_MODE, "pipelined")
            .unwrap();
        assert!(matches!(
            config
                .ballista_config()
                .standalone_task_scheduling_policy()
                .unwrap(),
            TaskSchedulingPolicy::PushStaged
        ));
    }

    #[test]
    fn execution_mode_defaults_to_staged_and_parses_pipelined() {
        use crate::extension::SessionConfigExt;
        use datafusion::prelude::SessionConfig;

        let mut config = SessionConfig::new_with_ballista();
        assert_eq!(
            config.ballista_config().execution_mode().unwrap(),
            ExecutionMode::Staged
        );

        config
            .options_mut()
            .set(BALLISTA_EXECUTION_MODE, "Pipelined")
            .unwrap();
        assert_eq!(
            config.ballista_config().execution_mode().unwrap(),
            ExecutionMode::Pipelined
        );

        config
            .options_mut()
            .set(BALLISTA_EXECUTION_MODE, "streaming")
            .unwrap();
        let err = config.ballista_config().execution_mode().unwrap_err();
        assert!(err.to_string().contains("invalid execution mode streaming"));
    }

    #[test]
    fn pipelined_queue_capacity_is_never_zero() {
        use crate::extension::SessionConfigExt;
        use datafusion::prelude::SessionConfig;

        let mut config = SessionConfig::new_with_ballista();
        assert_eq!(config.ballista_config().pipelined_queue_capacity(), 2);
        config
            .options_mut()
            .set(BALLISTA_PIPELINED_QUEUE_CAPACITY, "0")
            .unwrap();
        assert_eq!(config.ballista_config().pipelined_queue_capacity(), 1);
    }

    #[test]
    fn distinct_count_precision_defaults_to_12_and_is_clamped() {
        use crate::extension::SessionConfigExt;
        use datafusion::prelude::SessionConfig;

        let mut config = SessionConfig::new_with_ballista();
        let precision = |config: &SessionConfig| {
            config
                .ballista_config()
                .shuffle_collect_distinct_counts_precision()
        };
        assert_eq!(precision(&config), 12);
        for (value, expected) in [
            ("10", 10),
            ("16", 16),
            ("0", 4),
            ("3", 4),
            ("17", 16),
            ("4096", 16),
        ] {
            config
                .options_mut()
                .set(BALLISTA_SHUFFLE_COLLECT_DISTINCT_COUNTS_PRECISION, value)
                .unwrap();
            assert_eq!(precision(&config), expected, "set to {value}");
        }
    }

    #[test]
    fn cluster_config_plumbs_grpc_max_message_size() {
        // Sanity check that setting `ballista.client.grpc_max_message_size`
        // via `SessionConfig::options_mut().set(...)` — the path Python
        // clients' `cluster_config` overrides use — actually reaches the
        // reader consulted by `distributed_query`.
        use crate::extension::SessionConfigExt;
        use datafusion::prelude::SessionConfig;

        let mut config = SessionConfig::new_with_ballista();
        assert_eq!(
            config.ballista_config().grpc_client_max_message_size(),
            16 * 1024 * 1024,
        );

        let r = config
            .options_mut()
            .set("ballista.client.grpc_max_message_size", "67108864");
        assert!(r.is_ok(), "set failed: {r:?}");

        assert_eq!(
            config.ballista_config().grpc_client_max_message_size(),
            64 * 1024 * 1024,
        );
    }

    // The default must stay non-zero: `0` disables the fit check, and since AQE
    // no longer consults `prefer_hash_join`, a disabled check would leave the
    // Partitioned arm unconditionally on hash join and make SortMergeJoin — the
    // spillable strategy — unreachable.
    #[test]
    fn hash_join_max_build_partition_bytes_defaults_to_64_mib() {
        assert_eq!(
            BallistaConfig::default().hash_join_max_build_partition_bytes(),
            64 * 1024 * 1024
        );
    }

    #[test]
    fn config_entry_exposes_metadata() {
        let entries = BallistaConfig::valid_entries();
        let entry = entries
            .get(BALLISTA_SHUFFLE_SORT_BASED_BATCH_SIZE)
            .expect("entry is registered");

        assert_eq!(entry.name(), "ballista.shuffle.sort_based.batch_size");
        assert_eq!(entry.data_type(), &DataType::UInt64);
        assert_eq!(entry.default_value(), Some("8192"));
        assert!(entry.description().contains("batch size"));
    }

    #[test]
    fn doc_default_overrides_machine_dependent_default() {
        let entries = BallistaConfig::valid_entries();

        // This entry's real default is available_parallelism(), which varies by
        // machine. Generated docs must show a stable string instead.
        let parallelism = entries
            .get(BALLISTA_STANDALONE_PARALLELISM)
            .expect("entry is registered");
        assert_eq!(
            parallelism.doc_default(),
            Some("number of available CPU cores")
        );

        // Entries without an override fall back to the real default.
        let batch_size = entries
            .get(BALLISTA_SHUFFLE_SORT_BASED_BATCH_SIZE)
            .expect("entry is registered");
        assert_eq!(batch_size.doc_default(), Some("8192"));
    }

    #[test]
    fn reuse_exchange_defaults_true() {
        assert!(BallistaConfig::default().reuse_exchange_enabled());
    }
}
