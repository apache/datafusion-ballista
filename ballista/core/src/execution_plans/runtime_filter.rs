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

//! Bounded, mergeable runtime filters transported through task completion.
//!
//! A build tap publishes only after every local input partition reaches EOF.
//! Missing/partial reports are never interpreted as empty filters. The scheduler
//! unions all successful producer tasks before specializing a probe stage.

use std::collections::{BTreeMap, HashMap, btree_map::Entry};
use std::fmt::{self, Formatter};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::hash_utils::{RandomState, with_hashes};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, Statistics, internal_err};
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::{Accumulator, ColumnarValue};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    SendableRecordBatchStream,
};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;
use tokio::{sync::watch, task::JoinHandle};

use crate::serde::protobuf::RuntimeFilterPayload;

const BLOOM_BYTES: usize = 8192;
const BLOOM_SAMPLE_INTERVAL: usize = 16;
const MAX_VALUES: usize = 128;
const MAX_BOUND_BYTES: usize = 128;
const VERSION: u32 = 2;
const HASH_STATE: RandomState = RandomState::with_seed(0);

/// Supported keys have identical equality and ordering on both sides of a join.
/// Floats (NaN/signed zero), dictionaries, nested and extension types are excluded.
pub fn supports_key(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

/// A Bloom filter with bounded IN hashes, optional exact keys, and range bounds.
/// Hash collisions retain extra candidates; the join verifies actual equality.
#[derive(Clone, Debug)]
pub struct RuntimeFilter {
    bloom: Vec<u8>,
    has_null: bool,
    // A hash with no literal still supports hash probes, but prevents exact IN pushdown.
    in_values: Option<BTreeMap<u64, Option<ScalarValue>>>,
    bounds: Option<(ScalarValue, ScalarValue)>,
    bounds_disabled: bool,
}

impl Default for RuntimeFilter {
    fn default() -> Self {
        Self {
            bloom: vec![0; BLOOM_BYTES],
            has_null: false,
            in_values: Some(BTreeMap::new()),
            bounds: None,
            bounds_disabled: false,
        }
    }
}

fn bloom_bits(hash: u64) -> impl Iterator<Item = usize> {
    let step = hash.rotate_left(31) | 1;
    (0..4u64).map(move |i| {
        hash.wrapping_add(i.wrapping_mul(step)) as usize % (BLOOM_BYTES * 8)
    })
}

fn bloom_contains(bloom: &[u8], hash: u64) -> bool {
    bloom_bits(hash).all(|bit| bloom[bit / 8] & (1 << (bit % 8)) != 0)
}

fn probe_mask(
    keys: &ArrayRef,
    contains: impl Fn(u64, bool) -> bool,
) -> Result<BooleanArray> {
    with_hashes([keys], &HASH_STATE, |hashes| {
        Ok(BooleanArray::from(BooleanBuffer::collect_bool(
            hashes.len(),
            |row| contains(hashes[row], keys.is_null(row)),
        )))
    })
}

/// Construct a row predicate from a complete set of typed build keys.
pub fn exact_in_predicate(
    key: &Arc<dyn PhysicalExpr>,
    values: Vec<ScalarValue>,
    has_null: bool,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{
        BinaryExpr, InListExpr, IsNullExpr, lit,
    };
    if values.is_empty() {
        return Ok(if has_null {
            Arc::new(IsNullExpr::new(key.clone()))
        } else {
            lit(false)
        });
    }
    let exact = Arc::new(InListExpr::try_new(
        key.clone(),
        values.into_iter().map(lit).collect(),
        false,
        schema,
    )?);
    Ok(if has_null {
        Arc::new(BinaryExpr::new(
            exact,
            Operator::Or,
            Arc::new(IsNullExpr::new(key.clone())),
        ))
    } else {
        exact
    })
}

// Avoid copying an oversized variable-width key only to discard it.
fn bounded_key(keys: &ArrayRef, row: usize) -> Result<Option<ScalarValue>> {
    let bytes = match keys.data_type() {
        DataType::Utf8 => keys.as_string::<i32>().value(row).len(),
        DataType::LargeUtf8 => keys.as_string::<i64>().value(row).len(),
        DataType::Utf8View => keys.as_string_view().value(row).len(),
        DataType::Binary => keys.as_binary::<i32>().value(row).len(),
        DataType::LargeBinary => keys.as_binary::<i64>().value(row).len(),
        DataType::BinaryView => keys.as_binary_view().value(row).len(),
        _ => 0,
    };
    if bytes > MAX_BOUND_BYTES {
        return Ok(None);
    }
    let value = ScalarValue::try_from_array(keys, row)?;
    Ok((value.size() <= MAX_BOUND_BYTES).then_some(value))
}

// One window per probe stream. Skipped batches never evaluate the key.
#[derive(Default)]
struct BloomSampler {
    batch_in_window: usize,
    bypass: bool,
    skipped: Count,
}

impl BloomSampler {
    fn evaluate(
        &mut self,
        probe: impl FnOnce() -> Result<BooleanArray>,
    ) -> Result<Option<BooleanArray>> {
        let sample = self.batch_in_window == 0;
        self.batch_in_window = (self.batch_in_window + 1) % BLOOM_SAMPLE_INTERVAL;
        if !sample && self.bypass {
            self.skipped.add(1);
            return Ok(None);
        }
        let mask = probe()?;
        if sample {
            self.bypass = mask.true_count() > mask.len() / 2;
        }
        Ok((!self.bypass).then_some(mask))
    }
}

impl RuntimeFilter {
    /// Whether the summary accepts every non-NULL key. Union cannot make a
    /// saturated Bloom selective again; its range bounds may still be useful.
    pub fn is_saturated(&self) -> bool {
        self.in_values.is_none() && self.bloom.iter().all(|&byte| byte == u8::MAX)
    }

    /// Whether Bloom occupancy is high enough to skip probe-side checks.
    pub fn is_nearly_saturated(&self) -> bool {
        // With four probes, 99% occupancy implies about 96% false positives.
        self.in_values.is_none()
            && self
                .bloom
                .iter()
                .map(|byte| byte.count_ones() as usize)
                .sum::<usize>()
                * 100
                >= BLOOM_BYTES * 8 * 99
    }

    fn update(&mut self, keys: &ArrayRef) -> Result<()> {
        self.has_null |= keys.null_count() > 0;
        if !self.is_saturated() {
            // One missing literal rules out exact IN for the entire set. Keep
            // collecting hashes, without extracting or comparing more scalars.
            let mut exact = self
                .in_values
                .as_ref()
                .is_some_and(|v| v.values().all(Option::is_some));
            with_hashes([keys], &HASH_STATE, |hashes| {
                for (row, &hash) in hashes.iter().enumerate() {
                    if keys.is_null(row) {
                        continue;
                    }
                    for bit in bloom_bits(hash) {
                        self.bloom[bit / 8] |= 1 << (bit % 8);
                    }
                    if let Some(values) = &mut self.in_values {
                        match values.entry(hash) {
                            Entry::Occupied(mut entry) => {
                                if exact
                                    && let Some(value) = entry.get()
                                    && !value.eq_array(keys, row)?
                                {
                                    entry.insert(None);
                                    exact = false;
                                }
                            }
                            Entry::Vacant(entry) => {
                                let literal =
                                    if exact { bounded_key(keys, row)? } else { None };
                                exact = literal.is_some();
                                entry.insert(literal);
                            }
                        }
                        if values.len() > MAX_VALUES {
                            self.in_values = None;
                        }
                    }
                }
                Ok(())
            })?;
        }
        if !self.bounds_disabled && keys.null_count() != keys.len() {
            let mut min = MinAccumulator::try_new(keys.data_type())?;
            let mut max = MaxAccumulator::try_new(keys.data_type())?;
            min.update_batch(std::slice::from_ref(keys))?;
            max.update_batch(std::slice::from_ref(keys))?;
            let (min, max) = (min.evaluate()?, max.evaluate()?);
            if min.size() > MAX_BOUND_BYTES || max.size() > MAX_BOUND_BYTES {
                self.bounds = None;
                self.bounds_disabled = true;
            } else {
                self.merge_bounds(&min, &max);
            }
        }
        Ok(())
    }

    fn merge_bounds(&mut self, lo: &ScalarValue, hi: &ScalarValue) {
        match &mut self.bounds {
            Some((min, max)) => {
                if lo < min {
                    *min = lo.clone();
                }
                if hi > max {
                    *max = hi.clone();
                }
            }
            None => self.bounds = Some((lo.clone(), hi.clone())),
        }
    }

    // Hash collisions are harmless: the join still verifies equality. NULL is
    // retained for null-safe equality whenever a producer observed one.
    fn contains(&self, hash: u64, is_null: bool) -> bool {
        if is_null {
            return self.has_null;
        }
        if let Some(values) = &self.in_values {
            return values.contains_key(&hash);
        }
        bloom_contains(&self.bloom, hash)
    }

    /// Union another complete producer summary into this filter.
    pub fn merge(&mut self, other: &Self) {
        for (a, b) in self.bloom.iter_mut().zip(&other.bloom) {
            *a |= b;
        }
        self.has_null |= other.has_null;
        if let (Some(values), Some(more)) = (&mut self.in_values, &other.in_values) {
            for (&hash, value) in more {
                values
                    .entry(hash)
                    .and_modify(|previous| {
                        if previous != value {
                            *previous = None;
                        }
                    })
                    .or_insert_with(|| value.clone());
            }
            if values.len() > MAX_VALUES {
                self.in_values = None;
            }
        } else {
            self.in_values = None;
        }
        self.bounds_disabled |= other.bounds_disabled;
        if self.bounds_disabled {
            self.bounds = None;
        } else if let Some((lo, hi)) = &other.bounds {
            self.merge_bounds(lo, hi);
        }
    }

    /// Encode the bounded summary with its job-local identity.
    pub fn to_proto(&self, filter_id: u64) -> Result<RuntimeFilterPayload> {
        Ok(RuntimeFilterPayload {
            filter_id,
            version: VERSION,
            bloom: self.bloom.clone(),
            has_null: self.has_null,
            has_in_set: self.in_values.is_some(),
            in_hashes: self
                .in_values
                .iter()
                .flat_map(|values| values.keys().copied())
                .collect(),
            in_values: self
                .in_values
                .iter()
                .filter(|values| values.values().all(Option::is_some))
                .flat_map(|values| values.values().flatten())
                .map(|value| Ok(value.try_into()?))
                .collect::<Result<_>>()?,
            min: self
                .bounds
                .as_ref()
                .map(|(v, _)| v.try_into())
                .transpose()?,
            max: self
                .bounds
                .as_ref()
                .map(|(_, v)| v.try_into())
                .transpose()?,
        })
    }

    /// Decode a task report, checking its wire version and fixed Bloom layout.
    pub fn from_proto(payload: &RuntimeFilterPayload) -> Result<Self> {
        if payload.version != VERSION || payload.bloom.len() != BLOOM_BYTES {
            return internal_err!("Invalid runtime filter payload");
        }
        let bounds = match (&payload.min, &payload.max) {
            (Some(min), Some(max)) => Some((min.try_into()?, max.try_into()?)),
            (None, None) => None,
            _ => return internal_err!("Incomplete runtime filter bounds"),
        };
        Ok(Self {
            bloom: payload.bloom.clone(),
            has_null: payload.has_null,
            in_values: if !payload.has_in_set {
                None
            } else if payload.in_hashes.len() == payload.in_values.len() {
                let values = payload
                    .in_hashes
                    .iter()
                    .zip(&payload.in_values)
                    .map(|(&hash, value)| Ok((hash, Some(value.try_into()?))))
                    .collect::<Result<_>>()?;
                Some(values)
            } else {
                Some(payload.in_hashes.iter().map(|&hash| (hash, None)).collect())
            },
            // Empty/all-NULL producers are the identity for range union. A
            // nonempty Bloom without bounds means a large bound was omitted.
            bounds_disabled: bounds.is_none()
                && payload.bloom.iter().any(|&byte| byte != 0),
            bounds,
        })
    }
}

/// Pass-through tap on the build input, below its shuffle writer.
#[derive(Debug)]
pub struct RuntimeFilterBuildExec {
    input: Arc<dyn ExecutionPlan>,
    /// Identity assigned by the scheduler, unique within the job.
    pub filter_id: u64,
    /// Join key evaluated in the input schema.
    pub key: Arc<dyn PhysicalExpr>,
    completed: Arc<Mutex<BTreeMap<usize, RuntimeFilter>>>,
}

impl RuntimeFilterBuildExec {
    /// Tap a supported join key; the planner selects supported types.
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        filter_id: u64,
        key: Arc<dyn PhysicalExpr>,
    ) -> Self {
        Self {
            input,
            filter_id,
            key,
            completed: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn report(&self) -> Result<Option<RuntimeFilterPayload>> {
        let completed = self.completed.lock();
        if completed.len() != self.input.output_partitioning().partition_count() {
            return Ok(None);
        }
        let mut merged = RuntimeFilter::default();
        for filter in completed.values() {
            merged.merge(filter);
        }
        merged.to_proto(self.filter_id).map(Some)
    }
}

impl DisplayAs for RuntimeFilterBuildExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RuntimeFilterBuildExec: id={}, key={}",
            self.filter_id, self.key
        )
    }
}

impl ExecutionPlan for RuntimeFilterBuildExec {
    fn name(&self) -> &str {
        "RuntimeFilterBuildExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        f(&self.key)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            children[0].clone(),
            self.filter_id,
            self.key.clone(),
        )))
    }
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        datafusion::physical_plan::statistics::StatisticsContext::new().compute(
            self.input.as_ref(),
            &datafusion::physical_plan::StatisticsArgs::new().with_partition(partition),
        )
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let input = self.input.execute(partition, ctx)?;
        let key = self.key.clone();
        let completed = self.completed.clone();
        let stream = futures::stream::try_unfold(
            (input, RuntimeFilter::default()),
            move |(mut input, mut filter)| {
                let key = key.clone();
                let completed = completed.clone();
                async move {
                    match input.try_next().await? {
                        Some(batch) => {
                            let keys =
                                key.evaluate(&batch)?.into_array(batch.num_rows())?;
                            filter.update(&keys)?;
                            Ok(Some((batch, (input, filter))))
                        }
                        None => {
                            completed.lock().insert(partition, filter);
                            Ok(None)
                        }
                    }
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

struct FilterDelivery {
    result: watch::Receiver<Option<Arc<RuntimeFilter>>>,
    fetch: JoinHandle<()>,
}

/// Executor-side handle for a job's runtime filter. Only its id crosses the wire.
#[derive(Clone)]
struct RuntimeFilterHandle {
    id: u64,
    ready: OnceLock<Arc<RuntimeFilter>>,
    delivery: Option<Arc<FilterDelivery>>,
}

impl RuntimeFilterHandle {
    fn new(id: u64) -> Self {
        Self {
            id,
            ready: OnceLock::new(),
            delivery: None,
        }
    }

    fn subscribe(mut self, source: &RuntimeFilterSource) -> Self {
        self.delivery = Some(source.subscribe(self.id));
        self
    }

    /// Look up the complete summary without waiting. Cache its first publication.
    fn received(&self) -> Option<&RuntimeFilter> {
        if let Some(filter) = self.ready.get() {
            return Some(filter);
        }
        let arrived = self.delivery.as_ref()?.result.borrow().clone()?;
        Some(self.ready.get_or_init(|| arrived))
    }
}

impl Drop for FilterDelivery {
    fn drop(&mut self) {
        self.fetch.abort();
    }
}
type FetchFilter =
    dyn Fn(u64) -> BoxFuture<'static, Option<RuntimeFilterPayload>> + Send + Sync;

/// Task-scoped delivery of late filters, shared by all its input partitions.
pub struct RuntimeFilterSource {
    fetch: Box<FetchFilter>,
    filters: Mutex<HashMap<u64, Arc<FilterDelivery>>>,
}

impl RuntimeFilterSource {
    /// Create a source that fetches a complete filter or returns no filter.
    pub fn new(
        fetch: impl Fn(u64) -> BoxFuture<'static, Option<RuntimeFilterPayload>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            fetch: Box::new(fetch),
            filters: Mutex::new(HashMap::new()),
        }
    }

    fn subscribe(&self, id: u64) -> Arc<FilterDelivery> {
        self.filters
            .lock()
            .entry(id)
            .or_insert_with(|| {
                let delivery = (self.fetch)(id);
                let (send, result) = watch::channel(None);
                let fetch = tokio::spawn(async move {
                    if let Some(payload) = delivery.await {
                        match RuntimeFilter::from_proto(&payload) {
                            Ok(filter) => {
                                send.send_replace(Some(Arc::new(filter)));
                            }
                            Err(error) => {
                                log::warn!(
                                    "Could not apply runtime filter {id}: {error}"
                                );
                            }
                        }
                    }
                });
                Arc::new(FilterDelivery { result, fetch })
            })
            .clone()
    }
}

/// Probe-side filtering. Input passes through until a complete filter arrives.
#[derive(Debug)]
pub struct RuntimeFilterApplyExec {
    input: Arc<dyn ExecutionPlan>,
    /// Identity assigned by the scheduler, unique within the job.
    pub filter_id: u64,
    /// Join key evaluated in the input schema.
    pub key: Arc<dyn PhysicalExpr>,
    /// Complete merged summary, or None for pass-through.
    pub payload: Option<RuntimeFilterPayload>,
    filter: Option<Arc<RuntimeFilter>>,
    metrics: ExecutionPlanMetricsSet,
}

impl RuntimeFilterApplyExec {
    /// Create an operator for a supported equality key.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        filter_id: u64,
        key: Arc<dyn PhysicalExpr>,
        payload: Option<RuntimeFilterPayload>,
    ) -> Result<Self> {
        let filter = payload
            .as_ref()
            .map(|payload| RuntimeFilter::from_proto(payload).map(Arc::new))
            .transpose()?;
        Ok(Self {
            input,
            filter_id,
            key,
            payload,
            filter,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Bind a complete report while preserving the input and join key.
    pub fn with_payload(&self, payload: RuntimeFilterPayload) -> Result<Self> {
        Self::try_new(
            self.input.clone(),
            self.filter_id,
            self.key.clone(),
            Some(payload),
        )
    }
}

impl DisplayAs for RuntimeFilterApplyExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "RuntimeFilterApplyExec: id={}, key={}, ready={}",
            self.filter_id,
            self.key,
            self.filter.is_some()
        )
    }
}

impl ExecutionPlan for RuntimeFilterApplyExec {
    fn name(&self) -> &str {
        "RuntimeFilterApplyExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }
    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        f(&self.key)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Repartitioning changes the input, not the bound filter.
        Ok(Arc::new(Self {
            input: children[0].clone(),
            filter_id: self.filter_id,
            key: self.key.clone(),
            payload: self.payload.clone(),
            filter: self.filter.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let stats = datafusion::physical_plan::statistics::StatisticsContext::new()
            .compute(
                self.input.as_ref(),
                &datafusion::physical_plan::StatisticsArgs::new()
                    .with_partition(partition),
            )?;
        // A pending filter can still drop rows after execution starts.
        Ok(Arc::new(stats.as_ref().clone().to_inexact()))
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let filter = if let Some(ready) = &self.filter {
            RuntimeFilterHandle {
                id: self.filter_id,
                ready: OnceLock::from(ready.clone()),
                delivery: None,
            }
        } else if let Some(source) =
            ctx.session_config().get_extension::<RuntimeFilterSource>()
        {
            RuntimeFilterHandle::new(self.filter_id).subscribe(&source)
        } else {
            return self.input.execute(partition, ctx);
        };
        let input = self.input.execute(partition, ctx)?;
        let key = self.key.clone();
        let pruned = MetricBuilder::new(&self.metrics).counter("rows_pruned", partition);
        let mut sampler = None;
        let metrics = self.metrics.clone();
        let unfiltered = filter.delivery.as_ref().map(|_| {
            MetricBuilder::new(&self.metrics).counter("rows_before_filter", partition)
        });
        let stream = input.map(move |batch| {
            let batch = batch?;
            let Some(filter) = filter.received() else {
                if let Some(unfiltered) = &unfiltered {
                    unfiltered.add(batch.num_rows());
                }
                return Ok(batch);
            };
            if batch.num_rows() == 0 {
                return Ok(batch);
            }
            let probe = || {
                let keys = key.evaluate(&batch)?.into_array(batch.num_rows())?;
                probe_mask(&keys, |hash, is_null| filter.contains(hash, is_null))
            };
            let keep = if filter.in_values.is_none() {
                let sampler = sampler.get_or_insert_with(|| BloomSampler {
                    skipped: MetricBuilder::new(&metrics)
                        .counter("bloom_batches_skipped", partition),
                    ..Default::default()
                });
                let Some(mask) = sampler.evaluate(probe)? else {
                    return Ok(batch);
                };
                mask
            } else {
                probe()?
            };
            let filtered = filter_record_batch(&batch, &keep)?;
            pruned.add(batch.num_rows() - filtered.num_rows());
            Ok(filtered)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// A complete distributed Bloom predicate for evaluating decoded scan rows.
pub struct RuntimeFilterBloomExpr {
    key: Arc<dyn PhysicalExpr>,
    filter_id: u64,
    bloom: Arc<[u8]>,
    has_null: bool,
    // Parquet remaps the key for each file. Keep that reader's window local
    // to its expression and out of serialization, hashing and equality.
    sampler: Mutex<BloomSampler>,
}

impl RuntimeFilterBloomExpr {
    /// Construct a probe predicate from a complete Bloom summary.
    pub fn try_new(
        key: Arc<dyn PhysicalExpr>,
        payload: RuntimeFilterPayload,
    ) -> Result<Self> {
        if payload.version != VERSION || payload.bloom.len() != BLOOM_BYTES {
            return internal_err!("Invalid runtime Bloom predicate payload");
        }
        Ok(Self {
            key,
            filter_id: payload.filter_id,
            bloom: payload.bloom.into(),
            has_null: payload.has_null,
            sampler: Mutex::default(),
        })
    }

    pub(crate) fn payload(&self) -> RuntimeFilterPayload {
        RuntimeFilterPayload {
            filter_id: self.filter_id,
            version: VERSION,
            bloom: self.bloom.to_vec(),
            has_null: self.has_null,
            ..Default::default()
        }
    }
}

impl std::hash::Hash for RuntimeFilterBloomExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // The job assigns a unique id to each filter. Avoid hashing its bitset
        // each time the optimizer looks up the expression.
        self.filter_id.hash(state);
        self.key.hash(state);
    }
}

impl Eq for RuntimeFilterBloomExpr {}

impl PartialEq for RuntimeFilterBloomExpr {
    fn eq(&self, other: &Self) -> bool {
        self.key.eq(&other.key)
            && self.filter_id == other.filter_id
            && self.bloom == other.bloom
            && self.has_null == other.has_null
    }
}

impl fmt::Display for RuntimeFilterBloomExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "runtime_bloom({}, {})", self.filter_id, self.key)
    }
}

impl fmt::Debug for RuntimeFilterBloomExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl PhysicalExpr for RuntimeFilterBloomExpr {
    fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }

    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        if batch.num_rows() == 0 {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))));
        }
        let mask = self.sampler.lock().evaluate(|| {
            let keys = self.key.evaluate(batch)?.into_array(batch.num_rows())?;
            probe_mask(&keys, |hash, is_null| {
                if is_null {
                    self.has_null
                } else {
                    bloom_contains(&self.bloom, hash)
                }
            })
        })?;
        Ok(match mask {
            Some(mask) => ColumnarValue::Array(Arc::new(mask)),
            None => ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
        })
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.key]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            key: children.remove(0),
            filter_id: self.filter_id,
            bloom: self.bloom.clone(),
            has_null: self.has_null,
            sampler: Mutex::default(),
        }))
    }
}

/// Position at which a late runtime filter belongs in a reader's predicates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, prost::Enumeration)]
#[repr(i32)]
pub enum PendingFilterKind {
    /// Either representation when there are no other predicates to order.
    Either = 0,
    /// Exact typed IN, evaluated before ordinary row predicates.
    In = 1,
    /// Bloom membership, evaluated after ordinary row predicates.
    Bloom = 2,
}

/// Pass-through predicate until its task receives a matching complete filter.
pub struct PendingRuntimeFilterExpr {
    key: Arc<dyn PhysicalExpr>,
    kind: PendingFilterKind,
    filter_id: u64,
}

impl PendingRuntimeFilterExpr {
    /// Create an unbound predicate for transport with the probe plan.
    pub fn new(
        key: Arc<dyn PhysicalExpr>,
        filter_id: u64,
        kind: PendingFilterKind,
    ) -> Self {
        Self {
            key,
            kind,
            filter_id,
        }
    }

    /// Which representation this predicate can evaluate.
    pub fn kind(&self) -> PendingFilterKind {
        self.kind
    }

    pub(crate) fn filter_id(&self) -> u64 {
        self.filter_id
    }

    /// Keep one predicate unless it needs separate positions around ordinary filters.
    pub fn with_kind(&self, kind: PendingFilterKind) -> Arc<dyn PhysicalExpr> {
        Arc::new(Self::new(self.key.clone(), self.filter_id, kind))
    }

    // Publish the native expression so DataFusion can refresh both its row filter
    // and its statistics predicate for unread row groups.
    pub(crate) fn bind(
        self,
        source: &RuntimeFilterSource,
        schema: &Schema,
    ) -> Arc<dyn PhysicalExpr> {
        let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![self.key.clone()],
            lit(true),
        ));
        let target = predicate.clone();
        let schema = schema.clone();
        let mut result = source.subscribe(self.filter_id).result.clone();
        tokio::spawn(async move {
            if let Ok(ready) = result.wait_for(Option::is_some).await
                && let Some(filter) = ready.as_ref()
                && let Err(error) = self.publish(filter, &schema, &target)
            {
                log::warn!(
                    "Could not install runtime filter {}: {error}",
                    self.filter_id
                );
            }
            target.mark_complete();
        });
        predicate
    }

    fn publish(
        &self,
        filter: &RuntimeFilter,
        schema: &Schema,
        target: &DynamicFilterPhysicalExpr,
    ) -> Result<()> {
        let exact = filter
            .in_values
            .as_ref()
            .filter(|set| set.values().all(Option::is_some));
        if let Some(values) = exact {
            if self.kind != PendingFilterKind::Bloom {
                target.update(exact_in_predicate(
                    &self.key,
                    values.values().flatten().cloned().collect(),
                    filter.has_null,
                    schema,
                )?)?;
            }
        } else if self.kind != PendingFilterKind::In {
            target.update(Arc::new(RuntimeFilterBloomExpr {
                key: self.key.clone(),
                filter_id: self.filter_id,
                bloom: filter.bloom.clone().into(),
                has_null: filter.has_null,
                sampler: Mutex::default(),
            }))?;
        }
        Ok(())
    }
}

impl std::hash::Hash for PendingRuntimeFilterExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.filter_id.hash(state);
        self.kind.hash(state);
        self.key.hash(state);
    }
}

impl Eq for PendingRuntimeFilterExpr {}

impl PartialEq for PendingRuntimeFilterExpr {
    fn eq(&self, other: &Self) -> bool {
        self.key.eq(&other.key)
            && self.filter_id == other.filter_id
            && self.kind == other.kind
    }
}

impl fmt::Display for PendingRuntimeFilterExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let name = match self.kind {
            PendingFilterKind::Either => "runtime_pending",
            PendingFilterKind::In => "runtime_pending_in",
            PendingFilterKind::Bloom => "runtime_pending_bloom",
        };
        write!(f, "{name}({}, {})", self.filter_id, self.key)
    }
}

impl fmt::Debug for PendingRuntimeFilterExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl PhysicalExpr for PendingRuntimeFilterExpr {
    fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }

    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(self.kind != PendingFilterKind::Bloom)
    }

    fn evaluate(&self, _: &RecordBatch) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.key]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self::new(
            children.remove(0),
            self.filter_id,
            self.kind,
        )))
    }
}

/// Harvest only complete build taps from the actually executed task plan.
pub fn collect_reports(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<RuntimeFilterPayload>> {
    let mut reports = Vec::new();
    plan.apply(|node| {
        if let Some(build) = node.downcast_ref::<RuntimeFilterBuildExec>()
            && let Some(report) = build.report()?
        {
            reports.push(report);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serde::BallistaPhysicalExtensionCodec;
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::{collect, common::collect as collect_stream};
    use datafusion::prelude::SessionContext;
    use datafusion_proto::physical_plan::{
        DefaultPhysicalProtoConverter, PhysicalExtensionCodec,
    };
    use futures::FutureExt;
    use prost::Message;

    fn input(partitions: Vec<Vec<Option<&str>>>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "key",
            DataType::Utf8View,
            true,
        )]));
        let batches = partitions
            .into_iter()
            .map(|values| {
                vec![
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(StringViewArray::from(values))],
                    )
                    .unwrap(),
                ]
            })
            .collect::<Vec<_>>();
        MemorySourceConfig::try_new_exec(&batches, schema, None).unwrap()
    }

    fn roundtrip(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let codec = BallistaPhysicalExtensionCodec::default();
        let mut bytes = Vec::new();
        codec
            .try_encode(plan.clone(), &mut bytes, &DefaultPhysicalProtoConverter {})
            .unwrap();
        codec
            .try_decode(
                &bytes,
                &[plan.children()[0].clone()],
                &SessionContext::new().task_ctx(),
                &DefaultPhysicalProtoConverter {},
            )
            .unwrap()
    }

    #[tokio::test]
    async fn runtime_filter_arrives_between_batches() {
        let (send, receive) = tokio::sync::oneshot::channel();
        let receive = Mutex::new(Some(receive));
        let source = RuntimeFilterSource::new(move |_| {
            let receive = receive.lock().take().unwrap();
            async move { receive.await.ok() }.boxed()
        });
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_extension(Arc::new(source)),
        )
        .task_ctx();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "key",
            DataType::Utf8View,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringViewArray::from(vec!["a", "b"]))],
        )
        .unwrap();
        let scan =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone(), batch]], schema, None)
                .unwrap();
        let probe = RuntimeFilterApplyExec::try_new(
            scan,
            7,
            Arc::new(Column::new("key", 0)),
            None,
        )
        .unwrap();
        let source = ctx
            .session_config()
            .get_extension::<RuntimeFilterSource>()
            .unwrap();
        let stats = datafusion::physical_plan::statistics::StatisticsContext::new()
            .compute(&probe, &datafusion::physical_plan::StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows.is_exact(), Some(false));
        let mut stream = probe.execute(0, ctx).unwrap();
        let mut publication = source.subscribe(7).result.clone();
        let first = stream
            .next()
            .now_or_never()
            .expect("probe must start without the filter")
            .unwrap()
            .unwrap();
        assert_eq!(first.num_rows(), 2);

        let mut filter = RuntimeFilter::default();
        let keys =
            std::iter::once("b".to_owned()).chain((0..MAX_VALUES).map(|i| i.to_string()));
        filter
            .update(&(Arc::new(StringViewArray::from_iter_values(keys)) as ArrayRef))
            .unwrap();
        assert!(filter.in_values.is_none());
        send.send(filter.to_proto(7).unwrap()).unwrap();
        publication.changed().await.unwrap();

        let second = stream.try_next().await.unwrap().unwrap();
        assert_eq!(second.num_rows(), 1);
        assert_eq!(
            second
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0),
            "b"
        );
    }

    #[tokio::test]
    async fn runtime_filter_complete_partitions_survive_wire_and_prune() {
        let ctx = SessionContext::new().task_ctx();
        let long_key = "z".repeat(256);
        let build: Arc<dyn ExecutionPlan> = Arc::new(RuntimeFilterBuildExec::new(
            input(vec![
                vec![Some("b"), None],
                vec![Some(long_key.as_str()), Some("b")],
            ]),
            7,
            Arc::new(Column::new("key", 0)),
        ));
        let build = roundtrip(&build);
        collect_stream(build.execute(0, ctx.clone()).unwrap())
            .await
            .unwrap();
        assert!(
            collect_reports(&build).unwrap().is_empty(),
            "partial build must never publish"
        );
        collect_stream(build.execute(1, ctx.clone()).unwrap())
            .await
            .unwrap();
        let payload = collect_reports(&build).unwrap().pop().unwrap();
        let payload =
            RuntimeFilterPayload::decode(payload.encode_to_vec().as_slice()).unwrap();
        let probe: Arc<dyn ExecutionPlan> = Arc::new(
            RuntimeFilterApplyExec::try_new(
                input(vec![vec![
                    Some("a"),
                    Some("b"),
                    Some(long_key.as_str()),
                    Some("zz"),
                    None,
                ]]),
                7,
                Arc::new(Column::new("key", 0)),
                Some(payload),
            )
            .unwrap(),
        );
        let probe = roundtrip(&probe);
        let result = collect(probe.clone(), ctx).await.unwrap();
        let keys = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            keys,
            &StringViewArray::from(vec![Some("b"), Some(long_key.as_str()), None])
        );
        assert_eq!(
            probe
                .metrics()
                .unwrap()
                .sum_by_name("rows_pruned")
                .unwrap()
                .as_usize(),
            2
        );
    }

    #[test]
    fn runtime_filter_union_switches_to_bloom_without_false_negatives() {
        let mut merged = RuntimeFilter::default();
        for partition in 0..3 {
            let mut filter = RuntimeFilter::default();
            filter
                .update(
                    &(Arc::new(Int64Array::from_iter_values(
                        partition * 100..(partition + 1) * 100,
                    )) as ArrayRef),
                )
                .unwrap();
            merged
                .merge(&RuntimeFilter::from_proto(&filter.to_proto(4).unwrap()).unwrap());
        }
        let empty = RuntimeFilter::default().to_proto(4).unwrap();
        merged.merge(&RuntimeFilter::from_proto(&empty).unwrap());
        let proto = merged.to_proto(4).unwrap();
        assert_eq!(
            ScalarValue::try_from(proto.min.as_ref().unwrap()).unwrap(),
            ScalarValue::Int64(Some(0))
        );
        assert_eq!(
            ScalarValue::try_from(proto.max.as_ref().unwrap()).unwrap(),
            ScalarValue::Int64(Some(299))
        );
        assert!(!proto.has_in_set);
        assert!(proto.encode_to_vec().len() < 9000);
        let decoded = RuntimeFilter::from_proto(&proto).unwrap();
        let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..300));
        with_hashes([&keys], &HASH_STATE, |hashes| {
            assert!(hashes.iter().all(|&hash| decoded.contains(hash, false)));
            assert!(
                hashes
                    .iter()
                    .all(|&hash| !RuntimeFilter::default().contains(hash, false))
            );
            Ok(())
        })
        .unwrap();
    }

    #[tokio::test]
    async fn late_filter_reaches_running_parquet_scan() {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::FileScanConfig;
        use datafusion::datasource::physical_plan::{
            FileScanConfigBuilder, ParquetSource,
        };
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::WriterProperties;
        use datafusion_proto::physical_plan::AsExecutionPlan;
        use datafusion_proto::protobuf::PhysicalPlanNode;

        // Both representations must bypass the first batch and then filter
        // rows read later by the same already-running scan.
        for (distinct_keys, filter_rows) in
            [(1, true), (MAX_VALUES + 1, true), (1, false)]
        {
            let mut filter = RuntimeFilter::default();
            let build: ArrayRef = Arc::new(Int64Array::from_iter(
                (0..distinct_keys as i64).map(Some).chain([None]),
            ));
            filter.update(&build).unwrap();
            let candidates: ArrayRef =
                Arc::new(Int64Array::from_iter_values(10_000..10_100));
            let absent =
                probe_mask(&candidates, |hash, is_null| filter.contains(hash, is_null))
                    .unwrap()
                    .iter()
                    .position(|keep| keep == Some(false))
                    .map(|index| 10_000 + index as i64)
                    .unwrap();
            let schema =
                Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![
                    Some(0),
                    Some(absent),
                    None,
                ]))],
            )
            .unwrap();
            let file = tempfile::NamedTempFile::new().unwrap();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(3))
                .build();
            let mut writer =
                ArrowWriter::try_new(file.reopen().unwrap(), schema.clone(), Some(props))
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.write(&batch).unwrap();
            let disjoint = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![absent; 3]))],
            )
            .unwrap();
            writer.write(&disjoint).unwrap();
            writer.close().unwrap();

            let (send, receive) = tokio::sync::oneshot::channel();
            let receive = Mutex::new(Some(receive));
            let source = Arc::new(RuntimeFilterSource::new(move |filter_id| {
                assert_eq!(filter_id, 19);
                let receive = receive.lock().take().expect("one subscription per filter");
                async move { receive.await.ok() }.boxed()
            }));
            let ctx = SessionContext::new_with_config(
                datafusion::prelude::SessionConfig::new()
                    .with_batch_size(3)
                    .with_extension(source.clone()),
            )
            .task_ctx();
            let key = Arc::new(Column::new("key", 0));
            let parquet = ParquetSource::new(schema.clone())
                .with_predicate(Arc::new(PendingRuntimeFilterExpr::new(
                    key,
                    19,
                    if filter_rows {
                        PendingFilterKind::Either
                    } else {
                        PendingFilterKind::In
                    },
                )))
                .with_pushdown_filters(filter_rows)
                .with_reorder_filters(false);
            let scan = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(parquet),
            )
            .with_file(PartitionedFile::new(
                file.path().to_string_lossy(),
                file.as_file().metadata().unwrap().len(),
            ))
            .with_batch_size(Some(3))
            .build();
            let plan = DataSourceExec::from_data_source(scan);
            let codec = BallistaPhysicalExtensionCodec::default();
            let proto = PhysicalPlanNode::try_from_physical_plan(plan, &codec).unwrap();
            let decoded = PhysicalPlanNode::decode(proto.encode_to_vec().as_slice())
                .unwrap()
                .try_into_physical_plan(&ctx, &codec)
                .unwrap();
            let mut stream = decoded.execute(0, ctx).unwrap();
            let predicate = decoded
                .downcast_ref::<DataSourceExec>()
                .unwrap()
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .unwrap()
                .file_source
                .filter()
                .unwrap();
            let publication = predicate
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .unwrap();
            let first = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                stream.try_next(),
            )
            .await
            .expect("scan must start before publication")
            .unwrap()
            .unwrap();
            assert_eq!(first, batch);
            send.send(filter.to_proto(19).unwrap()).unwrap();
            publication.wait_complete().await;

            let remaining = collect_stream(stream).await.unwrap();
            let keys: Vec<_> = remaining
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                })
                .collect();
            if distinct_keys > MAX_VALUES {
                // The late Bloom passes two of three sample rows. The reader must
                // bypass the following disjoint batch instead of hashing it.
                assert_eq!(
                    keys,
                    [
                        Some(0),
                        Some(absent),
                        None,
                        Some(absent),
                        Some(absent),
                        Some(absent)
                    ]
                );
            } else if filter_rows {
                assert_eq!(keys, [Some(0), None]);
            } else {
                assert_eq!(keys, [Some(0), Some(absent), None]);
            }
            if distinct_keys == 1 {
                assert_eq!(
                    decoded
                        .metrics()
                        .unwrap()
                        .sum_by_name("row_groups_pruned_dynamic_filter")
                        .unwrap()
                        .as_usize(),
                    1
                );
            }
        }
    }

    #[test]
    fn runtime_filter_bloom_survives_parquet_predicate_serde() {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{
            FileScanConfig, FileScanConfigBuilder, ParquetSource,
        };
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion_proto::physical_plan::AsExecutionPlan;
        use datafusion_proto::protobuf::PhysicalPlanNode;

        let mut filter = RuntimeFilter::default();
        let build: ArrayRef = Arc::new(Int64Array::from_iter(
            (0..=MAX_VALUES as i64).map(Some).chain([None]),
        ));
        filter.update(&build).unwrap();
        let key = Arc::new(Column::new("key", 0));
        let predicate = Arc::new(
            RuntimeFilterBloomExpr::try_new(key, filter.to_proto(3).unwrap()).unwrap(),
        );
        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
        let source = ParquetSource::new(schema.clone())
            .with_predicate(predicate)
            .with_pushdown_filters(true);
        let conf = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source),
        )
        .with_file(PartitionedFile::new("probe.parquet", 1))
        .build();
        let scan = DataSourceExec::from_data_source(conf);
        let codec = BallistaPhysicalExtensionCodec::default();
        let proto = PhysicalPlanNode::try_from_physical_plan(scan, &codec).unwrap();
        let ctx = SessionContext::new().task_ctx();
        let scan = PhysicalPlanNode::decode(proto.encode_to_vec().as_slice())
            .unwrap()
            .try_into_physical_plan(&ctx, &codec)
            .unwrap();
        let conf = scan
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap();
        let predicate = conf.file_source.filter().unwrap();
        let keys: ArrayRef = Arc::new(Int64Array::from_iter(
            [Some(0), None]
                .into_iter()
                .chain((10_000..10_100).map(Some)),
        ));
        let batch = RecordBatch::try_new(schema, vec![keys.clone()]).unwrap();
        let result = predicate
            .evaluate(&batch)
            .unwrap()
            .into_array(batch.num_rows())
            .unwrap();
        let expected =
            probe_mask(&keys, |hash, is_null| filter.contains(hash, is_null)).unwrap();
        assert!(expected.value(0) && expected.value(1) && expected.has_false());
        assert_eq!(
            result.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &expected
        );
    }

    #[tokio::test]
    async fn runtime_filter_bloom_resamples_after_skipping_batches() {
        let mut filter = RuntimeFilter::default();
        filter
            .update(&(Arc::new(Int64Array::from_iter_values(0..256)) as ArrayRef))
            .unwrap();
        let payload = filter.to_proto(0).unwrap();
        assert!(!payload.has_in_set);

        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
        let batch = |keys: Vec<Option<i64>>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(keys))])
                .unwrap()
        };
        // A weak sample passes through intact. Empty batches do not advance the window.
        let mut batches = vec![
            batch(vec![Some(0), Some(1), None]),
            RecordBatch::new_empty(schema.clone()),
        ];
        batches.extend(std::iter::repeat_n(
            batch(vec![None]),
            BLOOM_SAMPLE_INTERVAL - 1,
        ));
        // Exactly 50% must filter the sample and re-enable the next batch.
        batches.extend([batch(vec![Some(0), None]), batch(vec![None])]);
        let scan = MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap();
        let apply = RuntimeFilterApplyExec::try_new(
            scan,
            0,
            Arc::new(Column::new("key", 0)),
            Some(payload),
        )
        .unwrap();
        let result =
            collect_stream(apply.execute(0, SessionContext::new().task_ctx()).unwrap())
                .await
                .unwrap();
        let rows: Vec<_> = result.iter().map(RecordBatch::num_rows).collect();
        let mut expected = vec![3, 0];
        expected.extend(std::iter::repeat_n(1, BLOOM_SAMPLE_INTERVAL - 1));
        expected.extend([1, 0]);
        assert_eq!(rows, expected);
        assert_eq!(
            apply
                .metrics()
                .unwrap()
                .sum_by_name("bloom_batches_skipped")
                .unwrap()
                .as_usize(),
            BLOOM_SAMPLE_INTERVAL - 1
        );
    }

    #[test]
    fn runtime_filter_saturation_preserves_later_bounds_and_nulls() {
        let mut filter = RuntimeFilter::default();
        filter
            .update(&(Arc::new(Int64Array::from_iter_values(0..1_000_000)) as ArrayRef))
            .unwrap();
        assert!(filter.is_saturated());
        filter
            .update(
                &(Arc::new(Int64Array::from(vec![Some(-1), Some(2_000_000), None]))
                    as ArrayRef),
            )
            .unwrap();
        let payload = filter.to_proto(1).unwrap();
        assert!(payload.has_null);
        assert_eq!(
            ScalarValue::try_from(payload.min.as_ref().unwrap()).unwrap(),
            ScalarValue::Int64(Some(-1))
        );
        assert_eq!(
            ScalarValue::try_from(payload.max.as_ref().unwrap()).unwrap(),
            ScalarValue::Int64(Some(2_000_000))
        );
    }
}
