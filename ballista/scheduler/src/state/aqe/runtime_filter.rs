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

//! Job-scoped runtime filter hub. Keeping it in the execution graph gives
//! `(job_id, filter_id)` isolation and ties cleanup to the job's existing lifetime.
//! Reports stay in TaskInfo: task/stage retry and executor-loss handling already
//! invalidate those statuses, so a separate partial-report cache cannot go stale.

use super::runtime_filter_planner::ProbeBinding;
use crate::physical_optimizer::filter_pushdown::FilterPushdown;
use crate::state::execution_stage::{ExecutionStage, TaskInfo};
use ballista_core::execution_plans::runtime_filter::RuntimeFilter;
use ballista_core::execution_plans::runtime_filter::{
    PendingFilterKind, PendingRuntimeFilterExpr, RuntimeFilterBloomExpr,
    exact_in_predicate,
};
use ballista_core::execution_plans::{RuntimeFilterApplyExec, RuntimeFilterBuildExec};
use ballista_core::serde::protobuf::{RuntimeFilterPayload, task_status};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExpr, conjunction, split_conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::PushedDown;
use datafusion::prelude::SessionConfig;
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::watch;

type FilterSubscription = watch::Receiver<Option<RuntimeFilterPayload>>;

#[derive(Debug, Default)]
pub(super) struct RuntimeFilterRegistry {
    producers: HashMap<u64, usize>,
    pending: HashMap<u64, watch::Sender<Option<RuntimeFilterPayload>>>,
    // Late task waves reuse the final decision for this producer attempt.
    published: HashMap<u64, (usize, FilterSubscription)>,
    // Consumed once before dispatch; retries keep the specialized plan.
    probes: HashMap<usize, Vec<ProbeBinding>>,
}

// A graph snapshot must not publish to tasks running on the original graph.
// Completed subscriptions are immutable and can safely share their payload.
impl Clone for RuntimeFilterRegistry {
    fn clone(&self) -> Self {
        Self {
            producers: self.producers.clone(),
            probes: self.probes.clone(),
            pending: self
                .pending
                .keys()
                .map(|&id| (id, watch::channel(None).0))
                .collect(),
            published: self.published.clone(),
        }
    }
}

impl RuntimeFilterRegistry {
    pub fn register(
        &mut self,
        stage_id: usize,
        plan: &dyn ExecutionPlan,
        probes: Vec<ProbeBinding>,
    ) {
        if !probes.is_empty() {
            self.probes.insert(stage_id, probes);
        }
        self.register_builds(stage_id, plan);
    }

    fn register_builds(&mut self, stage_id: usize, plan: &dyn ExecutionPlan) {
        if let Some(build) = plan.downcast_ref::<RuntimeFilterBuildExec>() {
            self.producers.insert(build.filter_id, stage_id);
        }
        for child in plan.children() {
            self.register_builds(stage_id, child.as_ref());
        }
    }

    /// Bind ready filters and subscribe to unfinished producers before dispatch.
    pub fn prepare(
        &mut self,
        stage_id: usize,
        plan: Arc<dyn ExecutionPlan>,
        stages: &HashMap<usize, ExecutionStage>,
        config: &SessionConfig,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Binding is attempted once, including when the caller falls back
        // after an invalid report. Later tasks must keep the same stage plan.
        let Some(bindings) = self.probes.remove(&stage_id) else {
            return Ok(plan);
        };
        let mut next_scan = 0;
        let mut probe_scans = Vec::new();
        let plan = plan
            .transform_up(|node| {
                // Let DataFusion move eligible ordinary predicates down the
                // same probe pipeline, preserving projection and limit semantics.
                if let Some(parent) = node.downcast_ref::<FilterExec>()
                    && leads_to_probe_scan(parent.input(), &probe_scans)
                {
                    let plan = FilterPushdown::new().optimize(node, config.options())?;
                    return Ok(Transformed::yes(order_reader_predicates(
                        plan,
                        false,
                        &mut probe_scans,
                    )?));
                }
                if !node.is::<DataSourceExec>() {
                    return Ok(Transformed::no(node));
                }
                let scan_index = next_scan;
                next_scan += 1;
                let mut scan = node.clone();
                let schema = node.schema();
                let mut fallback = Vec::new();
                for binding in bindings
                    .iter()
                    .filter(|probe| probe.scan_index == scan_index)
                {
                    let Some(field) =
                        schema.fields().get(binding.column).filter(|field| {
                            field.name() == binding.field.name()
                                && field.data_type() == binding.field.data_type()
                        })
                    else {
                        continue;
                    };
                    let id = binding.filter_id;
                    let producer =
                        self.producers.get(&id).and_then(|stage| stages.get(stage));
                    let payload = if let Some((attempt, tasks)) =
                        producer.and_then(completed_attempt)
                    {
                        let result = self.finalized(id, attempt, tasks)?;
                        let Some(payload) = result.borrow().clone() else {
                            continue;
                        };
                        Some(payload)
                    } else if matches!(producer, Some(ExecutionStage::Failed(_))) {
                        continue;
                    } else {
                        self.pending
                            .entry(id)
                            .or_insert_with(|| watch::channel(None).0);
                        None
                    };
                    let key: Arc<dyn PhysicalExpr> =
                        Arc::new(Column::new(field.name(), binding.column));
                    if binding.reader_only
                        && payload.as_ref().is_some_and(|p| !has_exact_in(p))
                    {
                        continue;
                    }
                    if push_into_parquet(
                        &mut scan,
                        &key,
                        id,
                        payload.as_ref(),
                        config,
                        codec,
                    )? {
                        scan = order_reader_predicates(scan, true, &mut probe_scans)?;
                    } else if !binding.reader_only {
                        fallback.push((id, key, payload));
                    }
                }
                for (id, key, payload) in fallback {
                    scan = Arc::new(RuntimeFilterApplyExec::try_new(
                        scan, id, key, payload,
                    )?);
                }
                Ok(if Arc::ptr_eq(&scan, &node) {
                    Transformed::no(node)
                } else {
                    Transformed::yes(scan)
                })
            })?
            .data;
        Ok(plan)
    }

    fn finalized(
        &mut self,
        id: u64,
        attempt: usize,
        tasks: &[TaskInfo],
    ) -> Result<FilterSubscription> {
        if let Some((published_attempt, result)) = self.published.get(&id)
            && *published_attempt == attempt
        {
            return Ok(result.clone());
        }
        // A closed watch with no value signals a final bypass to every subscriber.
        let result = watch::channel(completed_filter(id, tasks)?).1;
        self.published.insert(id, (attempt, result.clone()));
        Ok(result)
    }

    pub(super) fn subscribe(
        &mut self,
        id: u64,
        stages: &HashMap<usize, ExecutionStage>,
    ) -> Result<Option<FilterSubscription>> {
        if let Some(sender) = self.pending.get(&id) {
            return Ok(Some(sender.subscribe()));
        }
        let Some(stage) = self.producers.get(&id).and_then(|id| stages.get(id)) else {
            return Ok(None);
        };
        if let Some((attempt, tasks)) = completed_attempt(stage) {
            return self.finalized(id, attempt, tasks).map(Some);
        }
        if matches!(stage, ExecutionStage::Failed(_)) {
            return Ok(None);
        }
        Ok(Some(
            self.pending
                .entry(id)
                .or_insert_with(|| watch::channel(None).0)
                .subscribe(),
        ))
    }

    pub(super) fn publish(&mut self, stage_id: usize, stage: &ExecutionStage) {
        let Some((attempt, tasks)) = completed_attempt(stage) else {
            return;
        };
        self.pending.retain(|&id, sender| {
            if self.producers.get(&id) != Some(&stage_id) {
                return true;
            }
            if sender.receiver_count() == 0 {
                return false;
            }
            let payload = completed_filter(id, tasks).unwrap_or_else(|error| {
                log::warn!("Could not publish runtime filter {id}: {error}");
                None
            });
            sender.send_replace(payload);
            self.published.insert(id, (attempt, sender.subscribe()));
            false
        });
    }
}

fn completed_attempt(stage: &ExecutionStage) -> Option<(usize, &[TaskInfo])> {
    match stage {
        ExecutionStage::Successful(stage) => {
            Some((stage.stage_attempt_num, &stage.task_infos))
        }
        ExecutionStage::Running(stage) if stage.is_successful() => {
            Some((stage.stage_attempt_num, &stage.task_infos))
        }
        _ => None,
    }
}

fn leads_to_probe_scan(
    mut input: &Arc<dyn ExecutionPlan>,
    scans: &[Arc<dyn ExecutionPlan>],
) -> bool {
    while !scans.is_empty() {
        if scans.iter().any(|scan| Arc::ptr_eq(scan, input)) {
            return true;
        }
        let children = input.children();
        let [child] = children.as_slice() else { break };
        input = *child;
    }
    false
}

/// Keep statistics-only IN pushdown even when the reader leaves row filtering to Apply.
/// Returns true only if the reader also evaluates the predicate on rows.
fn push_into_parquet(
    child: &mut Arc<dyn ExecutionPlan>,
    key: &Arc<dyn PhysicalExpr>,
    id: u64,
    payload: Option<&RuntimeFilterPayload>,
    config: &SessionConfig,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<bool> {
    let Some(exec) = child.downcast_ref::<DataSourceExec>() else {
        return Ok(false);
    };
    let Some(files) = exec.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(false);
    };
    let Some(parquet) = files.file_source.downcast_ref::<ParquetSource>() else {
        return Ok(false);
    };
    let filter_rows = parquet.table_parquet_options().global.pushdown_filters
        || config.options().execution.parquet.pushdown_filters;
    if !filter_rows && payload.is_some_and(|p| !has_exact_in(p)) {
        return Ok(false);
    }
    let reader_schema = files
        .file_source
        .table_schema()
        .schema_without_virtual_columns();
    // FileScanConfig inlines the projection into a pushed predicate. Evaluating
    // a computed key twice can change its value or bypass a guarding filter.
    if let Some(projection) = files.file_source.projection()
        && !projection.unproject_expr(key)?.is::<Column>()
    {
        return Ok(false);
    }
    if files.limit.is_some()
        || files
            .file_source
            .filter()
            .map(|p| {
                p.exists(|e| {
                    Ok(e.is_volatile_node()
                        || e.downcast_ref::<Column>().is_some_and(|col| {
                            reader_schema.index_of(col.name()).is_err()
                        }))
                })
            })
            .transpose()?
            .unwrap_or(false)
    {
        return Ok(false);
    }
    // FileScanConfig remaps keys for projected scans and reports unsupported predicates.
    let predicate = if let Some(payload) = payload {
        let Some(predicate) =
            probe_predicate(key, payload, child.schema().as_ref(), codec)?
        else {
            return Ok(false);
        };
        predicate
    } else {
        let pending: Arc<dyn PhysicalExpr> = Arc::new(PendingRuntimeFilterExpr::new(
            key.clone(),
            id,
            // Even without row filtering, late IN sets can prune unread row groups.
            if filter_rows {
                PendingFilterKind::Either
            } else {
                PendingFilterKind::In
            },
        ));
        if !can_serialize(&pending, codec) {
            return Ok(false);
        }
        pending
    };
    let result = files.try_pushdown_filters(vec![predicate], config.options())?;
    let Some(source) = result.updated_node else {
        return Ok(false);
    };
    *child = Arc::new(exec.clone().with_data_source(source));
    Ok(matches!(result.filters.as_slice(), [PushedDown::Yes]))
}

fn has_exact_in(payload: &RuntimeFilterPayload) -> bool {
    payload.has_in_set && payload.in_values.len() == payload.in_hashes.len()
}

fn can_serialize(
    predicate: &Arc<dyn PhysicalExpr>,
    codec: &dyn PhysicalExtensionCodec,
) -> bool {
    datafusion_proto::physical_plan::to_proto::serialize_physical_expr(predicate, codec)
        .is_ok()
}

fn probe_predicate(
    key: &Arc<dyn PhysicalExpr>,
    payload: &RuntimeFilterPayload,
    schema: &datafusion::arrow::datatypes::Schema,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let predicate: Arc<dyn PhysicalExpr> = if has_exact_in(payload) {
        let values = payload
            .in_values
            .iter()
            .map(|value| Ok(ScalarValue::try_from(value)?))
            .collect::<Result<Vec<_>>>()?;
        exact_in_predicate(key, values, payload.has_null, schema)?
    } else {
        // Every complete summary carries Bloom bits, even when exact literals were omitted.
        let bloom: Arc<dyn PhysicalExpr> = Arc::new(RuntimeFilterBloomExpr::try_new(
            key.clone(),
            payload.clone(),
        )?);
        if !can_serialize(&bloom, codec) {
            return Ok(None);
        }
        bloom
    };

    Ok(Some(predicate))
}

fn order_reader_predicates(
    plan: Arc<dyn ExecutionPlan>,
    added_runtime_predicate: bool,
    probe_scans: &mut Vec<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(exec) = node.downcast_ref::<DataSourceExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(files) = exec.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(Transformed::no(node));
        };
        let Some(parquet) = files.file_source.downcast_ref::<ParquetSource>() else {
            return Ok(Transformed::no(node));
        };
        let Some(predicate) = files.file_source.filter() else {
            return Ok(Transformed::no(node));
        };
        let mut predicates = split_conjunction(&predicate);
        // ParquetSource appends the remapped runtime predicate to the scan's
        // existing conjunction. Give a new exact set first use of the rows.
        if added_runtime_predicate
            && predicates.last().is_some_and(|p| {
                !p.is::<RuntimeFilterBloomExpr>() && !p.is::<PendingRuntimeFilterExpr>()
            })
        {
            predicates.rotate_right(1);
        }
        // A single late predicate needs only one reader pass. Reserve separate
        // positions only when another predicate must run between IN and Bloom.
        let mut ordered = Vec::with_capacity(predicates.len());
        let mut seen = HashSet::new();
        for &expr in &predicates {
            if !seen.insert(expr.clone()) {
                continue;
            }
            if predicates.len() > 1
                && !parquet.table_parquet_options().global.reorder_filters
                && let Some(pending) = expr.downcast_ref::<PendingRuntimeFilterExpr>()
                && pending.kind() == PendingFilterKind::Either
            {
                ordered.push(pending.with_kind(PendingFilterKind::In));
                ordered.push(pending.with_kind(PendingFilterKind::Bloom));
            } else {
                ordered.push(expr.clone());
            }
        }
        ordered.sort_by_key(|expr| {
            match expr
                .downcast_ref::<PendingRuntimeFilterExpr>()
                .map(|p| p.kind())
            {
                Some(PendingFilterKind::In) => 0,
                Some(PendingFilterKind::Bloom) => 2,
                _ if expr.is::<RuntimeFilterBloomExpr>() => 2,
                _ => 1,
            }
        });
        let mut files = files.clone();
        files.file_source = Arc::new(parquet.with_predicate(conjunction(ordered)));
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(exec.clone().with_data_source(Arc::new(files)));
        probe_scans.push(scan.clone());
        Ok(Transformed::yes(scan))
    })
    .map(|t| t.data)
}

fn completed_filter(id: u64, tasks: &[TaskInfo]) -> Result<Option<RuntimeFilterPayload>> {
    let mut merged = RuntimeFilter::default();
    for task in tasks {
        // Existing retry/loss handling invalidates old successful slices.
        if let task_status::Status::Successful(success) = &task.task_status {
            let Some(report) = success.runtime_filters.iter().find(|p| p.filter_id == id)
            else {
                return Ok(None);
            };
            merged.merge(&RuntimeFilter::from_proto(report)?);
        }
    }
    // Decide once before serializing a payload for the probe tasks.
    if merged.is_nearly_saturated() {
        return Ok(None);
    }
    merged.to_proto(id).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::execution_graph::create_task_info;
    use crate::state::execution_stage::RunningStage;
    use ballista_core::execution_plans::runtime_filter::collect_reports;
    use ballista_core::serde::BallistaPhysicalExtensionCodec;
    use ballista_core::serde::protobuf::SuccessfulTask;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::{BinaryExpr, InListExpr, lit};
    use datafusion::physical_plan::collect;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn source(values: impl IntoIterator<Item = i64>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(values))],
        )
        .unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap()
    }

    async fn report(values: impl IntoIterator<Item = i64>) -> RuntimeFilterPayload {
        let build: Arc<dyn ExecutionPlan> = Arc::new(RuntimeFilterBuildExec::new(
            source(values),
            3,
            Arc::new(Column::new("k", 0)),
        ));
        collect(build.clone(), SessionContext::new().task_ctx())
            .await
            .unwrap();
        collect_reports(&build).unwrap().pop().unwrap()
    }

    #[tokio::test]
    async fn runtime_filter_keeps_computed_keys_above_the_scan() {
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};

        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let computed = Arc::new(BinaryExpr::new(key.clone(), Operator::Plus, lit(1_i64)));
        let parquet = ParquetSource::new(source([]).schema()).with_pushdown_filters(true);
        let files = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(parquet),
        )
        .build();
        let projection = ProjectionExprs::new([ProjectionExpr::new(computed, "k")]);
        let projected = files
            .try_swapping_with_projection(&projection)
            .unwrap()
            .unwrap();
        let mut scan: Arc<dyn ExecutionPlan> = Arc::new(DataSourceExec::new(projected));
        let payload = report([1]).await;
        assert!(
            !push_into_parquet(
                &mut scan,
                &key,
                3,
                Some(&payload),
                &SessionConfig::new(),
                &BallistaPhysicalExtensionCodec::default()
            )
            .unwrap()
        );
    }

    #[tokio::test]
    async fn runtime_filter_orders_join_predicates_around_existing_scan_filters() {
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::logical_expr::Operator;

        let schema = source([]).schema();
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let range: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(key.clone(), Operator::Gt, lit(0_i64)));
        let sql_in: Arc<dyn PhysicalExpr> = Arc::new(
            InListExpr::try_new(
                key.clone(),
                vec![lit(2_i64), lit(3_i64)],
                false,
                &schema,
            )
            .unwrap(),
        );
        let parquet = ParquetSource::new(schema.clone())
            .with_pushdown_filters(true)
            .with_reorder_filters(true)
            .with_predicate(conjunction([range.clone(), sql_in.clone()]));
        let files = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(parquet),
        )
        .build();
        let mut scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(files);
        let config = SessionConfig::new();
        let mut small = report([2, 98]).await;
        small.filter_id = 4;
        let codec = BallistaPhysicalExtensionCodec::default();
        let expected_in = probe_predicate(&key, &small, &schema, &codec)
            .unwrap()
            .unwrap();
        let payload = report(0..160).await;
        // A scheduler codec without extension expressions must keep Apply.
        let native_only =
            datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec {};
        assert!(
            !push_into_parquet(&mut scan, &key, 3, Some(&payload), &config, &native_only)
                .unwrap()
        );
        for payload in [payload, small] {
            assert!(
                push_into_parquet(
                    &mut scan,
                    &key,
                    payload.filter_id,
                    Some(&payload),
                    &config,
                    &codec
                )
                .unwrap()
            );
            scan = order_reader_predicates(scan, true, &mut vec![]).unwrap();
        }
        let exec = scan.downcast_ref::<DataSourceExec>().unwrap();
        let files = exec.data_source().downcast_ref::<FileScanConfig>().unwrap();
        let parquet = files.file_source.downcast_ref::<ParquetSource>().unwrap();
        assert!(parquet.table_parquet_options().global.reorder_filters);
        let predicate = files.file_source.filter().unwrap();
        let expressions = split_conjunction(&predicate);
        assert_eq!(expressions.len(), 4);
        assert_eq!(&expressions[..3], [&expected_in, &range, &sql_in]);
        assert!(expressions[3].is::<RuntimeFilterBloomExpr>());
    }

    #[test]
    fn dispatch_installs_pending_predicates_in_the_reader() {
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::execution::object_store::ObjectStoreUrl;
        let schema = source([]).schema();
        let ordinary: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            datafusion::logical_expr::Operator::Gt,
            lit(0_i64),
        ));
        let parquet = ParquetSource::new(schema)
            .with_pushdown_filters(true)
            .with_predicate(ordinary.clone());
        let files = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(parquet),
        )
        .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(files);
        let mut hub = RuntimeFilterRegistry::default();
        hub.register(
            2,
            scan.as_ref(),
            vec![ProbeBinding {
                scan_index: 0,
                filter_id: 3,
                reader_only: false,
                column: 0,
                field: scan.schema().fields()[0].clone(),
            }],
        );
        let prepared = hub
            .prepare(
                2,
                scan,
                &HashMap::new(),
                &SessionConfig::new(),
                &BallistaPhysicalExtensionCodec::default(),
            )
            .unwrap();
        let reader = prepared.downcast_ref::<DataSourceExec>().unwrap();
        let files = reader
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap();
        let predicate = files.file_source.filter().unwrap();
        let predicates = split_conjunction(&predicate);
        let [first, existing, last] = predicates.as_slice() else {
            panic!("{predicate}");
        };
        assert_eq!(
            first
                .downcast_ref::<PendingRuntimeFilterExpr>()
                .unwrap()
                .kind(),
            PendingFilterKind::In
        );
        assert_eq!(*existing, &ordinary);
        assert_eq!(
            last.downcast_ref::<PendingRuntimeFilterExpr>()
                .unwrap()
                .kind(),
            PendingFilterKind::Bloom
        );
    }

    fn task(
        id: usize,
        partition: usize,
        payload: Option<RuntimeFilterPayload>,
    ) -> TaskInfo {
        let mut task = create_task_info("e".into(), id);
        task.global_input_partition_ids = vec![partition];
        if let Some(payload) = payload {
            task.task_status = task_status::Status::Successful(SuccessfulTask {
                runtime_filters: vec![payload],
                ..Default::default()
            });
        }
        task
    }

    async fn keys(plan: Arc<dyn ExecutionPlan>) -> Vec<i64> {
        let batches = collect(plan, SessionContext::new().task_ctx())
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    #[tokio::test]
    async fn runtime_filter_hub_uses_only_complete_current_attempts() {
        let build: Arc<dyn ExecutionPlan> = Arc::new(RuntimeFilterBuildExec::new(
            source([]),
            3,
            Arc::new(Column::new("k", 0)),
        ));
        let mut stage = RunningStage::new(
            1,
            0,
            build,
            2,
            vec![],
            HashMap::new(),
            Arc::new(SessionConfig::new()),
        );
        stage.pending.next_slice(2);
        stage.task_infos = vec![task(0, 0, Some(report([1]).await)), task(1, 1, None)];
        let mut stages = HashMap::from([(1, ExecutionStage::Running(stage))]);
        let probe = source([1, 2, 3, 4]);
        let mut hub = RuntimeFilterRegistry::default();
        hub.register(1, stages[&1].plan(), vec![]);
        let binding = ProbeBinding {
            scan_index: 0,
            filter_id: 3,
            reader_only: false,
            column: 0,
            field: probe.schema().fields()[0].clone(),
        };
        hub.register(2, probe.as_ref(), vec![binding.clone()]);
        let bypass = hub
            .prepare(
                2,
                probe.clone(),
                &stages,
                &Default::default(),
                &BallistaPhysicalExtensionCodec::default(),
            )
            .unwrap();
        assert!(bypass.is::<RuntimeFilterApplyExec>());
        let delivery = hub.subscribe(3, &stages).unwrap().unwrap();
        assert!(!delivery.has_changed().unwrap());
        assert_eq!(keys(bypass.clone()).await, [1, 2, 3, 4]);
        let ExecutionStage::Running(stage) = stages.get_mut(&1).unwrap() else {
            unreachable!()
        };
        // Drop the lost attempt's key 1; only replacement slices may contribute.
        stage.reset_task_info(0);
        stage.task_infos[1] = task(1, 1, Some(report([2]).await));
        stage.pending.next_slice(1);
        stage.task_infos.push(task(2, 0, Some(report([3]).await)));
        let mut snapshot = hub.clone();
        snapshot.publish(1, &stages[&1]);
        assert!(!delivery.has_changed().unwrap());
        hub.publish(1, &stages[&1]);
        let arrived = delivery.borrow().clone().unwrap();
        let late = hub.subscribe(3, &stages).unwrap().unwrap();
        assert!(delivery.same_channel(&late));
        let apply = bypass.downcast_ref::<RuntimeFilterApplyExec>().unwrap();
        assert_eq!(
            keys(Arc::new(apply.with_payload(arrived).unwrap())).await,
            [2, 3]
        );
        // The pending stage plan survives retries and can subscribe again.
        let frozen = hub
            .prepare(
                2,
                bypass,
                &stages,
                &Default::default(),
                &BallistaPhysicalExtensionCodec::default(),
            )
            .unwrap();
        assert_eq!(keys(frozen).await, [1, 2, 3, 4]);
        // Only the targeted occurrence of a shared scan should be filtered.
        let union = datafusion::physical_plan::union::UnionExec::try_new(vec![
            probe.clone(),
            probe.clone(),
        ])
        .unwrap();
        hub.register(
            3,
            union.as_ref(),
            vec![ProbeBinding {
                scan_index: 1,
                ..binding.clone()
            }],
        );
        let plan = hub
            .prepare(
                3,
                union,
                &stages,
                &Default::default(),
                &BallistaPhysicalExtensionCodec::default(),
            )
            .unwrap();
        assert!(Arc::ptr_eq(plan.children()[0], &probe));
        assert_eq!(keys(plan.children()[1].clone()).await, [2, 3]);

        // A changed scan column must not receive the completed filter.
        hub.register(4, probe.as_ref(), vec![binding]);
        let other_schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )]));
        let other: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![]], other_schema, None).unwrap();
        let mismatch = hub
            .prepare(
                4,
                other.clone(),
                &stages,
                &Default::default(),
                &BallistaPhysicalExtensionCodec::default(),
            )
            .unwrap();
        assert!(Arc::ptr_eq(&mismatch, &other));
    }

    #[tokio::test]
    async fn runtime_filter_hub_skips_a_nearly_saturated_payload() {
        let payload = report(0..120_000).await;
        assert!(!RuntimeFilter::from_proto(&payload).unwrap().is_saturated());
        let tasks = [task(0, 0, Some(payload))];
        assert!(completed_filter(3, &tasks).unwrap().is_none());
    }
}
