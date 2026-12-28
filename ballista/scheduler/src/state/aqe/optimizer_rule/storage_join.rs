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

//! Reuse matching storage layouts before AQE creates exchanges.

use crate::state::aqe::execution_plan::{DynamicJoinSelectionExec, JoinSelectionAction};
use ballista_core::config::BallistaConfig;
use datafusion::common::{JoinType, Result};
use datafusion::physical_expr::PhysicalPartitioning;
use datafusion::physical_plan::{
    ExecutionPlanProperties, Partitioning, StatisticsArgs, joins::PartitionMode,
    statistics::StatisticsContext,
};
use std::sync::Arc;

/// Query-local decisions collected only while planning EXPLAIN. Recording at
/// the rule's decision points keeps diagnostics and optimization in agreement.
#[derive(Debug, Clone, Default)]
pub(crate) struct StorageJoinDiagnostics(Arc<parking_lot::Mutex<Vec<String>>>);

impl StorageJoinDiagnostics {
    pub(crate) fn render(&self) -> String {
        self.0.lock().join("\n")
    }

    pub(crate) fn record(
        &self,
        id: usize,
        reason: &str,
        grouping: Option<&dyn PhysicalPartitioning>,
    ) {
        let mut decision = format!("StoragePartitionJoin: join={id}, {reason}");
        if let Some(grouping) = grouping {
            decision.push_str(&format!(
                ", layout={grouping}, effective_groups={}",
                grouping.partition_count()
            ));
        }
        self.0.lock().push(decision);
    }
}

/// Called by AQE after broadcast selection, before creating exchanges.
pub(crate) fn try_storage_join(
    join: &DynamicJoinSelectionExec,
    config: &BallistaConfig,
    build_is_right: bool,
    diagnostics: Option<&StorageJoinDiagnostics>,
) -> Result<Option<JoinSelectionAction>> {
    let record = |reason: &str, grouping: Option<&dyn PhysicalPartitioning>| {
        log::debug!("StoragePartitionJoin: join={}, {reason}", join.plan_id);
        if let Some(diagnostics) = diagnostics {
            diagnostics.record(join.plan_id, reason, grouping);
        }
    };
    let unchanged = |reason: &str| {
        record(reason, None);
        Ok(None)
    };
    if join.join_type != JoinType::Inner
        || join.null_aware
        || join.null_equality != datafusion::common::NullEquality::NullEqualsNothing
    {
        return unchanged("fallback: unsupported join semantics");
    }
    let (Partitioning::Custom(left), Partitioning::Custom(right)) = (
        join.left.output_partitioning(),
        join.right.output_partitioning(),
    ) else {
        return unchanged("fallback: inputs do not expose storage groups");
    };
    // Distribution satisfaction treats every singleton as key-partitioned.
    // SPJ needs the actual storage keys even after scan pruning.
    let left_eq = join.left.equivalence_properties().eq_group();
    let right_eq = join.right.equivalence_properties().eq_group();
    let keys_match = join.on.len() == left.keys().len()
        && join.on.len() == right.keys().len()
        && join
            .on
            .iter()
            .zip(left.keys().iter().zip(right.keys()))
            .all(|((left_key, right_key), (left_group, right_group))| {
                left_eq.exprs_equal(left_key, left_group)
                    && right_eq.exprs_equal(right_key, right_group)
            });
    if !keys_match {
        return unchanged("fallback: join keys do not match storage keys");
    }
    if left.partition_count() != right.partition_count()
        || !join
            .left
            .output_partitioning()
            .relationship(join.right.output_partitioning())
            .is_equal()
    {
        return unchanged("fallback: storage layouts differ");
    }
    record("selected: compatible storage groups", Some(left.as_ref()));
    grouped_join(
        join,
        build_is_right,
        config.hash_join_max_build_partition_bytes(),
    )
    .map(Some)
}

fn grouped_join(
    join: &DynamicJoinSelectionExec,
    build_is_right: bool,
    budget: usize,
) -> Result<JoinSelectionAction> {
    let build = if build_is_right {
        &join.right
    } else {
        &join.left
    };
    // With no shuffle to measure the build, an unknown or oversized group needs a spillable join.
    if budget != 0 {
        let stats = StatisticsContext::new();
        for partition in 0..build.output_partitioning().partition_count() {
            let args = StatisticsArgs::new().with_partition(Some(partition));
            let group = stats.compute(build.as_ref(), &args)?;
            if group
                .total_byte_size
                .get_value()
                .is_none_or(|&bytes| bytes > budget)
            {
                return join.to_sort_merge_join().map(JoinSelectionAction::Sort);
            }
        }
    }
    join.to_hash_join(PartitionMode::Partitioned)
        .map(JoinSelectionAction::Hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::aqe::planner::AdaptivePlanner;
    use crate::test_utils::storage::{
        BucketFile, BucketedParquetManifest, BucketedParquetTable,
    };
    use ballista_core::config::{
        BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES, BALLISTA_STORAGE_PARTITION_JOIN,
    };
    use ballista_core::extension::SessionConfigExt;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::{ExecutionPlan, displayable};
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn source(buckets: u32, num_rows: Option<usize>) -> Arc<BucketedParquetTable> {
        Arc::new(
            BucketedParquetTable::try_new(
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
                BucketedParquetManifest {
                    object_store_url: "file://".into(),
                    key: "id".into(),
                    buckets,
                    files: vec![BucketFile {
                        path: "planning-only.parquet".into(),
                        size: 1024,
                        bucket: Some(0),
                        num_rows,
                    }],
                },
            )
            .unwrap(),
        )
    }

    async fn planned(
        left: u32,
        right: u32,
        sort: bool,
        num_rows: Option<usize>,
    ) -> String {
        let config = SessionConfig::new_with_ballista()
            .with_target_partitions(16)
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, true)
            .set_u64(
                BALLISTA_HASH_JOIN_MAX_BUILD_PARTITION_BYTES,
                if sort { 1 } else { 0 },
            )
            .with_ballista_broadcast_join_threshold_bytes(0)
            .set_u64(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                0,
            )
            .set_u64(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                0,
            );
        let ctx = SessionContext::new_with_config(config);
        ctx.register_table("a", source(left, num_rows)).unwrap();
        ctx.register_table("b", source(right, num_rows)).unwrap();
        let logical = ctx
            .sql("select a.id from a join b on a.id=b.id")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let planner = AdaptivePlanner::try_new(&ctx, &logical, "spj".into(), None)
            .await
            .unwrap();
        let executed = displayable(planner.current_plan())
            .indent(false)
            .to_string();
        let explained =
            crate::state::distributed_explain::generate_distributed_explain_plan(
                &"spj".into(),
                &ctx,
                Arc::new(logical),
                None,
            )
            .await
            .unwrap();
        assert!(explained.ends_with(&executed), "{explained}\n{executed}");
        explained
    }

    #[tokio::test]
    async fn unmeasured_grouped_join_outputs_keep_the_broadcast_guard() {
        use datafusion::catalog::TableProvider;
        use datafusion::physical_expr::{PhysicalExpr, expressions::Column};
        use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};

        let config = SessionConfig::new_with_ballista()
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, true)
            .with_ballista_broadcast_join_threshold_bytes(16 * 1024)
            .with_ballista_broadcast_join_threshold_rows(2_000);
        let ctx = SessionContext::new_with_config(config.clone());
        let small = source(4, Some(1_000))
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let large = source(4, Some(1_000_000_000))
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let probe = source(4, Some(300_000_000))
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let key = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let on = vec![(key.clone(), key)];
        // Without distinct counts, this join's small estimate cannot bound its
        // fan-out. Storage grouping does not make that estimate measured.
        let inner: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExecBuilder::new(small, large, on.clone(), JoinType::Inner)
                .with_partition_mode(PartitionMode::Partitioned)
                .with_projection(Some(vec![1]))
                .build()
                .unwrap(),
        );
        assert!(matches!(
            inner.output_partitioning(),
            Partitioning::Custom(_)
        ));
        let outer = HashJoinExecBuilder::new(inner, probe, on, JoinType::Inner)
            .with_partition_mode(PartitionMode::Partitioned)
            .build()
            .unwrap();
        let join = DynamicJoinSelectionExec::from_hash_join(&outer, 2).unwrap();
        for (stage, reason) in [
            (true, "policy: measure build before deciding broadcast"),
            (
                false,
                "policy: unmeasured join output requires repartitioning",
            ),
        ] {
            let options = config
                .clone()
                .set_bool("ballista.optimizer.stage_build_side", stage);
            let diagnostics = StorageJoinDiagnostics::default();
            let action = join
                .to_actual_join(options.options(), Some(&diagnostics))
                .unwrap();
            if stage {
                assert!(matches!(action, JoinSelectionAction::StageBuildSide { .. }));
            } else {
                assert!(matches!(action, JoinSelectionAction::Repartition(_)));
            }
            assert!(
                diagnostics.render().contains(reason),
                "{}",
                diagnostics.render()
            );
        }
    }

    #[tokio::test]
    async fn disabled_spj_repartitions_provider_owned_groups() {
        use datafusion::catalog::TableProvider;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::joins::HashJoinExecBuilder;
        let ctx = SessionContext::new_with_config(
            SessionConfig::new_with_ballista()
                .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, true),
        );
        let scan = source(4, Some(32))
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let hash = HashJoinExecBuilder::new(
            scan.clone(),
            scan,
            vec![(
                Arc::new(Column::new("id", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            JoinType::Inner,
        )
        .with_partition_mode(PartitionMode::Partitioned)
        .build()
        .unwrap();
        let join = DynamicJoinSelectionExec::from_hash_join(&hash, 1).unwrap();
        let disabled = SessionConfig::new_with_ballista()
            .with_target_partitions(5)
            .with_ballista_broadcast_join_threshold_bytes(0);
        assert!(matches!(
            join.to_actual_join(disabled.options(), None).unwrap(),
            JoinSelectionAction::Repartition(_)
        ));
    }

    #[tokio::test]
    async fn production_planner_preserves_storage_groups_before_exchanges() {
        let equal = planned(4, 4, false, Some(32)).await;
        assert!(equal.contains("HashJoinExec"), "{equal}");
        assert!(!equal.contains("ExchangeExec"), "{equal}");
        assert!(
            equal.contains("selected: compatible storage groups"),
            "{equal}"
        );
        assert!(equal.contains("effective_groups=4"), "{equal}");
        let sorted = planned(4, 4, true, Some(32)).await;
        assert!(sorted.contains("SortMergeJoinExec"), "{sorted}");
        assert!(!sorted.contains("ExchangeExec"), "{sorted}");
        let unknown_size = planned(4, 4, true, None).await;
        assert!(unknown_size.contains("SortMergeJoinExec"), "{unknown_size}");
        assert!(!unknown_size.contains("ExchangeExec"), "{unknown_size}");
        let fallback = planned(8, 4, false, Some(32)).await;
        assert!(fallback.contains("ExchangeExec"), "{fallback}");
        assert!(
            fallback.contains("fallback: storage layouts differ"),
            "{fallback}"
        );
    }
    #[tokio::test]
    async fn pipelined_explain_does_not_claim_storage_alignment() {
        let config = SessionConfig::new_with_ballista()
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, true)
            .with_ballista_execution_mode(
                ballista_core::config::ExecutionMode::Pipelined,
            );
        let ctx = SessionContext::new_with_config(config);
        ctx.register_table("a", source(4, Some(32))).unwrap();
        let plan = ctx
            .sql("select a.id from a join a b on a.id=b.id")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let explained =
            crate::state::distributed_explain::generate_distributed_explain_plan(
                &"pipelined".into(),
                &ctx,
                Arc::new(plan),
                None,
            )
            .await
            .unwrap();
        assert!(
            explained.contains("fallback: pipelined execution"),
            "{explained}"
        );
        assert!(!explained.contains("MockLayout"), "{explained}");
    }

    #[tokio::test]
    async fn tiny_storage_build_keeps_broadcast_and_probe_buckets() {
        let config = SessionConfig::new_with_ballista()
            .with_target_partitions(16)
            .set_bool(BALLISTA_STORAGE_PARTITION_JOIN, true)
            .with_ballista_broadcast_join_threshold_bytes(1024)
            .set_u64(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                0,
            )
            .set_u64(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                0,
            );
        let ctx = SessionContext::new_with_config(config);
        ctx.register_table("probe", source(8, Some(10_000)))
            .unwrap();
        ctx.register_table("build", source(2, Some(1))).unwrap();
        let logical = ctx
            .sql("select probe.id from probe join build on probe.id=build.id")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let explained =
            AdaptivePlanner::explain(&ctx, &logical, "broadcast_spj".into(), None)
                .await
                .unwrap();
        assert!(explained.contains("mode=CollectLeft"), "{explained}");
        assert!(explained.contains("partitions=8"), "{explained}");
        assert!(!explained.contains("partitioning=Hash"), "{explained}");
        assert!(
            explained.contains("policy: broadcast selected; preserve probe parallelism"),
            "{explained}"
        );
    }
}
