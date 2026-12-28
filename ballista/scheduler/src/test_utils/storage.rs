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

//! A test-only modulo layout over Parquet groups.

use async_trait::async_trait;
use ballista_core::config::BallistaConfig;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, Statistics, stats::Precision};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::{
    PartitionMapping, PartitioningRelationship, PhysicalExprRef, PhysicalPartitioning,
    expressions::Column,
};
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use prost::Message;
use std::sync::Arc;

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Slots {
    #[prost(uint32, tag = "1")]
    count: u32,
    #[prost(uint32, repeated, tag = "2")]
    pub ids: Vec<u32>,
}

#[derive(Debug, Clone)]
pub(crate) struct MockLayout {
    keys: Vec<PhysicalExprRef>,
    pub slots: Slots,
}

impl MockLayout {
    pub fn new(key: PhysicalExprRef, count: u32) -> Self {
        Self {
            keys: vec![key],
            slots: Slots {
                count,
                ids: (0..count).collect(),
            },
        }
    }

    pub fn register(
        registry: &mut datafusion::physical_expr::proto::ProtoDecoderRegistry,
    ) -> Result<()> {
        <dyn PhysicalPartitioning>::register_decoder::<Self>(
            registry,
            "test.modulo",
            |keys, bytes| {
                let slots = Slots::decode(bytes).unwrap();
                Ok(Arc::new(Self { keys, slots }))
            },
        )
    }
}

impl std::fmt::Display for MockLayout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MockLayout(partitions={})", self.partition_count())
    }
}

impl PhysicalPartitioning for MockLayout {
    fn keys(&self) -> &[PhysicalExprRef] {
        &self.keys
    }
    fn partition_count(&self) -> usize {
        self.slots.ids.len()
    }
    fn with_keys(&self, keys: Vec<PhysicalExprRef>) -> Arc<dyn PhysicalPartitioning> {
        Arc::new(Self {
            keys,
            slots: self.slots.clone(),
        })
    }
    fn relationship(
        &self,
        target: &dyn PhysicalPartitioning,
    ) -> PartitioningRelationship {
        use PartitioningRelationship::*;
        let Some(other) = target.downcast_ref::<Self>() else {
            return Unproven;
        };
        if self.slots == other.slots {
            return Equal;
        }
        let (n, m) = (self.slots.count, other.slots.count);
        if n < m {
            return other.relationship(self).reverse();
        }
        if n == m || !n.is_multiple_of(m) {
            return Unproven;
        }
        let Some(fine_to_coarse) = self
            .slots
            .ids
            .iter()
            .map(|id| other.slots.ids.iter().position(|&t| t == id % m))
            .collect::<Option<Vec<_>>>()
        else {
            return Unproven;
        };
        SourceFiner(PartitionMapping { fine_to_coarse })
    }
    fn select_partitions(&self, indices: &[usize]) -> Result<Partitioning> {
        let mut sliced = self.clone();
        sliced.slots.ids = indices.iter().map(|&i| self.slots.ids[i]).collect();
        Ok(Partitioning::Custom(Arc::new(sliced)))
    }
    fn encode_layout(&self) -> Result<(&'static str, Vec<u8>)> {
        Ok(("test.modulo", self.slots.encode_to_vec()))
    }
}

#[derive(Debug)]
pub(crate) struct BucketFile {
    pub path: String,
    pub size: u64,
    pub bucket: Option<u32>,
    pub num_rows: Option<usize>,
}

#[derive(Debug)]
pub(crate) struct BucketedParquetManifest {
    pub object_store_url: String,
    pub key: String,
    pub buckets: u32,
    pub files: Vec<BucketFile>,
}

#[derive(Debug)]
pub(crate) struct BucketedParquetTable {
    schema: SchemaRef,
    manifest: BucketedParquetManifest,
}

impl BucketedParquetTable {
    pub fn try_new(schema: SchemaRef, manifest: BucketedParquetManifest) -> Result<Self> {
        Ok(Self { schema, manifest })
    }
}

#[async_trait]
impl TableProvider for BucketedParquetTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut groups: Vec<FileGroup> = (0..self.manifest.buckets)
            .map(|_| FileGroup::default())
            .collect();
        for file in &self.manifest.files {
            let index = file.bucket.unwrap_or(self.manifest.buckets - 1) as usize;
            let mut file_stats = Statistics::new_unknown(&self.schema);
            file_stats.num_rows = file
                .num_rows
                .map(Precision::Exact)
                .unwrap_or(Precision::Absent);
            file_stats.calculate_total_byte_size(&self.schema);
            groups[index].push(
                PartitionedFile::new(file.path.clone(), file.size)
                    .with_statistics(Arc::new(file_stats)),
            );
        }
        let statistics =
            statistics_for_files(groups.iter().flat_map(FileGroup::iter), &self.schema);
        let groups = with_group_statistics(groups, &self.schema);
        let config = state.config_options().extensions.get::<BallistaConfig>();
        let enabled = if let Some(config) = config {
            config.storage_partition_join_enabled()
                && config.storage_join_fallback()?.is_none()
        } else {
            false
        };
        let partitioning = if enabled {
            let key = Column::new_with_schema(&self.manifest.key, &self.schema)?;
            Some(Partitioning::Custom(Arc::new(MockLayout::new(
                Arc::new(key),
                self.manifest.buckets,
            ))))
        } else {
            None
        };
        let source = Arc::new(ParquetSource::new(Arc::clone(&self.schema)));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse(&self.manifest.object_store_url)?,
            source,
        )
        .with_file_groups(groups)
        .with_statistics(statistics)
        .with_projection_indices(projection.map(<[usize]>::to_vec))?
        .with_limit(limit)
        .with_output_partitioning(partitioning)
        .build();
        Ok(DataSourceExec::from_data_source(config))
    }
}

/// Attach row and byte estimates, sharing the zero-row statistics across empty buckets.
fn with_group_statistics(groups: Vec<FileGroup>, schema: &SchemaRef) -> Vec<FileGroup> {
    let empty = Arc::new(statistics_for_files(std::iter::empty(), schema));
    groups
        .into_iter()
        .map(|group| {
            let stats = if group.is_empty() {
                Arc::clone(&empty)
            } else {
                Arc::new(statistics_for_files(group.iter(), schema))
            };
            group.with_statistics(stats)
        })
        .collect()
}

fn statistics_for_files<'a>(
    files: impl Iterator<Item = &'a PartitionedFile>,
    schema: &SchemaRef,
) -> Statistics {
    let rows = files.fold(Precision::Exact(0), |sum, file| {
        let rows = file
            .statistics
            .as_ref()
            .map(|s| s.num_rows)
            .unwrap_or(Precision::Absent);
        sum.add(&rows)
    });
    let mut statistics = Statistics::new_unknown(schema);
    statistics.num_rows = rows;
    statistics.calculate_total_byte_size(schema);
    statistics
}
