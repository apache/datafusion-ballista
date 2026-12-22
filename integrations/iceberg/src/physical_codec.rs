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

//! Sends Iceberg scans from the scheduler to executors, and restricts each
//! scan to the partitions of the task that runs it.

use std::any::Any;
use std::sync::Arc;

use ballista_core::execution_plans::plan_algebra::{
    PartitionSliceableResolver, slice_by_global_partition,
};
use ballista_core::serde::BallistaPhysicalExtensionCodec;
use datafusion::common::Result;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{
    ComposedPhysicalExtensionCodec, PhysicalExtensionCodec,
};
use iceberg::Runtime;
use iceberg_datafusion::codec::IcebergPhysicalCodec;
use iceberg_datafusion::read::{EagerFileScanTaskProvider, IcebergDataSource};

use crate::IcebergOptions;
use crate::wire::RUNTIME;

/// Composes `codec`, or Ballista's when `None`, with iceberg-datafusion's
/// [`IcebergPhysicalCodec`], configured by `options`, after it. Decoded scans
/// read their files on the runtime that rebuilds tables.
pub(crate) fn physical_codec_after(
    codec: Option<Arc<dyn PhysicalExtensionCodec>>,
    options: &IcebergOptions,
) -> Arc<dyn PhysicalExtensionCodec> {
    let codec =
        codec.unwrap_or_else(|| Arc::new(BallistaPhysicalExtensionCodec::default()));
    let mut iceberg = IcebergPhysicalCodec::new(Runtime::new(&RUNTIME));
    if let Some(file_io_codec) = &options.file_io_codec {
        iceberg = iceberg.with_file_io_codec(Arc::clone(file_io_codec));
    }
    Arc::new(ComposedPhysicalExtensionCodec::new(vec![
        codec,
        Arc::new(iceberg),
    ]))
}

/// Restricts an eagerly planned Iceberg scan to a task's partitions, so a task
/// receives and reads only its own file groups. Without it, the scheduler
/// refuses a scan with more than one partition whenever its stage is split
/// between tasks.
#[derive(Debug)]
pub(crate) struct IcebergPartitionSliceableResolver;

impl IcebergPartitionSliceableResolver {
    /// Asks `resolver`, if any, first, then this resolver.
    pub(crate) fn after(
        resolver: Option<Arc<dyn PartitionSliceableResolver>>,
    ) -> Arc<dyn PartitionSliceableResolver> {
        match resolver {
            Some(first) => Arc::new(ComposedResolver(first)),
            None => Arc::new(Self),
        }
    }
}

impl PartitionSliceableResolver for IcebergPartitionSliceableResolver {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        let source = plan
            .downcast_ref::<DataSourceExec>()?
            .data_source()
            .downcast_ref::<IcebergDataSource>()?;
        let provider = source.file_scan_task_provider() as &dyn Any;
        let eager = provider.downcast_ref::<EagerFileScanTaskProvider>()?;
        Some(restrict_eager_scan(source, eager, partitions))
    }
}

/// `source` reading only the file groups of `partitions`, in that order.
/// `partitions` isn't empty, which `EagerFileScanTaskProvider` would refuse:
/// Ballista 56's scheduler turns a leaf a task runs none of into an empty one
/// without asking a resolver (`restrict` in `ballista-scheduler`'s
/// `state/task_builder.rs`).
fn restrict_eager_scan(
    source: &IcebergDataSource,
    eager: &EagerFileScanTaskProvider,
    partitions: &[usize],
) -> Result<Arc<dyn ExecutionPlan>> {
    let groups = slice_by_global_partition(
        eager.groups(),
        partitions,
        "IcebergDataSource",
        "file groups",
    )?;
    let provider = EagerFileScanTaskProvider::try_new(groups)?;
    let source = source.with_file_scan_task_provider(Arc::new(provider))?;
    Ok(DataSourceExec::from_data_source(source))
}

/// Another resolver, then [`IcebergPartitionSliceableResolver`].
#[derive(Debug)]
struct ComposedResolver(Arc<dyn PartitionSliceableResolver>);

impl PartitionSliceableResolver for ComposedResolver {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        self.0
            .restrict_to_partitions(plan, children.clone(), partitions)
            .or_else(|| {
                IcebergPartitionSliceableResolver
                    .restrict_to_partitions(plan, children, partitions)
            })
    }
}
