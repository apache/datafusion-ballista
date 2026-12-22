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

//! Readies a separately deployed scheduler for Iceberg.

use std::sync::Arc;

use ballista_core::utils::default_session_builder;
use ballista_scheduler::config::SchedulerConfig;
use datafusion::catalog::CatalogProvider;

use crate::logical_codec::IcebergLogicalCodec;
use crate::physical_codec::{IcebergPartitionSliceableResolver, physical_codec_after};
use crate::{IcebergOptions, register_iceberg_with};

/// Readies a [`SchedulerConfig`] for Iceberg.
pub trait SchedulerConfigExt {
    /// Adds the Iceberg codecs after any codecs already set, and
    /// Iceberg's partition-sliceable resolver after any resolver already set, so
    /// a scan split between tasks sends each task only its own files. Mounts
    /// `catalogs` in each session, readied with [`register_iceberg`](crate::register_iceberg). The
    /// scheduler plans queries from Flight SQL clients itself, so they can
    /// then query those catalogs.
    ///
    /// Call it once, with every catalog: a second call adds the codecs again,
    /// and the scheduler's codecs no longer match the executors'.
    fn with_iceberg<N: Into<String>>(
        self,
        catalogs: impl IntoIterator<Item = (N, Arc<dyn CatalogProvider>)>,
    ) -> Self;

    /// [`Self::with_iceberg`] with `options`, which clients and executors must
    /// share.
    fn with_iceberg_options<N: Into<String>>(
        self,
        catalogs: impl IntoIterator<Item = (N, Arc<dyn CatalogProvider>)>,
        options: &IcebergOptions,
    ) -> Self;
}

impl SchedulerConfigExt for SchedulerConfig {
    fn with_iceberg<N: Into<String>>(
        self,
        catalogs: impl IntoIterator<Item = (N, Arc<dyn CatalogProvider>)>,
    ) -> Self {
        self.with_iceberg_options(catalogs, &IcebergOptions::default())
    }

    fn with_iceberg_options<N: Into<String>>(
        mut self,
        catalogs: impl IntoIterator<Item = (N, Arc<dyn CatalogProvider>)>,
        options: &IcebergOptions,
    ) -> Self {
        let logical =
            IcebergLogicalCodec::after(self.override_logical_codec.take(), options);
        let physical = physical_codec_after(self.override_physical_codec.take(), options);
        let resolver = IcebergPartitionSliceableResolver::after(
            self.partition_sliceable_resolver.take(),
        );
        self.override_logical_codec = Some(logical);
        self.override_physical_codec = Some(physical);
        self.partition_sliceable_resolver = Some(resolver);
        let base = self
            .override_session_builder
            .take()
            .unwrap_or_else(|| Arc::new(default_session_builder));
        let catalogs: Vec<(String, _)> = catalogs
            .into_iter()
            .map(|(name, catalog)| (name.into(), catalog))
            .collect();
        let options = options.clone();
        self.with_override_session_builder(Arc::new(move |config| {
            let state = register_iceberg_with(base(config)?, &options);
            for (name, catalog) in &catalogs {
                state
                    .catalog_list()
                    .register_catalog(name.clone(), catalog.clone());
            }
            Ok(state)
        }))
    }
}
