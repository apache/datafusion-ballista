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

//! Apache Iceberg support for Ballista.
//!
//! This crate is experimental. Its behavior and API may change.
//!
//! Ballista sends plans between nodes as bytes. The logical codec sends each
//! Iceberg table from the client to the scheduler as one version of the table,
//! which the scheduler can rebuild without a catalog. A catalog-backed table is
//! sent as the version its catalog served when the query was planned, a static
//! one as the version it holds. The scheduler lists each scan's files when it
//! plans the scan, splitting them into groups, one per partition, and
//! iceberg-datafusion's physical codec sends each task only its own groups.
//! Only the node that plans a query talks to a catalog: the client, or, for
//! Flight SQL clients, a scheduler readied with `SchedulerConfigExt` (the
//! `scheduler` feature). Executors are readied with `ExecutorProcessConfigExt`
//! (the `executor` feature).
//!
//! Storage comes from [`iceberg_storage_opendal`]: S3 and local files by
//! default, other stores with its `opendal-*` features.
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use ballista::prelude::{SessionConfigExt, SessionContextExt};
//! # use datafusion::execution::SessionStateBuilder;
//! # use datafusion::prelude::{SessionConfig, SessionContext};
//! # use ballista_iceberg::register_iceberg;
//! # use iceberg_datafusion::IcebergCatalogProvider;
//! # async fn example(catalog: Arc<dyn iceberg::Catalog>) -> datafusion::error::Result<()> {
//! let state = SessionStateBuilder::new()
//!     .with_config(SessionConfig::new_with_ballista())
//!     .with_default_features()
//!     .build();
//! let ctx = SessionContext::standalone_with_state(register_iceberg(state)).await?;
//!
//! let rest = IcebergCatalogProvider::catalog_builder(catalog).build().await?;
//! ctx.register_catalog("rest", Arc::new(rest));
//! ctx.sql("SELECT * FROM rest.ns.t").await?.show().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Limitations
//!
//! - Reads only.
//! - No metadata tables such as `t$snapshots`.
//! - A view, or a `DataFrame` or prepared statement reused across runs, reads
//!   the version from when it was planned.
//! - No encrypted tables.
//! - Storage credentials travel in plain text, unless a [`FileIOCodec`] is set
//!   with [`IcebergOptions`].

mod catalog;
#[cfg(feature = "executor")]
mod executor;
mod logical_codec;
mod options;
mod physical_codec;
#[cfg(feature = "scheduler")]
mod scheduler;
mod wire;

use std::sync::Arc;

use ballista_core::extension::SessionConfigExt;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::SessionConfig;
use iceberg_datafusion::IcebergDataFusionConfig;
// Linked for the storage it registers; nothing here calls it.
use iceberg_storage_opendal as _;

use crate::catalog::PinningCatalogList;
use crate::logical_codec::IcebergLogicalCodec;
use crate::physical_codec::{IcebergPartitionSliceableResolver, physical_codec_after};

#[cfg(feature = "executor")]
pub use crate::executor::ExecutorProcessConfigExt;
pub use crate::options::IcebergOptions;
#[cfg(feature = "scheduler")]
pub use crate::scheduler::SchedulerConfigExt;
/// How [`IcebergOptions::with_file_io_codec`] sends storage access.
pub use iceberg_datafusion::codec::FileIOCodec;

/// Readies a client's session for Iceberg: adds the Iceberg codecs after the
/// session's codecs and Iceberg's partition-sliceable resolver after its
/// resolver, for a standalone scheduler, turns on
/// `iceberg.execution.eager_file_planning`, so the scheduler lists each scan's
/// files and sends each task its own, and pins each catalog-backed table a
/// query names to the version its catalog serves when the query is planned. A
/// session that is already ready is returned unchanged.
pub fn register_iceberg(state: SessionState) -> SessionState {
    register_iceberg_with(state, &IcebergOptions::default())
}

/// [`register_iceberg`] with `options`, which the scheduler and executors must
/// share.
pub fn register_iceberg_with(
    mut state: SessionState,
    options: &IcebergOptions,
) -> SessionState {
    if state.catalog_list().is::<PinningCatalogList>() {
        return state;
    }
    let config = state.config_mut();
    let logical = IcebergLogicalCodec::after(
        Some(config.ballista_logical_extension_codec()),
        options,
    );
    let physical =
        physical_codec_after(Some(config.ballista_physical_extension_codec()), options);
    let resolver = IcebergPartitionSliceableResolver::after(
        config.ballista_partition_sliceable_resolver(),
    );
    *config = config
        .clone()
        .with_ballista_logical_extension_codec(logical)
        .with_ballista_physical_extension_codec(physical)
        .with_ballista_partition_sliceable_resolver(resolver);
    register_iceberg_session_options(config);
    let catalogs = PinningCatalogList(state.catalog_list().clone());
    // `new_from_existing` would otherwise give the session a new ID.
    let session_id = state.session_id().to_string();
    SessionStateBuilder::new_from_existing(state)
        .with_session_id(session_id)
        .with_catalog_list(Arc::new(catalogs))
        .build()
}

/// Registers iceberg-datafusion's `iceberg.*` session options in `config`,
/// keeping any already set, and turns on eager file planning: executors can
/// only read a scan whose files the scheduler listed.
fn register_iceberg_session_options(config: &mut SessionConfig) {
    let extensions = &mut config.options_mut().extensions;
    let mut iceberg = extensions
        .get::<IcebergDataFusionConfig>()
        .cloned()
        .unwrap_or_default();
    iceberg.execution.eager_file_planning = true;
    extensions.insert(iceberg);
}
