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

//! Helpers shared by the integration tests.

// Each test file compiles this module separately and uses only some of it.
#![allow(dead_code)]

#[cfg(feature = "testcontainers")]
pub mod rustfs;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use ballista::prelude::{SessionConfigExt, SessionContextExt};
use ballista_iceberg::FileIOCodec;
use ballista_iceberg::{IcebergOptions, register_iceberg_with};
use datafusion::assert_batches_eq;
use datafusion::error::Result;
use datafusion::execution::{SessionState, SessionStateBuilder, TaskContext};
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::Runtime;
use iceberg::io::{FileIO, FileIOBuilder, LocalFsStorageFactory};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::{IcebergCatalogProvider, IcebergTableProvider};

/// A session state with DataFusion's default features and `config`, readied
/// for Iceberg with `register_iceberg`.
pub fn iceberg_state(config: SessionConfig) -> SessionState {
    iceberg_state_with(config, &IcebergOptions::default())
}

/// [`iceberg_state`], readied with `options`.
pub fn iceberg_state_with(
    config: SessionConfig,
    options: &IcebergOptions,
) -> SessionState {
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();
    register_iceberg_with(state, options)
}

/// A memory catalog with its warehouse in `dir`, holding an empty [`create_table`].
pub async fn memory_catalog(dir: &Path) -> Arc<dyn Catalog> {
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                dir.display().to_string(),
            )]),
        )
        .await
        .unwrap();
    create_table(&catalog).await;
    Arc::new(catalog)
}

/// Creates the empty table `ns.t (id bigint, name string)`.
pub async fn create_table(catalog: &dyn Catalog) {
    let namespace = NamespaceIdent::new("ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .unwrap();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String))
                .into(),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("t".to_string())
        .schema(schema)
        .build();
    catalog.create_table(&namespace, creation).await.unwrap();
}

/// `ns.t`, read through `catalog` on every query.
pub async fn catalog_table(catalog: &Arc<dyn Catalog>) -> IcebergTableProvider {
    let ident = TableIdent::from_strs(["ns", "t"]).unwrap();
    IcebergTableProvider::from_catalog(catalog.clone(), ident)
        .await
        .unwrap()
}

/// Commits `values` to `ns.t` with plain DataFusion, and returns the table as
/// of that commit.
pub async fn insert(catalog: &Arc<dyn Catalog>, values: &str) -> Table {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(catalog_table(catalog).await))
        .unwrap();
    ctx.sql(&format!("INSERT INTO t VALUES {values}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    load(catalog).await
}

/// `ns.t` as of its latest commit.
pub async fn load(catalog: &Arc<dyn Catalog>) -> Table {
    catalog
        .load_table(&TableIdent::from_strs(["ns", "t"]).unwrap())
        .await
        .unwrap()
}

/// Commits to an empty `ns.t` twice, and checks that standalone Ballista reads
/// `catalog` mounted at the latest commit and a static table at the first.
pub async fn assert_standalone_scans(catalog: Arc<dyn Catalog>) -> Result<()> {
    let first = insert(&catalog, "(1, 'a'), (2, NULL)").await;

    let state = iceberg_state(SessionConfig::new_with_ballista());
    let ctx = SessionContext::standalone_with_state(state).await?;
    let mount = IcebergCatalogProvider::catalog_builder(catalog.clone())
        .build()
        .await?;
    ctx.register_catalog("iceberg", Arc::new(mount));
    let v1 = IcebergTableProvider::from_table(first, None)?;
    ctx.register_table("t_v1", Arc::new(v1))?;

    insert(&catalog, "(3, 'c')").await;

    let result = ctx
        .sql("SELECT * FROM iceberg.ns.t ORDER BY id")
        .await?
        .collect()
        .await?;
    let expected = [
        "+----+------+",
        "| id | name |",
        "+----+------+",
        "| 1  | a    |",
        "| 2  |      |",
        "| 3  | c    |",
        "+----+------+",
    ];
    assert_batches_eq!(expected, &result);

    let result = ctx
        .sql("SELECT * FROM t_v1 ORDER BY id")
        .await?
        .collect()
        .await?;
    let expected = [
        "+----+------+",
        "| id | name |",
        "+----+------+",
        "| 1  | a    |",
        "| 2  |      |",
        "+----+------+",
    ];
    assert_batches_eq!(expected, &result);

    Ok(())
}

/// A storage credential [`with_secret`] adds, which must never be sent.
pub const SECRET: &str = "SECRET";

/// `table` with a `FileIO` holding a storage credential, [`SECRET`]. Local
/// files don't need it, so the table reads the same.
pub fn with_secret(table: Table) -> Table {
    let file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
        .with_prop("s3.secret-access-key", SECRET)
        .build();
    Table::builder()
        .metadata(table.metadata_ref())
        .metadata_location(table.metadata_location().unwrap())
        .identifier(table.identifier().clone())
        .file_io(file_io)
        .runtime(Runtime::current())
        .build()
        .unwrap()
}

/// Whether `bytes` hold [`SECRET`].
pub fn holds_secret(bytes: &[u8]) -> bool {
    bytes
        .windows(SECRET.len())
        .any(|window| window == SECRET.as_bytes())
}

/// A [`FileIOCodec`] that sends nothing of a `FileIO`, and rebuilds local
/// storage access holding only [`decoded_file_io_props`], as a process with
/// its own credentials would.
#[derive(Debug)]
pub struct LocalStorageCodec;

impl FileIOCodec for LocalStorageCodec {
    fn try_encode(&self, _file_io: &FileIO, buf: &mut Vec<u8>) -> Result<()> {
        buf.extend_from_slice(b"local");
        Ok(())
    }

    fn try_decode(&self, buf: &[u8], _ctx: &TaskContext) -> Result<FileIO> {
        assert_eq!(buf, b"local");
        Ok(FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
            .with_props(decoded_file_io_props())
            .build())
    }
}

/// The properties of the storage access [`LocalStorageCodec`] rebuilds.
pub fn decoded_file_io_props() -> HashMap<String, String> {
    HashMap::from([("decoded-by".to_string(), "LocalStorageCodec".to_string())])
}
