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

//! What the logical codec sends in place of a live [`Table`], and how it
//! encodes it.

use std::fmt;
use std::sync::LazyLock;

use datafusion::common::{DataFusionError, exec_datafusion_err, exec_err};
use datafusion::execution::TaskContext;
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{Runtime, TableIdent};
use iceberg_datafusion::codec::FileIOCodec;
use iceberg_datafusion::to_datafusion_error;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::runtime::{Handle, RuntimeFlavor};

/// Runs the codecs' I/O and owns the tables they rebuild: Iceberg plans scans on
/// a table's runtime, which must outlive the table, and a codec's caller may not.
/// Decoded scans read their files on it too.
pub(crate) static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("ballista-iceberg")
        .enable_all()
        .build()
        .expect("failed to build the ballista-iceberg runtime")
});

/// Runs `fut` on [`RUNTIME`] and waits for it, from the synchronous codec API.
pub(crate) fn block_on<T: Send + 'static>(
    fut: impl Future<Output = T> + Send + 'static,
) -> Result<T, DataFusionError> {
    let wait = || futures::executor::block_on(RUNTIME.spawn(fut));
    let joined = match Handle::try_current().map(|handle| handle.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(wait),
        _ => wait(),
    };
    joined.map_err(|e| DataFusionError::External(Box::new(e)))
}

/// A [`Table`] as its metadata file and `FileIO`, from which the scheduler can
/// rebuild exactly that version without a catalog.
#[derive(Serialize, Deserialize)]
pub(crate) struct TableWire {
    identifier: TableIdent,
    metadata_location: String,
    file_io: FileIoWire,
    readonly: bool,
}

/// A table's storage access, as iceberg-datafusion's physical codec sends a
/// scan's.
#[derive(Serialize, Deserialize)]
enum FileIoWire {
    /// [`FileIO::serialize_all`]: every property, storage credentials included.
    Serialized(serde_json::Value),
    /// What a [`FileIOCodec`] wrote.
    Custom(Vec<u8>),
}

impl fmt::Debug for TableWire {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableWire")
            .field("identifier", &self.identifier)
            .field("metadata_location", &self.metadata_location)
            .field("file_io", &"<redacted>")
            .field("readonly", &self.readonly)
            .finish_non_exhaustive()
    }
}

impl TableWire {
    /// Sends `table`'s storage access as `codec` encodes it, or serialized in
    /// full without one.
    pub(crate) fn new(
        table: &Table,
        codec: Option<&dyn FileIOCodec>,
    ) -> Result<Self, DataFusionError> {
        let file_io = match codec {
            Some(codec) => {
                let mut buf = Vec::new();
                codec.try_encode(table.file_io(), &mut buf)?;
                FileIoWire::Custom(buf)
            }
            None => {
                let file_io = table
                    .file_io()
                    .serialize_all()
                    .map_err(to_datafusion_error)?;
                FileIoWire::Serialized(
                    serde_json::from_slice(&file_io).map_err(json_err)?,
                )
            }
        };
        Ok(Self {
            identifier: table.identifier().clone(),
            metadata_location: table
                .metadata_location_result()
                .map_err(to_datafusion_error)?
                .to_string(),
            file_io,
            readonly: table.readonly(),
        })
    }

    /// Rebuilds the table, reading its metadata file. Storage access is
    /// rebuilt with `codec`, which must be the one that encoded it.
    pub(crate) fn load(
        self,
        codec: Option<&dyn FileIOCodec>,
        ctx: &TaskContext,
    ) -> Result<Table, DataFusionError> {
        let file_io = match (&self.file_io, codec) {
            (FileIoWire::Serialized(file_io), _) => {
                let bytes = serde_json::to_vec(file_io).map_err(json_err)?;
                FileIO::deserialize_all(&bytes).map_err(to_datafusion_error)?
            }
            (FileIoWire::Custom(buf), Some(codec)) => codec.try_decode(buf, ctx)?,
            (FileIoWire::Custom(_), None) => {
                return exec_err!(
                    "The encoded Iceberg table needs a FileIOCodec to decode its storage \
                     access: set the same IcebergOptions on the client and the scheduler"
                );
            }
        };
        block_on(self.read(file_io))?.map_err(to_datafusion_error)
    }

    async fn read(self, file_io: FileIO) -> iceberg::Result<Table> {
        let metadata =
            TableMetadata::read_from(&file_io, &self.metadata_location).await?;
        Table::builder()
            .metadata(metadata)
            .metadata_location(self.metadata_location)
            .identifier(self.identifier)
            .file_io(file_io)
            .readonly(self.readonly)
            .runtime(Runtime::new(&RUNTIME))
            .build()
    }
}

/// Writes `payload` to `buf` as JSON.
pub(crate) fn encode<T: Serialize>(
    buf: &mut Vec<u8>,
    payload: &T,
) -> Result<(), DataFusionError> {
    serde_json::to_writer(buf, payload).map_err(json_err)
}

/// Reads a payload written by [`encode`].
pub(crate) fn decode<T: DeserializeOwned>(buf: &[u8]) -> Result<T, DataFusionError> {
    serde_json::from_slice(buf)
        .map_err(|e| exec_datafusion_err!("invalid ballista-iceberg payload: {e}"))
}

fn json_err(e: serde_json::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}
