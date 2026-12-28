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

//! Options for how ballista-iceberg sends tables and scans between processes.

use std::fmt;
use std::sync::Arc;

use iceberg_datafusion::codec::FileIOCodec;

/// How ballista-iceberg sends Iceberg tables and scans between processes. The
/// client, the scheduler and the executors must all use the same options.
#[derive(Clone, Default)]
pub struct IcebergOptions {
    pub(crate) file_io_codec: Option<Arc<dyn FileIOCodec>>,
}

impl IcebergOptions {
    /// Sends each table's and scan's storage access as `codec` encodes it,
    /// instead of the `FileIO`'s properties, storage credentials included.
    /// Each process rebuilds the `FileIO` with `codec`, so it can supply its own
    /// credentials, such as an instance role.
    pub fn with_file_io_codec(mut self, codec: Arc<dyn FileIOCodec>) -> Self {
        self.file_io_codec = Some(codec);
        self
    }
}

impl fmt::Debug for IcebergOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergOptions")
            .field("file_io_codec", &self.file_io_codec)
            .finish()
    }
}
