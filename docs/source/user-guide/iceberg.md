<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Iceberg (experimental)

The `ballista-iceberg` crate (`integrations/iceberg`) lets Ballista scan
[Apache Iceberg](https://iceberg.apache.org/) tables. On top of
[iceberg-datafusion](https://github.com/apache/datafusion-iceberg), it adds the
codecs that send Iceberg tables and scans between the client, the scheduler and
the executors.

The crate is not published yet. It depends on unreleased revisions of
iceberg-datafusion and iceberg-rust, and needs Rust 1.95. It is its own
workspace, with its own `Cargo.lock` and CI, outside Ballista's, and depends
on Ballista's published crates rather than the crates beside it, so a
DataFusion upgrade in Ballista that iceberg-rust doesn't support yet doesn't
block Ballista's build or release. Build and test it from
`integrations/iceberg`.

Iceberg support is experimental. Its behavior and API may change.

## Usage

Ready the session with `register_iceberg`, then mount an Iceberg catalog:

```rust
use std::sync::Arc;

use ballista::prelude::{SessionConfigExt, SessionContextExt};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use ballista_iceberg::register_iceberg;
use iceberg_datafusion::IcebergCatalogProvider;

let state = SessionStateBuilder::new()
    .with_config(SessionConfig::new_with_ballista())
    .with_default_features()
    .build();
let ctx = SessionContext::standalone_with_state(register_iceberg(state)).await?;

let rest = IcebergCatalogProvider::catalog_builder(catalog).build().await?;
ctx.register_catalog("rest", Arc::new(rest));
ctx.sql("SELECT * FROM rest.ns.t").await?.show().await?;
```

A single table registered with `IcebergTableProvider::from_catalog` works the
same way. Either kind reads the table's latest version in each query.

For time travel, register a static table, which keeps one version:
`IcebergTableProvider::from_table(table, Some(snapshot_id))`.

The example registers both on a table in a temporary local warehouse, and shows
a commit reaching the live table but not the static one:

```shell
cd integrations/iceberg
cargo run --example standalone-iceberg-scan
```

## SQL clients

Flight SQL clients (JDBC, ADBC, BI tools) send SQL to the scheduler, which plans
it, so they hold no catalog. To let them query Iceberg tables, mount catalogs
on the scheduler with `SchedulerConfigExt::with_iceberg` (the `scheduler`
feature), which also adds the Iceberg codecs:

```rust
use ballista_iceberg::SchedulerConfigExt;

let rest = IcebergCatalogProvider::catalog_builder(catalog).build().await?;
let config = SchedulerConfig::default()
    .with_flight_sql(true)
    .with_iceberg([("rest", Arc::new(rest) as _)]);
```

Executors add the codecs with `ExecutorProcessConfigExt::with_iceberg` (the
`executor` feature):

```rust
use ballista_iceberg::ExecutorProcessConfigExt;

let config = ExecutorProcessConfig::default().with_iceberg();
```

Both keep any codecs the config already has. The scheduler also keeps its
session builder, mounting the catalogs on each session it builds, and its
partition-sliceable resolver, asking it before Iceberg's (see
[How it works](#how-it-works)). Call each
once, passing the scheduler every catalog: a second call adds the codecs
again, so the scheduler's would no longer match the executors'. A client can
then run `SELECT * FROM rest.ns.t`. Tables are pinned the same way as on the
client, while the scheduler plans the query.

## How it works

Ballista sends the client's plan to the scheduler, and each stage's plan to
the executors, as bytes.

The client's plan carries each Iceberg table as one version of it: the
location of its metadata file and its serialized `FileIO`. Metadata files never
change, so the scheduler rebuilds exactly that version. Only the location is
sent, not the metadata, so the plan's size doesn't grow with the table's
history. The scheduler reads each table's metadata file when it receives the
plan.

- **A catalog-backed table** is pinned to the version its catalog serves when
  the client plans the query. DataFusion looks up each table a query names
  once, so every scan of it, such as each side of a self-join, reads that
  version, and each new query reads the latest one.
- **A static table** is sent as the version it holds.

`register_iceberg` turns on `iceberg.execution.eager_file_planning`, so the
scheduler lists each scan's data files when it plans the scan, and deals them
into groups, one for each of the session's `target_partitions`: a scan has up
to that many partitions. Each task's plan, sent with iceberg-datafusion's
physical codec, carries only the file groups of the partitions that task runs,
so executors never read the table's metadata or manifests. The scheduler packs
a stage's partitions into tasks, each up to an executor's free task slots, so
a scan's partitions can run as fewer tasks than partitions;
`ballista.scheduler.max_partitions_per_task` caps how many a task takes.

`target_partitions` is 16 by default in a Ballista session. Nothing derives it
from the cluster's size or the table's, so to spread a scan over more task
slots than that, raise it with `SessionConfig::with_target_partitions` or
`SET datafusion.execution.target_partitions = 64`.

Only the node that plans a query talks to a catalog: the client, or the
scheduler for SQL clients. Executors never need catalog configuration.

## Keeping storage credentials out of plans

By default, each table and scan is sent with its serialized `FileIO`, whose
properties include its storage credentials, as Iceberg Java does with Spark.
Catalog-vended credentials then reach executors that have none of their own.

Where executors have their own credentials, such as an instance role, or policy
forbids credentials in plans, implement `FileIOCodec` and set it with
`IcebergOptions`. Each table and scan is then sent as the codec encodes its
`FileIO`, and each process rebuilds the `FileIO` with the codec, supplying its
own credentials. The client, the scheduler and the executors must set the same
options:

```rust
use ballista_iceberg::{IcebergOptions, register_iceberg_with};

let options = IcebergOptions::default().with_file_io_codec(Arc::new(MyCodec));

// The client:
let state = register_iceberg_with(state, &options);
// The scheduler:
let config = SchedulerConfig::default().with_iceberg_options(catalogs, &options);
// The executors:
let config = ExecutorProcessConfig::default().with_iceberg_options(&options);
```

A plan encoded with a codec fails to decode where none is set.

## Combining with other table formats

`register_iceberg` and `with_iceberg` add the Iceberg codecs after the codecs
already set, with `ComposedLogicalExtensionCodec` and DataFusion's
`ComposedPhysicalExtensionCodec`, and Iceberg's partition-sliceable resolver
after any resolver already set (see
[Combining Codecs](extending-components.md#combining-codecs)). To read tables
of another format too, such as Delta, set its codecs first: on the session's
`SessionConfig` before calling `register_iceberg`, and on `SchedulerConfig` and
`ExecutorProcessConfig` before calling `with_iceberg`. Clients, the scheduler
and executors must all set the same codecs in the same order.

## Limitations

- **Reads only.** `INSERT INTO` an Iceberg table fails with "Write operations
  are not supported on a detached Iceberg table".
- **No metadata tables.** Tables such as `t$snapshots` can't be sent to the
  scheduler yet.
- **Files are dealt to partitions by count, not size.** Each partition gets
  every `target_partitions`-th file, so a table with a few large files and many
  small ones can leave one task with most of the bytes. Large files aren't
  split.
- **A scan has at most `target_partitions` partitions.** That's 16 by default,
  however many executors and task slots there are; see
  [How it works](#how-it-works).
- **Planning grows with the files a scan reads.** The scheduler lists every
  file of every scan before any task starts, in one process, so planning time
  and memory grow with the number of files. A `LIMIT` doesn't shorten the
  listing: only filters that rule out files do. Each task's plan also lists its
  files, and each file's entry repeats the table's schema, the scan's filter
  and the file's delete files: about 400 bytes for a two-column table, more for
  wider tables and for files with deletes.
- **Iceberg reader options don't reach a separate scheduler and executors.**
  Ballista sends a session's settings as key-value pairs, and DataFusion lists
  options such as `iceberg.execution.data_file_concurrency_limit` without their
  `iceberg.` prefix
  ([apache/datafusion#28300](https://github.com/apache/datafusion/issues/28300)),
  so the other side can't set them and executors read with Iceberg's defaults.
  In standalone mode, the scheduler and executor start from a copy of the
  client's config, so options set before the session starts apply, but later
  `SET`s don't.
- **No encrypted tables.** A table with `encryption.key-id` set fails to load
  on the scheduler and executors, which have no key management client.
- **Storage credentials travel in plain text by default.** Each table's and
  scan's serialized `FileIO` includes them, so the links between client,
  scheduler and executors must be trusted, unless a `FileIOCodec` keeps them out
  (see
  [Keeping storage credentials out of plans](#keeping-storage-credentials-out-of-plans)).
- **A view keeps the version from when it was created.** DataFusion stores a
  view as a planned query, and tables are pinned when a query is planned. The
  same goes for a `DataFrame` or a Flight SQL prepared statement run more than
  once: each run reads the version from when it was planned. To read newer
  commits, recreate the view or plan the query again.
- **A separately deployed scheduler and executors** must link
  `ballista-iceberg` and be readied with `with_iceberg` (see
  [SQL clients](#sql-clients)). The tests cover standalone mode, a remote
  client with a scheduler and two executors, and a scheduler serving Flight
  SQL, each in one OS process: no test runs executors on separate machines.
- **`ctx.catalog(name)` returns a wrapper.** `register_iceberg` wraps each
  catalog to pin its tables, so the result doesn't downcast to the type you
  registered. Keep the `Arc` you registered to reach it.
- **A mounted catalog lists its namespaces once.** `IcebergCatalogProvider`
  reads the namespaces when it is built, so a namespace created afterwards isn't
  visible until the catalog is mounted again. Tables created afterwards are.
