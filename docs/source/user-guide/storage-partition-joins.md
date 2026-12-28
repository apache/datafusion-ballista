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

# Storage partition joins

Ballista can skip the input exchanges of a partitioned inner equi-join if
the storage providers prove that matching keys reach the same partition.
Both hash and sort-merge joins use the existing AQE join selection and
broadcast policy.

## Enable storage partition joins

```rust
let config = SessionConfig::new_with_ballista()
    .set_bool("ballista.optimizer.storage_partition_join", true);
```

The optimization defaults to off. It requires staged execution, adaptive
planning, and adaptive join selection. `EXPLAIN` reports the initial decision.
A small build can still be broadcast. When the per-partition hash build budget
is enabled, large or unknown groups use a sort-merge join.

When all partitions of a storage join stage fit in the available vcores,
the built-in scheduler spreads the work across executors before filling
each one. For example, with two executors, two buckets and a trailing empty
NULL group, each executor gets one bucket.

## How providers participate

The scan advertises `Partitioning::Custom` with a `PhysicalPartitioning`
implementation. After checking join keys, Ballista uses the provider's
`PartitioningRelationship` to decide whether to reuse the layout.

- `Equal` permits the join to consume corresponding partitions directly.
- All other relationships keep ordinary shuffle planning.

File-backed scans can use DataFusion file groups. For other scans, register
a `PartitionSliceableResolver` on the session and scheduler. Its
`restrict_to_partitions` method selects the task's inputs in local order.

Codecs must preserve the selected inputs and layout across task transport.
Use DataFusion's decoder registry for custom partitioning on built-in
file scans, or provide a physical extension codec for a custom scan.
Do not advertise a custom distribution as native hash partitioning.

## Testing with DataFusion 56

DataFusion 56.0.0 lacks the [custom partitioning API](https://github.com/apache/datafusion/pull/28548).
For local testing, build all components with the same backport using the
`spj-datafusion-56.0.0` tag.

```bash
git clone --depth 1 --branch spj-datafusion-56.0.0 https://github.com/wirybeaver/datafusion.git ../datafusion-d100
uv run dev/configure_storage_partition_join.py ../datafusion-d100
cargo test --config .local/spj-cargo.toml --profile ci -p ballista-scheduler --lib -- storage_
```

The override lives in `.local`. Keep the lockfile changes made by the path
override local.
