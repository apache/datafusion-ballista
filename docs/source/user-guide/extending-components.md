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

# Extending Ballista Scheduler And Executors

Ballista scheduler and executor provide a set of configuration options
which can be used to extend their basic functionality. They allow registering
new configuration extensions, object stores, logical and physical codecs ...

- `function registry` - provides possibility to override set of build in functions.
- `config producer` - function which creates new `SessionConfig`, which can hold extended configuration options
- `runtime producer` - function which creates new `RuntimeEnv` based on provided `SessionConfig`.
- `session builder` - function which creates new `SessionState` for each user session
- `logical codec` - overrides `LogicalCodec`
- `physical codec` - overrides `PhysicalCodec`
- `partition sliceable resolver` - lets the scheduler restrict `ExecutionPlan` nodes of your own to the partitions of a task, see [Custom Physical Plan Nodes](#custom-physical-plan-nodes)
- `logical plan hook` - rewrites a query's logical plan each time it's submitted, see [Rewriting the Logical Plan When a Query Runs](#rewriting-the-logical-plan-when-a-query-runs)

Ballista executor can be configured using `ExecutorProcessConfig` which supports overriding `function registry`,`runtime producer`, `config producer`, `logical codec`, `physical codec`.

Ballista scheduler can be tuned using `SchedulerConfig` which supports overriding `config producer`, `session builder`, `logical codec`, `physical codec` and setting a `partition sliceable resolver`.

## Combining Codecs

To use several extension codecs at once, such as one per table format, combine
them with `ComposedLogicalExtensionCodec` from `ballista_core::serde` and
DataFusion's `ComposedPhysicalExtensionCodec`:

```rust
let logical = ComposedLogicalExtensionCodec::new(vec![
    Arc::new(BallistaLogicalExtensionCodec::default()),
    Arc::new(MyTableFormatLogicalCodec::new()),
]);
let physical = ComposedPhysicalExtensionCodec::new(vec![
    Arc::new(BallistaPhysicalExtensionCodec::default()),
    Arc::new(MyTableFormatPhysicalCodec::new()),
]);
```

When encoding, the codecs are tried in order, and the first one that handles a
node is used, so each codec should fail on nodes that aren't its own. Each
payload records that codec's position in the list and is decoded only by the
codec at that position, so clients, the scheduler and executors must all list
the same codecs in the same order. Add new codecs at the end.

Both send functions only to the first codec, which by default sends them by
name, so only the first codec can encode a function. DataFusion's
`ComposedPhysicalExtensionCodec` also doesn't route custom physical expressions,
window functions or higher-order functions to its codecs. Table scans, such as
Iceberg's, need neither.

## Rewriting the Logical Plan When a Query Runs

Some decisions belong to each run of a query rather than to its planning, such
as which version of a table to read. DataFusion makes that one in
`TableProvider::scan`, but Ballista physically plans a job on the scheduler,
possibly more than once, and a client never calls `scan`. A
`LogicalPlanHook` from `ballista_core::logical_plan_hook` is the place for it:

```rust
#[derive(Debug)]
struct PinTables;

#[async_trait]
impl LogicalPlanHook for PinTables {
    async fn before_submit(
        &self,
        plan: LogicalPlan,
        _session: &dyn Session,
    ) -> Result<LogicalPlan> {
        // For example, swap each scan of a catalog-backed table for the
        // version its catalog serves now.
        Ok(plan)
    }
}

let config = SessionConfig::new_with_ballista()
    .with_ballista_logical_plan_hook(Arc::new(PinTables));
```

A hook runs once each time a query is submitted, on the node that planned it,
before the plan is encoded or physically planned. A reused `DataFrame` or Flight
SQL prepared statement runs it again on every run. Hooks run in the order they
were added.

- For a client, add the hook to the configuration of the session state the
  context is built from. It runs in the client's query planner, after
  DataFusion has optimized the plan.
- For Flight SQL queries and Substrait plans, which the scheduler plans, add the
  hook to the scheduler's sessions with
  `SchedulerConfig::with_override_config_producer` or
  `with_override_session_builder`. It runs before the scheduler optimizes the
  plan. A logical plan sent by a client isn't hooked again on the scheduler.

For `EXPLAIN` and `EXPLAIN ANALYZE`, a hook is given the query being explained,
so the output describes the plan it returns.

By default `DataFrame::cache()` does nothing, so a cached frame's subplan is
hooked on every run like the rest of the plan. With `ballista.cache.noop` set to
`false`, a cache is computed once and then reused, so its subplan is hooked by
the first run that reaches it, and kept. Later runs submit the kept subplan, so a
cache rebuilt after its data is lost reads the same tables as the first build. In
those runs a hook sees the cache with an empty relation as its subplan.

A cache keeps its subplan when the plan is hooked, even if that run then fails or
never reaches the scheduler. A retry builds the cache from the versions the first
attempt chose, however much later it runs, while the rest of the query reads the
latest ones. To read newer versions, call `cache()` on the original `DataFrame`
again. `EXPLAIN` doesn't build a cache, so it doesn't decide what one keeps.

A later run hooks only what is outside its caches, so a table read both inside
and outside a cache, or in caches first reached by different runs, can be read at
different versions.

A hook must return a plan with the same schema: the same columns in the same
order, with the same qualifiers, names and logical types. Otherwise the query
fails. A table's schema may have changed since the query was planned, so a hook
that moves a scan to a newer version must have it return the columns the scan was
planned with, or return an error.

A client's plan is already optimized, so a `TableScan` may hold pushed-down
filters, a projection and a limit, and a filter its source accepted as `Exact`
isn't applied anywhere else. A hook that swaps a scan's source must use one that
applies them the same way, or the query returns wrong rows. An error from a hook
fails the query with that error.

A scan's projection holds column positions in its source's schema, which another
version of the table may order differently. When you swap the source, look the
columns up again by name, and keep the scan's other fields:

```rust
plan.transform_up_with_subqueries(|node| {
    Ok(match node {
        LogicalPlan::TableScan(mut scan) => {
            // `latest` is the `TableSource` of the version to read.
            let schema = latest.schema();
            let columns = scan.projected_schema.fields().iter();
            scan.projection = Some(
                columns
                    .map(|field| schema.index_of(field.name()))
                    .collect::<Result<_, _>>()?,
            );
            scan.source = Arc::clone(&latest);
            Transformed::yes(LogicalPlan::TableScan(scan))
        }
        node => Transformed::no(node),
    })
})
```

The query fails if a scan's source doesn't return the columns the scan was planned
with.

A plan may hold subqueries in its expressions, such as `IN`, `EXISTS` or a
scalar subquery. A Flight SQL plan isn't optimized yet, so it keeps every one,
and the optimizer can leave some in a client's plan too. A hook that rewrites
tables must look inside them as well, for example with
`LogicalPlan::transform_up_with_subqueries`, as `transform` and `apply` don't.

Hooks don't run for plans the client or the scheduler runs itself, such as
`SHOW`, DDL, `SET` or a query of `information_schema` alone, for a session
whose query planner is replaced with `with_ballista_query_planner` (unless that
planner delegates to `BallistaQueryPlanner`, or calls
`ballista_core::logical_plan_hook::run_logical_plan_hooks` on the plans it
submits), or for a physical plan submitted with `execute_physical_plan`. They
don't run for queries from a Python client either: its planner doesn't run them,
and the scheduler doesn't hook the logical plan it's sent. The query of a client's
`CREATE TABLE AS` runs on the cluster, so it is hooked.

## Example: Custom Object Store Integration

Extending basic building blocks will be demonstrated by integrating S3 object store. For this, new `ObjectStoreRegistry` and `S3Options` will be provided. `ObjectStoreRegistry` creates `ObjectStore` instances configured using `S3Options`, and caches them so that scans of the same bucket with the same options share one store.

For this specific task `config producer`, `runtime producer` and `session builder` have to be provided, and client, scheduler and executor need to be configured.

These three functions ship in `ballista_core::object_store`, so the snippets below are the
shipped implementations rather than something you have to write from scratch. They are included
from the source file at build time, so they cannot drift from it.

```{literalinclude} ../../../ballista/core/src/object_store.rs
:language: rust
:start-at: /// Custom [SessionConfig] constructor method
:end-before: /// Custom [RuntimeEnv] constructor method
```

```{literalinclude} ../../../ballista/core/src/object_store.rs
:language: rust
:start-at: /// Custom [RuntimeEnv] constructor method
:end-before: /// Custom [SessionState] with S3 support enabled
```

```{literalinclude} ../../../ballista/core/src/object_store.rs
:language: rust
:start-at: /// Custom [SessionState] with S3 support enabled
:end-before: /// Custom [SessionState] with S3 support.
```

`S3Options` & `CustomObjectStoreRegistry` are implemented in `ballista_core::object_store`. The
scheduler, executor, and client below are the runnable `custom-scheduler.rs`, `custom-executor.rs`,
and `custom-client.rs` from
[`examples/examples/`](https://github.com/apache/datafusion-ballista/tree/main/examples/examples),
also included from source.

### Configuring Scheduler

```{literalinclude} ../../../examples/examples/custom-scheduler.rs
:language: rust
:start-after: under the License.
```

To keep the scheduler's own command-line interface, parse `ballista_scheduler::config::Config`
with clap and convert it, then apply the overrides:

```rust
let opt = Config::parse();
let mut config: SchedulerConfig = opt.try_into()?;
config.override_config_producer = Some(Arc::new(session_config_with_s3_support));
config.override_session_builder = Some(Arc::new(session_state_with_s3_support));
```

### Configuring Executor

```{literalinclude} ../../../examples/examples/custom-executor.rs
:language: rust
:start-after: under the License.
```

As with the scheduler, to keep the executor's own command line, parse
`ballista_executor::config::Config` with clap, convert it to `ExecutorProcessConfig` with
`try_into()`, and then apply the overrides.

### Configuring Client

```{literalinclude} ../../../examples/examples/custom-client.rs
:language: rust
:start-after: under the License.
```

## Custom Physical Plan Nodes

A plan with `ExecutionPlan` nodes of your own can run on a Ballista cluster once the scheduler and the executors have a `physical codec` that serializes them. A node that holds data per partition needs one thing more.

When a stage is split between tasks, each task gets a copy of the plan restricted to its own partitions, and operators see only task-local partition indices: a task that runs partitions 4 and 5 executes partitions 0 and 1 of every node. The scheduler restricts the leaves it knows, such as shuffle readers and file and in-memory scans. A node it doesn't know would read its per-partition data, such as one list of files for each partition, from the wrong index, and the stage would return some partitions twice and others not at all. The scheduler fails a job whose split stage holds such a leaf, unless a task runs all of it or none of it. It does not check interior nodes: it cannot tell one that holds per-partition data from one that does not, such as a `FilterExec`, so an interior node of yours that holds per-partition data returns wrong results in a split stage unless you register it. Whether a stage is split depends on free task slots and on retries, so test with `ballista.scheduler.max_partitions_per_task` set low rather than relying on a small cluster to show the failure.

To make your node restrictable, give the scheduler a `PartitionSliceableResolver`. It is called with a node, its children already restricted, and the partitions the task runs, and returns the restricted node, or `None` for a node it doesn't know. A node of your own can implement `PartitionSliceable` to keep the slicing beside its fields:

```rust
use ballista_core::execution_plans::plan_algebra::{
    PartitionSliceable, PartitionSliceableResolver, slice_by_global_partition,
};

impl PartitionSliceable for MyScanExec {
    fn restrict_to_partitions(
        &self,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // `partitions` are indices of this node's own partitions, in the order
        // the task should number them.
        let files = slice_by_global_partition(&self.files, partitions, "MyScanExec", "file lists")?;
        Ok(Arc::new(MyScanExec::new(files, children)))
    }
}

#[derive(Debug)]
struct MyResolver;

impl PartitionSliceableResolver for MyResolver {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        plan.downcast_ref::<MyScanExec>()
            .map(|node| node.restrict_to_partitions(children, partitions))
    }
}

let config = SchedulerConfig::default().with_partition_sliceable_resolver(Arc::new(MyResolver));
```

- `children` are the node's inputs, none for a scan, restricted to `partitions`. An input the node declares `SinglePartition` arrives whole, as a join's build side does. Partition `i` of the node must read partition `i` of every other input.
- The restricted node must have exactly `partitions.len()` partitions. The scheduler rejects any other count.
- `partitions` is empty for a `UnionExec` branch that belongs to other tasks. Return a node without partitions. A leaf is never asked for none of its partitions: the scheduler replaces it with an empty leaf itself. A node with inputs is still asked, with its inputs already restricted to none. If such a node keeps its own partition count once its inputs are restricted, a task given part of the union's stage would also run partitions it doesn't own, so both planners give its branch a stage of its own. They decide without asking the resolver, so the branch gets that stage even when the resolver could restrict the node.
- The restricted node is serialized with the scheduler's `physical codec`, so what it carries per partition has to survive encoding and decoding.
- The resolver does not need `PartitionSliceable`. It can build the restricted node itself, which is the way to restrict a node you cannot implement the trait on, such as a `DataSourceExec` over a `DataSource` of your own: match it with `downcast_ref`, then build a `DataSourceExec` over the restricted source.
- The resolver is asked after Ballista's own list. A node that is read whole, such as one below a `CoalescePartitionsExec` or on a join's build side, needs none of this.
- The standalone scheduler reads the resolver from the session configuration. Register it with `with_ballista_partition_sliceable_resolver`, then use that configuration when building the session state passed to `SessionContext::standalone_with_state`.
