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

# Native Execution (experimental)

By default Ballista splits a job into stages that run across the cluster. For a
query that one machine can handle, that split is overhead: shuffle files
between stages, and a scheduling round trip for each.

Native execution, enabled with `ballista.execution.mode = native`, does not
split the job. The scheduler hands the whole DataFusion plan to one executor as
a single task, and the executor runs it as DataFusion would in a single
process. The result is written to shuffle files, which the client reads as it
does for any other job.

Native execution is experimental. Its behavior and settings may change.

## When to use it

Native execution suits queries whose data, and in particular whose join build
sides, one executor can handle. Different queries still run on different
executors, so it also suits many small concurrent queries.

Stay with staged execution for:

- queries that need more CPU or memory than one executor has;
- long-running queries, since a lost executor means starting the query again.

Ballista does not choose the mode itself: a native job runs on one executor
however large it is.

## Enabling it

Native jobs work with push-staged and pull-staged scheduling. Choose the mode
per session, from SQL:

```sql
SET ballista.execution.mode = 'native';
```

or when building the session:

```rust
let config = SessionConfig::new_with_ballista()
    .with_ballista_execution_mode(ExecutionMode::Native);
```

It can be changed between queries of one session.

## How a native job runs

- **Placement.** The job is one task. It reserves as many vcores as the plan's
  widest operator has partitions, or every free vcore of the executor it is
  given if fewer are free. It never waits for more, so on a busy executor it can
  start with few.
- **Parallelism.** `datafusion.execution.target_partitions` sets how many
  partitions the plan uses. Ballista's default is 16, whatever the executor's
  core count. Set it to the vcores of your executors to match what DataFusion
  does on one machine.
- **Memory.** With `--memory-pool-size` set, the task's memory pool is sized by
  the vcores it reserved.
- **Planning.** The job is planned with DataFusion's own defaults rather than
  Ballista's: round-robin repartitioning is on, hash joins are preferred, and
  DataFusion's thresholds decide when a build side is collected. These replace
  the session's own values of `datafusion.optimizer.prefer_hash_join`,
  `datafusion.optimizer.hash_join_single_partition_threshold`,
  `datafusion.optimizer.hash_join_single_partition_threshold_rows`,
  `datafusion.optimizer.enable_round_robin_repartition` and
  `datafusion.optimizer.enable_physical_uncorrelated_scalar_subquery`. A
  physical plan submitted to the scheduler runs as it is.
- **Failures.** A task that fails in a way that can be retried, or whose
  executor is lost, runs again from the start, within the scheduler's usual
  retry limits.
- **Cached DataFrames.** `DataFrame::cache()` works in a native session. See
  [Caching DataFrames](tuning-guide.md#caching-dataframes).

`EXPLAIN` shows the job's single stage under `distributed_plan`.

## Limitations

- Hash joins cannot spill, so a join with a large build side can run out of
  memory. Staged execution prefers sort-merge joins for this reason.
- Dynamic filter pushdown stays off, as in the other modes, so joins and top-k
  queries can read more than they would in DataFusion alone.
- The Ballista client optimizes a query before sending it, and rewrites
  uncorrelated scalar subqueries to joins. The results are the same, but the
  plan can differ from DataFusion's.
- Adaptive query execution and Ballista's own optimizer rules, such as semi-join
  reduction, do not apply on the scheduler.
- The result is written to disk in full before the client reads it.

See the [configuration reference](configs.md) for every setting.
