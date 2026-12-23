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

//! A logical plan hook runs on the client each time a query is submitted.

mod common;

#[cfg(feature = "standalone")]
mod standalone {
    use std::path::Path;
    use std::sync::Arc;

    use ballista::prelude::{SessionConfigExt, SessionContextExt};
    use ballista_core::logical_plan_hook::LogicalPlanHook;
    use ballista_core::test_utils::logical_plan_hook::{
        AlwaysFail, CountCalls, ReadVersion, RemoveAllRows,
    };
    use datafusion::arrow::array::AsArray;
    use datafusion::assert_batches_eq;
    use datafusion::catalog::TableProvider;
    use datafusion::error::Result;
    use datafusion::logical_expr::JoinType;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use crate::common::{set_option, state_with_config};

    /// Standalone Ballista whose session runs `hook`.
    ///
    /// The in-process scheduler's sessions start from the same state, so they
    /// share `hook`. A scheduler that hooked a plan the client sent would call
    /// it a second time on each run, which the counts below would show.
    async fn context(hook: Arc<dyn LogicalPlanHook>) -> Result<SessionContext> {
        let config =
            SessionConfig::new_with_ballista().with_ballista_logical_plan_hook(hook);
        SessionContext::standalone_with_state(state_with_config(config)).await
    }

    #[tokio::test]
    async fn should_run_the_hook_once_on_each_run_of_a_dataframe() -> Result<()> {
        let ctx = context(Arc::new(CountCalls::default())).await?;
        let df = ctx.sql("SELECT column1 AS run FROM (VALUES (0))").await?;

        for run in ["| 1   |", "| 2   |"] {
            let result = df.clone().collect().await?;
            assert_batches_eq!(
                ["+-----+", "| run |", "+-----+", run, "+-----+"],
                &result
            );
        }

        Ok(())
    }

    /// The query of a `CREATE TABLE AS` runs on the cluster, so it is hooked,
    /// though the client runs the statement itself.
    #[tokio::test]
    async fn should_hook_the_query_of_a_create_table_as() -> Result<()> {
        let ctx = context(Arc::new(CountCalls::default())).await?;
        ctx.sql("CREATE TABLE t AS SELECT column1 AS run FROM (VALUES (0))")
            .await?;
        let table = ctx.table_provider("t").await?;

        let result = SessionContext::new().read_table(table)?.collect().await?;
        assert_batches_eq!(
            ["+-----+", "| run |", "+-----+", "| 1   |", "+-----+"],
            &result
        );

        Ok(())
    }

    /// A CSV table of `columns` in `dir`, partitioned by `day`, with one file for
    /// each of `days`.
    async fn orders(
        dir: &Path,
        columns: &str,
        days: [&str; 2],
    ) -> Result<Arc<dyn TableProvider>> {
        for (day, rows) in (1..).zip(days) {
            let partition = dir.join(format!("day={day}"));
            std::fs::create_dir(&partition)?;
            std::fs::write(partition.join("data.csv"), rows)?;
        }
        let ctx = SessionContext::new();
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE orders ({columns}, day INT) \
             STORED AS CSV PARTITIONED BY (day) LOCATION '{}/' \
             OPTIONS ('format.has_header' 'false')",
            dir.display()
        ))
        .await?;
        ctx.table_provider("orders").await
    }

    /// Each run reads the version of the table its hook swapped in, in both the
    /// query and its subquery. The filters on `day`, a partition column, are
    /// `Exact`, so only the scans apply them, and the new source must too. The new
    /// version also has its columns in another order.
    #[tokio::test]
    async fn should_read_the_source_a_hook_swaps_in() -> Result<()> {
        let (old_dir, new_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let old = orders(
            old_dir.path(),
            "id INT, name VARCHAR",
            ["1,x\n2,x\n", "1,old1\n3,old3\n"],
        )
        .await?;
        let new = orders(
            new_dir.path(),
            "name VARCHAR, id INT",
            ["x,1\nx,3\n", "new1,1\nnew2,2\nnew3,3\n"],
        )
        .await?;

        let hook = Arc::new(ReadVersion::new(Arc::clone(&old)));
        let ctx = context(hook.clone()).await?;
        ctx.register_table("orders", old)?;
        let df = ctx
            .sql(
                "SELECT name FROM orders WHERE day = 2 \
                 AND id IN (SELECT id FROM orders WHERE day = 1) ORDER BY name",
            )
            .await?;
        assert_eq!(
            df.clone()
                .into_optimized_plan()?
                .display_indent()
                .to_string(),
            "Sort: orders.name ASC NULLS LAST\
             \n  Projection: orders.name\
             \n    LeftSemi Join: orders.id = __correlated_sq_1.id\
             \n      TableScan: orders projection=[id, name], \
             full_filters=[orders.day = Int32(2)]\
             \n      SubqueryAlias: __correlated_sq_1\
             \n        TableScan: orders projection=[id], \
             full_filters=[orders.day = Int32(1)]"
        );

        let result = df.clone().collect().await?;
        assert_batches_eq!(
            ["+------+", "| name |", "+------+", "| old1 |", "+------+"],
            &result
        );

        hook.set(new);
        let result = df.collect().await?;
        assert_batches_eq!(
            [
                "+------+", "| name |", "+------+", "| new1 |", "| new3 |", "+------+"
            ],
            &result
        );

        Ok(())
    }

    /// A cached frame's subplan is hooked by the first run only, and the rest of
    /// the query on every run.
    #[tokio::test]
    async fn should_hook_a_cached_dataframe_once() -> Result<()> {
        let ctx = context(Arc::new(CountCalls::default())).await?;
        set_option(&ctx, "ballista.cache.noop", "false").await;
        let cached = ctx
            .sql("SELECT column1 AS cached FROM (VALUES (0))")
            .await?
            .cache()
            .await?;
        let fresh = ctx.sql("SELECT column1 AS run FROM (VALUES (0))").await?;
        let df = cached.join(fresh, JoinType::Inner, &[], &[], None)?;

        for row in ["| 1      | 1   |", "| 1      | 2   |", "| 1      | 3   |"] {
            let result = df.clone().collect().await?;
            assert_batches_eq!(
                [
                    "+--------+-----+",
                    "| cached | run |",
                    "+--------+-----+",
                    row,
                    "+--------+-----+"
                ],
                &result
            );
        }

        Ok(())
    }

    /// A cache built again, here by a second cluster that doesn't hold its data,
    /// reads what the first run's hooks chose, though the hooks have run again.
    #[tokio::test]
    async fn should_rebuild_a_cache_from_the_subplan_it_keeps() -> Result<()> {
        let hook = Arc::new(CountCalls::default());
        let first = context(hook.clone()).await?;
        let second = context(hook).await?;
        set_option(&first, "ballista.cache.noop", "false").await;
        let cached = first
            .sql("SELECT column1 AS cached FROM (VALUES (0))")
            .await?
            .cache()
            .await?;

        for ctx in [first, second] {
            let plan = cached.logical_plan().clone();
            let result = ctx.execute_logical_plan(plan).await?.collect().await?;
            assert_batches_eq!(
                [
                    "+--------+",
                    "| cached |",
                    "+--------+",
                    "| 1      |",
                    "+--------+"
                ],
                &result
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn should_fail_a_query_with_its_hooks_error() -> Result<()> {
        let ctx = context(Arc::new(AlwaysFail)).await?;

        for sql in ["SELECT 1", "EXPLAIN SELECT 1", "EXPLAIN ANALYZE SELECT 1"] {
            let error = ctx.sql(sql).await?.collect().await.unwrap_err();
            assert_eq!(
                error.to_string(),
                "Execution error: rejected by AlwaysFail",
                "{sql}"
            );
        }

        Ok(())
    }

    /// `EXPLAIN` shows the plan its hooks return: the hook filters out every
    /// row, so the plan reads nothing.
    #[tokio::test]
    async fn should_show_the_hooked_plan_under_explain() -> Result<()> {
        let ctx = context(Arc::new(RemoveAllRows)).await?;
        let result = ctx
            .sql("EXPLAIN SELECT column1 AS run FROM (VALUES (0))")
            .await?
            .collect()
            .await?;

        let expected = [
            "+------------------+-------------------------------------------------------------+",
            "| plan_type        | plan                                                        |",
            "+------------------+-------------------------------------------------------------+",
            "| logical_plan     | Filter: Boolean(false)                                      |",
            "|                  |   Projection: column1 AS run                                |",
            "|                  |     Values: (Int64(0))                                      |",
            "| physical_plan    | EmptyExec                                                   |",
            "|                  |                                                             |",
            "| distributed_plan | =========ResolvedStage[stage_id=1.0, partitions=1]========= |",
            "|                  | ShuffleWriterExec: partitioning: UnknownPartitioning(1)     |",
            "|                  |   EmptyExec                                                 |",
            "|                  |                                                             |",
            "|                  |                                                             |",
            "+------------------+-------------------------------------------------------------+",
        ];
        assert_batches_eq!(expected, &result);

        Ok(())
    }

    /// `EXPLAIN ANALYZE` runs the plan its hooks return: the hook filters out
    /// every row, so the plan that ran reads nothing.
    #[tokio::test]
    async fn should_run_the_hooked_plan_under_explain_analyze() -> Result<()> {
        let ctx = context(Arc::new(RemoveAllRows)).await?;
        let result = ctx
            .sql("EXPLAIN ANALYZE SELECT column1 AS run FROM (VALUES (0))")
            .await?
            .collect()
            .await?;

        // Metrics hold timings, so only the plan is compared.
        let plan = result[0]
            .column(1)
            .as_string::<i32>()
            .value(0)
            .lines()
            .map(|line| line.split(", metrics=[").next().unwrap_or(line))
            .collect::<Vec<_>>();
        assert_eq!(
            plan,
            [
                "=========SuccessfulStage[stage_id=0, partitions=1]=========",
                "ShuffleWriterExec: partitioning: UnknownPartitioning(1)",
                "  EmptyExec",
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn should_not_run_hooks_for_a_query_the_client_runs_itself() -> Result<()> {
        let ctx = context(Arc::new(AlwaysFail)).await?;

        let sql = "SELECT table_name FROM information_schema.tables \
                   WHERE table_name = 'tables'";
        let result = ctx.sql(sql).await?.collect().await?;
        let expected = [
            "+------------+",
            "| table_name |",
            "+------------+",
            "| tables     |",
            "+------------+",
        ];
        assert_batches_eq!(expected, &result);

        Ok(())
    }
}
