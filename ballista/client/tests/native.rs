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

mod common;

/// End-to-end tests of `ballista.execution.mode = native`. Each query's
/// results are compared with the same query run in staged mode and by
/// DataFusion alone.
#[cfg(test)]
#[cfg(feature = "standalone")]
mod native {
    use crate::common::{
        ORDERS_QUERIES, ballista_state, collect_lines, collect_text, datafusion_context,
        orders_customers_context, orders_customers_dir, register_orders_customers,
        set_option, setup_test_cluster_with_executors,
    };
    use ballista::prelude::SessionContextExt;
    use ballista_core::assert_plan;
    use ballista_core::config::{
        BALLISTA_CACHE_NOOP, BALLISTA_EXECUTION_MODE,
        BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY,
    };
    use ballista_scheduler::planner::DistributedPlanner;
    use ballista_scheduler::state::native_graph::NativePlanner;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::config::ConfigOptions;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::SessionContext;
    use std::path::Path;

    const NATIVE: (&str, &str) = (BALLISTA_EXECUTION_MODE, "native");

    async fn rows(ctx: &SessionContext, sql: &str, sorted: bool) -> Vec<String> {
        let mut lines = collect_lines(ctx, sql).await;
        if sorted {
            lines.sort();
        }
        lines
    }

    async fn check_matches_others(dir: &Path, native: &SessionContext) {
        let staged = orders_customers_context(dir, &[]).await;
        let datafusion = datafusion_context();
        register_orders_customers(&datafusion, dir).await;
        for (sql, sorted) in ORDERS_QUERIES {
            let actual = rows(native, sql, *sorted).await;
            let expected = rows(&datafusion, sql, *sorted).await;
            assert_eq!(actual, expected, "native differs from DataFusion: {sql}");
            let expected = rows(&staged, sql, *sorted).await;
            assert_eq!(actual, expected, "native differs from staged: {sql}");
        }
    }

    #[tokio::test]
    async fn native_results_match_when_tasks_are_pulled() {
        let dir = orders_customers_dir();
        let native = orders_customers_context(dir.path(), &[NATIVE]).await;
        check_matches_others(dir.path(), &native).await;
    }

    #[tokio::test]
    async fn native_results_match_when_tasks_are_pushed() {
        let dir = orders_customers_dir();
        let push = (BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY, "push-staged");
        let native = orders_customers_context(dir.path(), &[NATIVE, push]).await;
        check_matches_others(dir.path(), &native).await;
    }

    /// Two executors, each with fewer vcores than the plans have partitions. A
    /// job split between them would return its rows twice.
    #[tokio::test]
    async fn native_results_match_with_several_executors() {
        let dir = orders_customers_dir();
        let state = ballista_state(&[NATIVE]);
        let (host, port) = setup_test_cluster_with_executors(&state, 2, 2).await;
        let native =
            SessionContext::remote_with_state(&format!("df://{host}:{port}"), state)
                .await
                .unwrap();
        register_orders_customers(&native, dir.path()).await;
        check_matches_others(dir.path(), &native).await;
    }

    #[tokio::test]
    async fn one_session_switches_between_staged_and_native() {
        let dir = orders_customers_dir();
        let ctx = orders_customers_context(dir.path(), &[]).await;
        for (sql, sorted) in ORDERS_QUERIES {
            set_option(&ctx, BALLISTA_EXECUTION_MODE, "staged").await;
            let staged = rows(&ctx, sql, *sorted).await;
            set_option(&ctx, BALLISTA_EXECUTION_MODE, "native").await;
            let native = rows(&ctx, sql, *sorted).await;
            assert_eq!(native, staged, "native result differs for: {sql}");
        }
    }

    #[tokio::test]
    async fn native_session_caches_a_data_frame() {
        let dir = orders_customers_dir();
        let cache = (BALLISTA_CACHE_NOOP, "false");
        let ctx = orders_customers_context(dir.path(), &[NATIVE, cache]).await;
        let sql = "SELECT o_cust, count(*) AS n, sum(o_amount) AS total \
                   FROM orders GROUP BY o_cust";
        let expected =
            rows(&orders_customers_context(dir.path(), &[]).await, sql, true).await;

        let cached = ctx.sql(sql).await.unwrap().cache().await.unwrap();
        // The first run builds the cache, the second reads it.
        for run in 0..2 {
            if run == 1 {
                std::fs::remove_dir_all(dir.path().join("orders")).unwrap();
            }
            let batches = cached.clone().collect().await.unwrap();
            let text = pretty_format_batches(&batches).unwrap().to_string();
            let mut actual: Vec<String> = text.lines().map(str::to_owned).collect();
            actual.sort();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn native_limit_without_order_returns_the_limit() {
        let dir = orders_customers_dir();
        let ctx = orders_customers_context(dir.path(), &[NATIVE]).await;
        let batches = ctx
            .sql("SELECT o_id FROM orders LIMIT 3")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    }

    #[tokio::test]
    async fn native_query_error_reaches_the_client() {
        let dir = orders_customers_dir();
        let ctx = orders_customers_context(dir.path(), &[NATIVE]).await;
        let err = ctx
            .sql("SELECT o_id / (o_id - o_id) FROM orders")
            .await
            .unwrap()
            .collect()
            .await
            .expect_err("dividing by zero should fail the query");
        let text = err.to_string().to_lowercase().replace(' ', "");
        assert!(text.contains("dividebyzero"), "{err}");
    }

    /// The plan text of the only row of type `plan_type` that `sql` returns,
    /// without the heading of its stage and without metrics.
    async fn explained_stage(ctx: &SessionContext, sql: &str, plan_type: &str) -> String {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let plans: Vec<&str> = batches
            .iter()
            .flat_map(|batch| {
                let types = batch.column(0).as_string::<i32>().iter();
                types.zip(batch.column(1).as_string::<i32>().iter())
            })
            .filter(|(found, _)| *found == Some(plan_type))
            .filter_map(|(_, plan)| plan)
            .collect();
        let [plan] = plans.as_slice() else {
            panic!("expected one {plan_type} row, got {plans:?}");
        };
        let (heading, plan) = plan.trim().split_once('\n').unwrap();
        assert!(heading.contains("Stage[stage_id=1"), "{heading}");
        plan.lines()
            .map(|line| line.split(", metrics=[").next().unwrap())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The only stage is the plan DataFusion makes, exchanges included, under a
    /// shuffle writer, both as `EXPLAIN` describes it and as it ran.
    #[tokio::test]
    async fn native_explain_shows_one_stage() {
        let dir = orders_customers_dir();
        let sql = ORDERS_QUERIES[1].0;

        let datafusion = datafusion_context();
        register_orders_customers(&datafusion, dir.path()).await;
        let plan = datafusion.sql(sql).await.unwrap();
        let plan = plan.create_physical_plan().await.unwrap();
        let stages = NativePlanner::default()
            .plan_query_stages(&"job".into(), plan, &ConfigOptions::default())
            .unwrap();
        assert_eq!(stages.len(), 1);
        // The tables are in a temporary directory.
        insta::with_settings!({filters => vec![(r"\[[^\[\]]*/orders/", "[orders/")]}, {
            assert_plan!(stages[0].as_ref(), @r"
            ShuffleWriterExec: partitioning: UnknownPartitioning(1)
              SortPreservingMergeExec: [o_cust@0 ASC NULLS LAST]
                ProjectionExec: expr=[o_cust@0 as o_cust, count(Int64(1))@1 as n, sum(orders.o_amount)@2 as total]
                  SortExec: expr=[o_cust@0 ASC NULLS LAST], preserve_partitioning=[true]
                    AggregateExec: mode=FinalPartitioned, gby=[o_cust@0 as o_cust], aggr=[count(Int64(1)), sum(orders.o_amount)]
                      RepartitionExec: partitioning=Hash([o_cust@0], 4), input_partitions=4
                        AggregateExec: mode=Partial, gby=[o_cust@0 as o_cust], aggr=[count(Int64(1)), sum(orders.o_amount)]
                          DataSourceExec: file_groups={4 groups: [[orders/part-0.csv], [orders/part-1.csv], [orders/part-2.csv], [orders/part-3.csv]]}, projection=[o_cust, o_amount], file_type=csv, has_header=true
            ");
        });

        let stage = displayable(stages[0].as_ref()).indent(false).to_string();
        let ctx = orders_customers_context(dir.path(), &[NATIVE]).await;
        let explain = format!("EXPLAIN {sql}");
        let explained = explained_stage(&ctx, &explain, "distributed_plan").await;
        assert_eq!(explained, stage.trim());
        let analyze = format!("EXPLAIN ANALYZE {sql}");
        let ran = explained_stage(&ctx, &analyze, "Plan with Metrics").await;
        assert_eq!(ran, stage.trim());

        // Each of the four files has all 97 customers, and the metrics of the
        // plan's partitions are counted once.
        let analyzed = collect_text(&ctx, &analyze).await;
        assert!(analyzed.contains("output_rows=388,"), "{analyzed}");
    }
}
