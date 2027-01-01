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
#[cfg(test)]
mod supported {

    use crate::common::{
        ALLTYPES_GROUP_BY, ALLTYPES_GROUP_BY_SQL, ALLTYPES_ID_GT_4, ALLTYPES_ID_GT_4_SQL,
        ALLTYPES_JOIN, ALLTYPES_JOIN_SQL, register_alltypes, remote_context,
        remote_context_with_state, remote_push_context, set_option, standalone_context,
        standalone_context_with_state, standalone_push_context, test_data,
    };
    use ballista_core::config::BallistaConfig;
    use ballista_core::execution_plans::DistributedQueryExec;
    use datafusion_proto::protobuf::LogicalPlanNode;

    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::*;
    use datafusion::{assert_batches_eq, prelude::SessionContext};
    use rstest::*;
    use std::path::PathBuf;
    use std::sync::Arc;

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_collect(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        let result = ctx.sql(ALLTYPES_ID_GT_4_SQL).await?.collect().await?;
        assert_batches_eq!(ALLTYPES_ID_GT_4, &result);

        Ok(())
    }

    // tests if client will collect statistics for
    // collect/show operation
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_collect_client_statistics_for_show(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        let plan = ctx
            .sql(ALLTYPES_ID_GT_4_SQL)
            .await?
            .create_physical_plan()
            .await?;

        let result = collect(plan.clone(), ctx.task_ctx()).await?;

        assert_batches_eq!(ALLTYPES_ID_GT_4, &result);

        let metrics = plan.metrics().unwrap();
        let rows = metrics.output_rows().unwrap();

        assert_eq!(3, rows);
        assert!(
            plan.metrics()
                .unwrap()
                .sum_by_name("transferred_bytes")
                .unwrap()
                .as_usize()
                > 0
        );

        // Verify timing metrics
        let job_execution_time = metrics.sum_by_name("job_execution_time_ms").unwrap();
        assert!(
            job_execution_time.as_usize() > 0,
            "job_execution_time_ms should be greater than 0"
        );

        let scheduling_time = metrics.sum_by_name("job_scheduling_in_ms").unwrap();
        assert!(
            scheduling_time.as_usize() > 0,
            "job_scheduling_in_ms should be non-negative"
        );

        let total_time = metrics.sum_by_name("total_query_time_ms").unwrap();
        assert!(
            total_time.as_usize() > 0,
            "total_query_time_ms should be greater than 0"
        );

        // Total time should be at least as long as execution time
        assert!(
            total_time.as_usize() >= job_execution_time.as_usize(),
            "total_query_time_ms should be >= job_execution_time_ms"
        );

        Ok(())
    }

    // tests if client will collect statistics for
    // insert operation
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_collect_client_statistics_for_insert(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;
        let write_dir = tempfile::tempdir().expect("temporary directory to be created");
        let write_dir_path = write_dir
            .path()
            .to_str()
            .expect("path to be converted to str");

        ctx.sql(&format!("CREATE EXTERNAL TABLE written_table (id INTEGER, string_col STRING, timestamp_col BIGINT) STORED AS PARQUET LOCATION '{write_dir_path}'")).await.unwrap().show().await.unwrap();

        let plan = ctx
            .sql("INSERT INTO written_table select  id, string_col, timestamp_col from test")
            .await?
            .create_physical_plan()
            .await?;

        let result = collect(plan.clone(), ctx.task_ctx()).await.unwrap();

        // INSERT operation should return only single row
        assert_eq!(1, plan.metrics().unwrap().output_rows().unwrap());
        assert!(
            plan.metrics()
                .unwrap()
                .sum_by_name("transferred_bytes")
                .unwrap()
                .as_usize()
                > 0
        );

        let expected = [
            "+-------+",
            "| count |",
            "+-------+",
            "| 8     |",
            "+-------+",
        ];

        assert_batches_eq!(expected, &result);

        // Verify timing metrics
        let metrics = plan.metrics().unwrap();
        let job_execution_time = metrics.sum_by_name("job_execution_time_ms").unwrap();
        assert!(
            job_execution_time.as_usize() > 0,
            "job_execution_time_ms should be greater than 0"
        );

        let total_time = metrics.sum_by_name("total_query_time_ms").unwrap();
        assert!(
            total_time.as_usize() >= job_execution_time.as_usize(),
            "total_query_time_ms should be >= job_execution_time_ms"
        );

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_show_configs(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let result = ctx
            .sql("select name from information_schema.df_settings where name like 'datafusion.%' order by name limit 5")
            .await?
            .collect()
            .await?;
        //
        let expected = [
            "+------------------------------------------------------+",
            "| name                                                 |",
            "+------------------------------------------------------+",
            "| datafusion.catalog.create_default_catalog_and_schema |",
            "| datafusion.catalog.default_catalog                   |",
            "| datafusion.catalog.default_schema                    |",
            "| datafusion.catalog.format                            |",
            "| datafusion.catalog.has_header                        |",
            "+------------------------------------------------------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_show_configs_ballista(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let state = ctx.state();
        let ballista_config_extension =
            state.config().options().extensions.get::<BallistaConfig>();

        // ballista configuration should be registered with
        // session state
        assert!(ballista_config_extension.is_some());

        let result = ctx
            .sql("select name, value from information_schema.df_settings where name = 'ballista.job.name'")
            .await?
            .collect()
            .await?;

        let expected = [
            "+-------------------+-------+",
            "| name              | value |",
            "+-------------------+-------+",
            "| ballista.job.name |       |",
            "+-------------------+-------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_set_configs(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        set_option(&ctx, "ballista.job.name", "Super Cool Ballista App").await;

        let result = ctx
            .sql("select name, value from information_schema.df_settings where name like 'ballista.job.name' order by name limit 1")
            .await?
            .collect()
            .await?;

        let expected = [
            "+-------------------+-------------------------+",
            "| name              | value                   |",
            "+-------------------+-------------------------+",
            "| ballista.job.name | Super Cool Ballista App |",
            "+-------------------+-------------------------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    /// A standalone context that plans with the static planner.
    async fn standalone_static_context() -> SessionContext {
        use ballista::prelude::SessionContextExt;
        let state = crate::common::ballista_state(&[(
            ballista_core::config::BALLISTA_ADAPTIVE_PLANNER_ENABLED,
            "false",
        )]);
        SessionContext::standalone_with_state(state).await.unwrap()
    }

    /// A repartition of a single input partition keeps its input's order, so
    /// DataFusion plans the second window here without a sort of its own. The
    /// static planner turns that repartition into a shuffle, which must sort
    /// again or the window fails its ordering check (#2957).
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::standalone_static(standalone_static_context())]
    #[tokio::test]
    async fn should_keep_repartition_order_for_window(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let dir = tempfile::tempdir()?;
        let rows = (0..20)
            .map(|i| format!("{},{},{}", i % 5, i * 7 % 11, i % 4))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(dir.path().join("t.csv"), format!("a,b,k\n{rows}\n"))?;
        ctx.register_csv(
            "t",
            dir.path().join("t.csv").to_str().unwrap(),
            CsvReadOptions::new(),
        )
        .await?;

        let result = ctx
            .sql(
                "SELECT k, \
                 sum(b) OVER (ORDER BY k RANGE UNBOUNDED PRECEDING) AS running, \
                 sum(a) OVER (PARTITION BY k ORDER BY k \
                   RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS per_k \
                 FROM t ORDER BY k, running, per_k LIMIT 6",
            )
            .await?
            .collect()
            .await?;

        let expected = [
            "+---+---------+-------+",
            "| k | running | per_k |",
            "+---+---------+-------+",
            "| 0 | 16      | 10    |",
            "| 0 | 16      | 10    |",
            "| 0 | 16      | 10    |",
            "| 0 | 16      | 10    |",
            "| 0 | 16      | 10    |",
            "| 1 | 45      | 10    |",
            "+---+---------+-------+",
        ];
        assert_batches_eq!(expected, &result);
        Ok(())
    }

    /// `datafusion.execution.time_zone` set with `SET` reaches the scheduler and
    /// the executors, so `to_timestamp` returns timestamps in that zone, as
    /// planned (#2965).
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[case::standalone_with_state(standalone_context_with_state())]
    #[case::remote_with_state(remote_context_with_state())]
    #[case::standalone_static(standalone_static_context())]
    #[tokio::test]
    async fn should_apply_time_zone_set_on_session(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        set_option(&ctx, "datafusion.execution.time_zone", "UTC").await;

        let result = ctx
            .sql("select arrow_typeof(to_timestamp(s)) as t, to_timestamp(s) as ts from (values ('2020-09-08T13:42:29')) as v(s)")
            .await?
            .collect()
            .await?;

        let expected = [
            "+----------------------+----------------------+",
            "| t                    | ts                   |",
            "+----------------------+----------------------+",
            "| Timestamp(ns, \"UTC\") | 2020-09-08T13:42:29Z |",
            "+----------------------+----------------------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    // select from ballista config
    // check for SET =
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_show_tables(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        // registering table to show in show tables
        register_alltypes(&ctx, "test").await;

        let result = ctx.sql("show tables").await?.collect().await?;
        //
        let expected = [
            "+---------------+--------------------+-------------+------------+",
            "| table_catalog | table_schema       | table_name  | table_type |",
            "+---------------+--------------------+-------------+------------+",
            "| datafusion    | public             | test        | BASE TABLE |",
            "| datafusion    | information_schema | tables      | VIEW       |",
            "| datafusion    | information_schema | views       | VIEW       |",
            "| datafusion    | information_schema | columns     | VIEW       |",
            "| datafusion    | information_schema | df_settings | VIEW       |",
            "| datafusion    | information_schema | schemata    | VIEW       |",
            "| datafusion    | information_schema | routines    | VIEW       |",
            "| datafusion    | information_schema | parameters  | VIEW       |",
            "+---------------+--------------------+-------------+------------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_create_external_table(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
        test_data: String,
    ) -> datafusion::error::Result<()> {
        ctx.sql(&format!("CREATE EXTERNAL TABLE tbl_test STORED AS PARQUET LOCATION '{test_data}/alltypes_plain.parquet'", )).await?.show().await?;

        let result = ctx
            .sql("select id, string_col, timestamp_col from tbl_test where id > 4")
            .await?
            .collect()
            .await?;
        let expected = [
            "+----+------------+---------------------+",
            "| id | string_col | timestamp_col       |",
            "+----+------------+---------------------+",
            "| 5  | 31         | 2009-03-01T00:01:00 |",
            "| 6  | 30         | 2009-04-01T00:00:00 |",
            "| 7  | 31         | 2009-04-01T00:01:00 |",
            "+----+------------+---------------------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_collect_from_dataframe(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
        test_data: String,
    ) -> datafusion::error::Result<()> {
        let df = ctx
            .read_parquet(
                &format!("{test_data}/alltypes_plain.parquet"),
                Default::default(),
            )
            .await?
            .select_columns(&["id", "bool_col", "timestamp_col"])?
            .filter(col("id").gt(lit(5)))?;

        let result = df.collect().await?;

        let expected = [
            "+----+----------+---------------------+",
            "| id | bool_col | timestamp_col       |",
            "+----+----------+---------------------+",
            "| 6  | true     | 2009-04-01T00:00:00 |",
            "| 7  | false    | 2009-04-01T00:01:00 |",
            "+----+----------+---------------------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_write(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;
        let write_dir = tempfile::tempdir().expect("temporary directory to be created");
        let write_dir_path = write_dir
            .path()
            .to_str()
            .expect("path to be converted to str");

        ctx.sql("select * from test")
            .await?
            .write_parquet(write_dir_path, Default::default(), Default::default())
            .await?;
        ctx.register_parquet("written_table", write_dir_path, Default::default())
            .await?;

        let result = ctx
            .sql("select id, string_col, timestamp_col from written_table where id > 4")
            .await?
            .collect()
            .await?;
        let expected = [
            "+----+------------+---------------------+",
            "| id | string_col | timestamp_col       |",
            "+----+------------+---------------------+",
            "| 5  | 31         | 2009-03-01T00:01:00 |",
            "| 6  | 30         | 2009-04-01T00:00:00 |",
            "| 7  | 31         | 2009-04-01T00:01:00 |",
            "+----+------------+---------------------+",
        ];

        assert_batches_eq!(expected, &result);
        Ok(())
    }

    // test checks if this view types have been disabled in the configuration
    //
    // `datafusion.execution.parquet.schema_force_view_types` have been disabled
    // temporary as they could break shuffle reader/writer.
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_disable_view_types(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let result = ctx
            .sql("select name, value from information_schema.df_settings where name like 'datafusion.execution.parquet.schema_force_view_types' or name like 'datafusion.sql_parser.map_string_types_to_utf8view' order by name limit 2")
            .await?
            .collect()
            .await?;

        let expected = [
            "+------------------------------------------------------+-------+",
            "| name                                                 | value |",
            "+------------------------------------------------------+-------+",
            "| datafusion.execution.parquet.schema_force_view_types | false |",
            "| datafusion.sql_parser.map_string_types_to_utf8view   | false |",
            "+------------------------------------------------------+-------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    // Ballista raises these DataFusion thresholds above zero so the adaptive
    // join resolver can collect a small build side into a broadcast
    // (CollectLeft) hash join instead of repartitioning it.
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_set_collect_left_thresholds(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let result = ctx
            .sql("select name, value from information_schema.df_settings where name in ('datafusion.optimizer.hash_join_single_partition_threshold', 'datafusion.optimizer.hash_join_single_partition_threshold_rows') order by name limit 2")
            .await?
            .collect()
            .await?;

        let expected = [
            "+----------------------------------------------------------------+-----------+",
            "| name                                                           | value     |",
            "+----------------------------------------------------------------+-----------+",
            "| datafusion.optimizer.hash_join_single_partition_threshold      | 134217728 |",
            "| datafusion.optimizer.hash_join_single_partition_threshold_rows | 1000000   |",
            "+----------------------------------------------------------------+-----------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_sql_show_with_url_table(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
        test_data: String,
    ) -> datafusion::error::Result<()> {
        // tests check if this configuration option
        // will work
        let ctx = ctx.enable_url_table();

        let result = ctx
            .sql(&format!("select string_col, timestamp_col from '{test_data}/alltypes_plain.parquet' where id > 4"))
            .await?
            .collect()
            .await?;

        assert_batches_eq!(ALLTYPES_ID_GT_4, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_support_sql_insert_into(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) {
        register_alltypes(&ctx, "test").await;
        let write_dir = tempfile::tempdir().expect("temporary directory to be created");
        let write_dir_path = write_dir
            .path()
            .to_str()
            .expect("path to be converted to str");

        ctx.sql(&format!("CREATE EXTERNAL TABLE written_table (id INTEGER, string_col STRING, timestamp_col BIGINT) STORED AS PARQUET LOCATION '{write_dir_path}'")).await.unwrap().show().await.unwrap();

        let _ = ctx
            .sql("INSERT INTO written_table select  id, string_col, timestamp_col from test")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        ctx.deregister_table("written_table")
            .expect("table to be dropped");

        ctx.register_parquet("written_table_test", write_dir_path, Default::default())
            .await
            .unwrap();

        let result = ctx
            .sql("select id, string_col, timestamp_col from written_table_test where id > 4 order by id")
            .await.unwrap()
            .collect()
            .await.unwrap();

        let expected = [
            "+----+------------+---------------------+",
            "| id | string_col | timestamp_col       |",
            "+----+------------+---------------------+",
            "| 5  | 1          | 1235865660000000000 |",
            "| 6  | 0          | 1238544000000000000 |",
            "| 7  | 1          | 1238544060000000000 |",
            "+----+------------+---------------------+",
        ];

        assert_batches_eq!(expected, &result);
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[case::standalone_state(standalone_context_with_state())]
    #[case::remote_state(remote_context_with_state())]
    #[tokio::test]
    async fn should_execute_sql_write_read_roundtrip(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        let expected = [
            "+----+------------+",
            "| id | string_col |",
            "+----+------------+",
            "| 5  | 31         |",
            "| 6  | 30         |",
            "| 7  | 31         |",
            "+----+------------+",
        ];

        let write_dir = tempfile::tempdir().expect("temporary directory to be created");
        let write_dir_path = PathBuf::from(
            write_dir
                .path()
                .to_str()
                .expect("path to be converted to str"),
        );

        let parquet_file = write_dir_path.join("p_written_table.parquet");
        let parquet_file = parquet_file.to_str().expect("cannot create csv file");

        ctx.sql("select * from test")
            .await?
            .write_parquet(parquet_file, Default::default(), Default::default())
            .await?;

        ctx.register_parquet("p_written_table", parquet_file, Default::default())
            .await?;

        let result = ctx
            .sql("select id, string_col from p_written_table where id > 4")
            .await?
            .collect()
            .await?;

        assert_batches_eq!(expected, &result);

        let csv_file = write_dir_path.join("c_written_table.csv");
        let csv_file = csv_file.to_str().expect("cannot create csv file");

        ctx.sql("select * from test")
            .await?
            .write_csv(csv_file, Default::default(), Default::default())
            .await?;

        ctx.register_csv("c_written_table", csv_file, Default::default())
            .await?;

        let result = ctx
            .sql("select id, string_col from c_written_table where id > 4")
            .await?
            .collect()
            .await?;

        assert_batches_eq!(expected, &result);

        let json_file = write_dir_path.join("j_written_table.json");
        let json_file = json_file.to_str().expect("cannot create csv file");

        ctx.sql("select * from test")
            .await?
            .write_json(json_file, Default::default(), Default::default())
            .await?;

        ctx.register_json("j_written_table", json_file, Default::default())
            .await?;

        let result = ctx
            .sql("select id, string_col from j_written_table where id > 4")
            .await?
            .collect()
            .await?;

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[case::standalone_state(standalone_context_with_state())]
    #[case::remote_state(remote_context_with_state())]
    #[tokio::test]
    async fn should_execute_sql_show_multiple_times(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        // there were cases when we break session context
        // with standalone setup. so subsequent query for the
        // same table fails with table does not exist
        for _ in 0..5 {
            let result = ctx.sql(ALLTYPES_ID_GT_4_SQL).await?.collect().await?;

            assert_batches_eq!(ALLTYPES_ID_GT_4, &result);
        }

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[case::standalone_state(standalone_context_with_state())]
    #[case::remote_state(remote_context_with_state())]
    #[tokio::test]
    async fn should_execute_group_by(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        let result = ctx.sql(ALLTYPES_GROUP_BY_SQL).await?.collect().await?;

        assert_batches_eq!(ALLTYPES_GROUP_BY, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_force_local_read(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        set_option(&ctx, "ballista.shuffle.force_remote_read", "true").await;

        let result = ctx
            .sql("select name, value from information_schema.df_settings where name like 'ballista.shuffle.force_remote_read' order by name limit 1")
            .await?
            .collect()
            .await?;

        let expected = [
            "+------------------------------------+-------+",
            "| name                               | value |",
            "+------------------------------------+-------+",
            "| ballista.shuffle.force_remote_read | true  |",
            "+------------------------------------+-------+",
        ];

        assert_batches_eq!(expected, &result);

        let result = ctx.sql(ALLTYPES_GROUP_BY_SQL).await?.collect().await?;

        assert_batches_eq!(ALLTYPES_GROUP_BY, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_force_local_read_with_flight(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        set_option(&ctx, "ballista.shuffle.force_remote_read", "true").await;

        set_option(&ctx, "ballista.shuffle.remote_read_prefer_flight", "true").await;

        let result = ctx
            .sql("select name, value from information_schema.df_settings where name like 'ballista.shuffle.remote_read_prefer_flight' order by name limit 1")
            .await?
            .collect()
            .await?;

        let expected = [
            "+--------------------------------------------+-------+",
            "| name                                       | value |",
            "+--------------------------------------------+-------+",
            "| ballista.shuffle.remote_read_prefer_flight | true  |",
            "+--------------------------------------------+-------+",
        ];

        assert_batches_eq!(expected, &result);

        let result = ctx.sql(ALLTYPES_GROUP_BY_SQL).await?.collect().await?;

        assert_batches_eq!(ALLTYPES_GROUP_BY, &result);

        Ok(())
    }

    // Sort Merge Join is supported since DF.v50
    // Ballista defaults to sort-merge join (see issue #1648). This test
    // verifies that default by inspecting the physical plan.
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_support_sort_merge_join(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "t0").await;

        register_alltypes(&ctx, "t1").await;

        let plan = ctx
            .sql(&format!("EXPLAIN {ALLTYPES_JOIN_SQL}"))
            .await?
            .collect()
            .await?;
        let plan_text = pretty_format_batches(&plan).unwrap().to_string();
        assert!(
            plan_text.contains("SortMergeJoinExec"),
            "expected SortMergeJoinExec in plan, got:\n{plan_text}"
        );
        assert!(
            !plan_text.contains("HashJoinExec"),
            "did not expect HashJoinExec in plan, got:\n{plan_text}"
        );

        let result = ctx.sql(ALLTYPES_JOIN_SQL).await?.collect().await?;

        assert_batches_eq!(ALLTYPES_JOIN, &result);

        Ok(())
    }

    // Users can opt back into hash join via the standard DataFusion knob,
    // even though Ballista defaults `prefer_hash_join` to false. See #1648.
    // There are no push-staged cases: those clusters are built from a session
    // state, and a scheduler built from a state plans with that state, so it
    // does not see the client's `SET`.
    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[tokio::test]
    async fn should_support_hash_join_when_opted_in(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "t0").await;

        register_alltypes(&ctx, "t1").await;

        set_option(&ctx, "datafusion.optimizer.prefer_hash_join", "true").await;

        let plan = ctx
            .sql(&format!("EXPLAIN {ALLTYPES_JOIN_SQL}"))
            .await?
            .collect()
            .await?;
        let plan_text = pretty_format_batches(&plan).unwrap().to_string();
        assert!(
            plan_text.contains("HashJoinExec"),
            "expected HashJoinExec in plan after opt-in, got:\n{plan_text}"
        );
        assert!(
            !plan_text.contains("SortMergeJoinExec"),
            "did not expect SortMergeJoinExec in plan after opt-in, got:\n{plan_text}"
        );

        let result = ctx.sql(ALLTYPES_JOIN_SQL).await?.collect().await?;

        assert_batches_eq!(ALLTYPES_JOIN, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_explain_query_correctly(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) {
        let result = ctx
            .sql("EXPLAIN select count(*), id from (select unnest([1,2,3,4,5]) as id) group by id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let expected: Vec<&str> = vec![
            "+------------------+----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+",
            "| plan_type        | plan                                                                                                                                                                             |",
            "+------------------+----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+",
            "| logical_plan     | Projection: count(Int64(1)) AS count(*), id                                                                                                                                      |",
            "|                  |   Aggregate: groupBy=[[id]], aggr=[[count(Int64(1))]]                                                                                                                            |",
            "|                  |     Projection: __unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)),depth=1) AS UNNEST(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5))) AS id |",
            "|                  |       Unnest: lists[__unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)))|depth=1] structs[]                                                            |",
            "|                  |         Projection: List([1, 2, 3, 4, 5]) AS __unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)))                                                      |",
            "|                  |           EmptyRelation: rows=1                                                                                                                                                  |",
            "| physical_plan    | ProjectionExec: expr=[count(Int64(1))@1 as count(*), id@0 as id]                                                                                                                 |",
            "|                  |   AggregateExec: mode=FinalPartitioned, gby=[id@0 as id], aggr=[count(Int64(1))]                                                                                                 |",
            "|                  |     RepartitionExec: partitioning=Hash([id@0], 16), input_partitions=1                                                                                                           |",
            "|                  |       AggregateExec: mode=Partial, gby=[id@0 as id], aggr=[count(Int64(1))]                                                                                                      |",
            "|                  |         ProjectionExec: expr=[__unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)),depth=1)@0 as id]                                                    |",
            "|                  |           UnnestExec                                                                                                                                                             |",
            "|                  |             ProjectionExec: expr=[[1, 2, 3, 4, 5] as __unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)))]                                             |",
            "|                  |               PlaceholderRowExec                                                                                                                                                 |",
            "|                  |                                                                                                                                                                                  |",
            "| distributed_plan | =========ResolvedStage[stage_id=1.0, partitions=1]=========                                                                                                                      |",
            "|                  | SortShuffleWriterExec: partitioning=Hash([id@0], 16)                                                                                                                             |",
            "|                  |   AggregateExec: mode=Partial, gby=[id@0 as id], aggr=[count(Int64(1))]                                                                                                          |",
            "|                  |     ProjectionExec: expr=[__unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)),depth=1)@0 as id]                                                        |",
            "|                  |       UnnestExec                                                                                                                                                                 |",
            "|                  |         ProjectionExec: expr=[[1, 2, 3, 4, 5] as __unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)))]                                                 |",
            "|                  |           PlaceholderRowExec                                                                                                                                                     |",
            "|                  |                                                                                                                                                                                  |",
            "|                  | =========UnResolvedStage[stage_id=2.0, children=1]=========                                                                                                                      |",
            "|                  | Inputs{1: StageOutput { partition_locations: {}, complete: false }}                                                                                                              |",
            "|                  | ShuffleWriterExec: partitioning: Hash([id@1], 16)                                                                                                                                |",
            "|                  |   ProjectionExec: expr=[count(Int64(1))@1 as count(*), id@0 as id]                                                                                                               |",
            "|                  |     AggregateExec: mode=FinalPartitioned, gby=[id@0 as id], aggr=[count(Int64(1))]                                                                                               |",
            "|                  |       UnresolvedShuffleExec: stage=1, partitioning: Hash([id@0], 16)                                                                                                             |",
            "|                  |                                                                                                                                                                                  |",
            "|                  |                                                                                                                                                                                  |",
            "+------------------+----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+",
        ];
        assert_batches_eq!(expected, &result);
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_explain_analyze_query(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let result = ctx
            .sql(
                "EXPLAIN ANALYZE select count(*), id from (select unnest([1,2,3,4,5]) as id) group by id",
            )
            .await?
            .collect()
            .await?;

        // Replace the metric values with "..." to keep the test stable.
        let sanitized_plan_text = result[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .lines()
            .map(|line| {
                if let Some(index) = line.find("metrics=[") {
                    let prefix = &line[..index];
                    let metrics = &line[index + "metrics=[".len()..];
                    let sanitized_metrics = metrics.strip_suffix(']').map_or_else(
                        || "...".to_string(),
                        |body| {
                            body.split(", ")
                                .map(|metric| {
                                    metric.split_once('=').map_or_else(
                                        || "...".to_string(),
                                        |(name, _)| format!("{name}=..."),
                                    )
                                })
                                .collect::<Vec<_>>()
                                .join(", ")
                        },
                    );
                    format!("{prefix}metrics=[{sanitized_metrics}]")
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");

        let sanitized = RecordBatch::try_new(
            result[0].schema(),
            vec![
                result[0].column(0).clone(),
                Arc::new(StringArray::from(vec![sanitized_plan_text])),
            ],
        )?;

        let expected = [
            "+-------------------+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+",
            "| plan_type         | plan                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |",
            "+-------------------+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+",
            "| Plan with Metrics | =========SuccessfulStage[stage_id=0, partitions=1]=========                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |",
            "|                   | SortShuffleWriterExec: partitioning=Hash([id@0], 16), metrics=[output_rows=..., input_rows=..., spill_bytes=..., spill_count=..., repart_time=..., spill_time=..., write_time=...]                                                                                                                                                                                                                                                                                                                                                                     |",
            "|                   |   AggregateExec: mode=Partial, gby=[id@0 as id], aggr=[count(Int64(1))], metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., spill_count=..., spilled_bytes=..., spilled_rows=..., early_emit_count=..., skipped_aggregation_rows=..., agg_expr_0_arguments_time=..., agg_expr_0_convert_to_state_time=..., agg_expr_0_state_time=..., agg_expr_0_update_time=..., aggregate_arguments_time=..., aggregation_time=..., emitting_time=..., time_calculating_group_ids=..., output_rows_skew=..., reduction_factor=...] |",
            "|                   |     ProjectionExec: expr=[__unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)),depth=1)@0 as id], metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., expr_0_eval_time=...]                                                                                                                                                                                                                                                                                                                  |",
            "|                   |       UnnestExec, metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., batches_split=..., input_batches=..., input_rows=...]                                                                                                                                                                                                                                                                                                                                                                                           |",
            "|                   |         ProjectionExec: expr=[[1, 2, 3, 4, 5] as __unnest_placeholder(make_array(Int64(1),Int64(2),Int64(3),Int64(4),Int64(5)))], metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., expr_0_eval_time=...]                                                                                                                                                                                                                                                                                                           |",
            "|                   |           PlaceholderRowExec, metrics=[...]                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |",
            "|                   |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |",
            "|                   | =========SuccessfulStage[stage_id=1, partitions=16]=========                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |",
            "|                   | ShuffleWriterExec: partitioning: Hash([id@1], 16), metrics=[output_rows=..., input_rows=..., write_time=...]                                                                                                                                                                                                                                                                                                                                                                                                                                           |",
            "|                   |   ProjectionExec: expr=[count(Int64(1))@1 as count(*), id@0 as id], metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., expr_0_eval_time=..., expr_1_eval_time=...]                                                                                                                                                                                                                                                                                                                                                   |",
            "|                   |     AggregateExec: mode=FinalPartitioned, gby=[id@0 as id], aggr=[count(Int64(1))], metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., spill_count=..., spilled_bytes=..., spilled_rows=..., agg_expr_0_arguments_time=..., agg_expr_0_evaluate_time=..., agg_expr_0_merge_time=..., agg_expr_0_state_time=..., aggregate_arguments_time=..., aggregation_time=..., emitting_time=..., time_calculating_group_ids=..., output_rows_skew=...]                                                                         |",
            "|                   |       ShuffleReaderExec: upstream_stage: 0, partitioning: Hash([id@0], 16), metrics=[output_rows=..., elapsed_compute=..., output_bytes=..., output_batches=..., decoded_bytes=..., fetch_requests=..., fetch_retries=..., local_partitions=..., remote_partitions=..., fetch_time=..., local_read_time=..., permit_wait_time=...]                                                                                                                                                                                                                     |",
            "+-------------------+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+",
        ];

        assert_batches_eq!(expected, &[sanitized]);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_explain_executed_plan(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let df = ctx
            .sql(
                "select count(*), id from (select unnest([1,2,3,4,5]) as id) group by id",
            )
            .await?;

        let plan = df.create_physical_plan().await?;

        // Execute so the scheduler assigns a job id and completes the stages.
        let _ = collect(plan.clone(), ctx.task_ctx()).await?;

        let dqe = plan
            .downcast_ref::<DistributedQueryExec<LogicalPlanNode>>()
            .expect("top operator should be a DistributedQueryExec<LogicalPlanNode>");

        let config = ctx.copied_config();

        // Plan without metrics.
        let plan_text = dqe.explain_executed_plan(&config, false).await?;
        assert!(
            plan_text.contains("SuccessfulStage"),
            "expected per-stage plan, got: {plan_text}"
        );
        assert!(
            !plan_text.contains("metrics=["),
            "expected no metrics, got: {plan_text}"
        );

        // Same plan with metrics.
        let plan_with_metrics = dqe.explain_executed_plan(&config, true).await?;
        assert!(
            plan_with_metrics.contains("metrics=["),
            "expected metrics, got: {plan_with_metrics}"
        );

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_force_client_pull(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        register_alltypes(&ctx, "test").await;

        set_option(&ctx, "ballista.client.pull", "true").await;

        let result = ctx
            .sql("select name, value from information_schema.df_settings where name like 'ballista.client.pull' order by name limit 1")
            .await?
            .collect()
            .await?;

        let expected = [
            "+----------------------+-------+",
            "| name                 | value |",
            "+----------------------+-------+",
            "| ballista.client.pull | true  |",
            "+----------------------+-------+",
        ];

        assert_batches_eq!(expected, &result);

        let result = ctx.sql(ALLTYPES_GROUP_BY_SQL).await?.collect().await?;

        assert_batches_eq!(ALLTYPES_GROUP_BY, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]

    async fn should_execute_sql_collect_from_arrow_file(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
        test_data: String,
    ) -> datafusion::error::Result<()> {
        ctx.register_arrow(
            "test",
            &format!("{test_data}/alltypes_plain.arrow"),
            Default::default(),
        )
        .await?;

        let result = ctx.sql(ALLTYPES_ID_GT_4_SQL).await?.collect().await?;
        assert_batches_eq!(ALLTYPES_ID_GT_4, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_set_io_retry_config(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        set_option(&ctx, "ballista.client.io_retries_times", "5").await;

        set_option(&ctx, "ballista.client.io_retry_wait_time_ms", "1500").await;

        let result = ctx
            .sql("select name, value from information_schema.df_settings where name like 'ballista.client.io_%' order by name")
            .await?
            .collect()
            .await?;

        let expected = [
            "+---------------------------------------+-------+",
            "| name                                  | value |",
            "+---------------------------------------+-------+",
            "| ballista.client.io_retries_times      | 5     |",
            "| ballista.client.io_retry_wait_time_ms | 1500  |",
            "+---------------------------------------+-------+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[rstest]
    #[case::standalone(standalone_context())]
    #[case::remote(remote_context())]
    #[case::standalone_push(standalone_push_context())]
    #[case::remote_push(remote_push_context())]
    #[tokio::test]
    async fn should_execute_asof_join(
        #[future(awt)]
        #[case]
        ctx: SessionContext,
    ) -> datafusion::error::Result<()> {
        let result = ctx
            .sql(
                "WITH asof_left (id, grp, ts) AS ( 
                     SELECT * FROM (VALUES (1, 'A', 1), (2, 'A', 4), (3, 'A', 7), (4, 'B', 2), (5, 'B', 8), (6, 'C', 3))
                 ), 
                 asof_right (grp, ts, val) AS ( 
                     SELECT * FROM (VALUES ('A', 2, 'a2'), ('A', 4, 'a4'), ('B', 6, 'b6'), ('A', 6, 'a6'), ('B', 1, 'b1'))
                 )
                 SELECT l.id, l.ts, r.ts AS r_ts, r.val
                 FROM asof_left l 
                 ASOF JOIN asof_right r
                 MATCH_CONDITION (l.ts >= r.ts)
                 ON l.grp = r.grp
                 ORDER BY l.id",
            )
            .await?;
        let plan = result.create_physical_plan().await?;
        let result = collect(plan.clone(), ctx.task_ctx()).await?;

        let expected = [
            "+----+----+------+-----+",
            "| id | ts | r_ts | val |",
            "+----+----+------+-----+",
            "| 1  | 1  |      |     |",
            "| 2  | 4  | 4    | a4  |",
            "| 3  | 7  | 6    | a6  |",
            "| 4  | 2  | 1    | b1  |",
            "| 5  | 8  | 6    | b6  |",
            "| 6  | 3  |      |     |",
            "+----+----+------+-----+",
        ];

        assert_batches_eq!(expected, &result);

        Ok(())
    }
}
