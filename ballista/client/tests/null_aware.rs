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
#[cfg(feature = "standalone")]
mod null_aware {
    use std::fs;
    use std::path::Path;
    use std::time::Duration;

    use crate::common::{
        ballista_state, check_matches, collect_text, datafusion_context,
        register_csv_tables, set_option, test_data_dir,
    };
    use ballista::prelude::SessionContextExt;
    use ballista_core::config::BALLISTA_EXECUTION_MODE;
    use datafusion::prelude::*;
    use tempfile::TempDir;

    fn write_tables(dir: &Path, t2_has_null: bool) {
        // t1: 4 files -> 4 partitions, values 0..19
        let t1 = dir.join("t1");
        fs::create_dir_all(&t1).unwrap();
        for i in 0..4i32 {
            let mut s = String::from("a\n");
            for v in 0..5i32 {
                s.push_str(&format!("{}\n", i * 5 + v));
            }
            fs::write(t1.join(format!("p{i}.csv")), s).unwrap();
        }

        // t2: 4 files -> 4 partitions. One file optionally holds a NULL key.
        // The second column keeps the empty field unambiguous, since a bare
        // blank line is skipped by the CSV reader rather than read as NULL.
        let t2 = dir.join("t2");
        fs::create_dir_all(&t2).unwrap();
        fs::write(t2.join("p0.csv"), "b,tag\n0,x\n1,x\n").unwrap();
        fs::write(
            t2.join("p1.csv"),
            if t2_has_null {
                "b,tag\n,x\n"
            } else {
                "b,tag\n2,x\n"
            },
        )
        .unwrap();
        fs::write(t2.join("p2.csv"), "b,tag\n3,x\n").unwrap();
        fs::write(t2.join("p3.csv"), "b,tag\n4,x\n").unwrap();
    }

    const QUERIES: &[(&str, &str)] = &[
        (
            "order_by",
            "select a from t1 where a not in (select b from t2) order by a",
        ),
        // An aggregate above the join, so `EnsureRequirements` reruns over its stage.
        (
            "group_by",
            "select a % 3, count(*) from t1 where a not in (select b from t2) \
             group by a % 3 order by 1",
        ),
    ];

    async fn run_case(case: &str, t2_has_null: bool) {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        write_tables(dir, t2_has_null);

        let df_ctx = datafusion_context();
        register_csv_tables(&df_ctx, dir, &["t1", "t2"]).await;
        let mut expected = vec![];
        for (_, sql) in QUERIES {
            expected.push(collect_text(&df_ctx, sql).await);
        }

        let mut mismatches = vec![];
        // "default" exercises the NOT IN logical rewrite under Ballista's
        // stock configuration (sort-merge joins): the rewrite removes the
        // subquery before decorrelation, so no null-aware join is planned at
        // all. "prefer_hash_join" and "aqe" exercise the rewrite under the
        // hash-join planning paths. "rewrite_disabled" turns the rewrite off
        // with hash joins preferred, covering the fallback path where the
        // null-aware join survives and is lowered to a single task, under the
        // default adaptive planner; "rewrite_disabled_static" and
        // "rewrite_disabled_pipelined" do the same under the static planner,
        // which pipelined mode always uses. All three run one partition per
        // task, as on a cluster.
        for variant in [
            "default",
            "prefer_hash_join",
            "aqe",
            "rewrite_disabled",
            "rewrite_disabled_static",
            "rewrite_disabled_pipelined",
        ] {
            // A standalone cluster started pipelined runs push-staged. Its
            // placement doesn't pick up a later `SET` of the task cap.
            let ctx = if variant == "rewrite_disabled_pipelined" {
                let state = ballista_state(&[
                    (BALLISTA_EXECUTION_MODE, "pipelined"),
                    ("ballista.scheduler.max_partitions_per_task", "1"),
                ]);
                SessionContext::standalone_with_state(state).await.unwrap()
            } else {
                SessionContext::standalone().await.unwrap()
            };
            if variant == "aqe" {
                set_option(&ctx, "ballista.planner.adaptive.enabled", "true").await;
            }
            if variant != "default" {
                set_option(&ctx, "datafusion.optimizer.prefer_hash_join", "true").await;
            }
            if variant.starts_with("rewrite_disabled") {
                set_option(&ctx, "ballista.optimizer.not_in_subquery_rewrite", "false")
                    .await;
                set_option(&ctx, "ballista.scheduler.max_partitions_per_task", "1").await;
            }
            if variant == "rewrite_disabled_static" {
                set_option(&ctx, "ballista.planner.adaptive.enabled", "false").await;
            }
            register_csv_tables(&ctx, dir, &["t1", "t2"]).await;

            for ((name, sql), expected) in QUERIES.iter().zip(&expected) {
                let label = format!("{case}/{variant}/{name}");
                check_matches(&ctx, &label, sql, expected, &mut mismatches).await;
            }
        }

        assert!(mismatches.is_empty(), "{}", mismatches.join("\n\n"));
    }

    /// `IN` and `NOT IN` over an empty subquery with a NULL on the left. With
    /// the adaptive planner this never returned (#2955), so each run is
    /// bounded by a timeout.
    #[tokio::test]
    async fn in_and_not_in_empty_subquery() {
        let sql = "WITH empty AS (SELECT 10 WHERE false) \
                   SELECT NULL IN (SELECT * FROM empty), NULL NOT IN (SELECT * FROM empty) \
                   FROM (SELECT 1) t";
        let expected = collect_text(&datafusion_context(), sql).await;

        let mut mismatches = vec![];
        for adaptive in ["true", "false"] {
            let state =
                ballista_state(&[("ballista.planner.adaptive.enabled", adaptive)]);
            let ctx = SessionContext::standalone_with_state(state).await.unwrap();
            let label = format!("adaptive={adaptive}");
            let run = check_matches(&ctx, &label, sql, &expected, &mut mismatches);
            if tokio::time::timeout(Duration::from_secs(60), run)
                .await
                .is_err()
            {
                mismatches.push(format!("[{label}] did not finish in 60 s"));
            }
        }

        assert!(mismatches.is_empty(), "{}", mismatches.join("\n\n"));
    }

    #[tokio::test]
    async fn not_in_with_null_in_subquery() {
        run_case("with_null", true).await;
    }

    #[tokio::test]
    async fn not_in_without_null_in_subquery() {
        run_case("without_null", false).await;
    }

    /// A constant on the left of `NOT IN` keeps the plan's schema and rows,
    /// under both planners. The second case returns rows, so its batches are
    /// checked even though the first case returns none.
    #[tokio::test]
    async fn constant_not_in_keeps_the_plan_schema() {
        for (t2, expected_rows) in [("(1), (NULL)", 0), ("(3)", 2)] {
            let sql = format!(
                "WITH t1(id) AS (VALUES (1), (2)), t2(id) AS (VALUES {t2}) \
                 SELECT id FROM t1 WHERE 1 NOT IN (SELECT id FROM t2) ORDER BY id"
            );
            for adaptive in ["true", "false"] {
                let label = format!("t2 = {t2}, adaptive = {adaptive}");
                let ctx = SessionContext::standalone().await.unwrap();
                set_option(&ctx, "ballista.planner.adaptive.enabled", adaptive).await;
                let df = ctx.sql(&sql).await.unwrap();
                let schema = df.schema().inner().clone();
                let batches = df.collect().await.unwrap();
                for batch in &batches {
                    assert_eq!(batch.schema(), schema, "{label}");
                }
                let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
                assert_eq!(rows, expected_rows, "{label}");
            }
        }
    }

    // Correlated and multi-column `NOT IN` subqueries lower to null-aware
    // `LeftAnti` and `LeftMark` hash joins with more than one join key
    // (apache/datafusion-ballista#2953). Expected results come from single-process
    // DataFusion over the same inputs.
    #[tokio::test]
    async fn correlated_and_multi_column_not_in() {
        // Static multi-file CSV fixtures (`c1`, `c2`: 4 files each -> 4 partitions,
        // covering NULLs in outer/subquery/correlation columns, with extra rows in
        // `c2` so it stays larger than `c1` and the join runs as `LeftAnti`).
        // Ballista cannot serialize `MemTable` providers in logical plans.
        let dir = Path::new(&test_data_dir()).join("null_aware");

        let queries: &[(&str, &str)] = &[
            // Exact repro from apache/datafusion-ballista#2953 (correlated NOT IN with a constant).
            (
                "correlated_constant_anti",
                "WITH t3(z) AS (VALUES (10), (NULL), (7)), \
                      t4(id, z) AS (VALUES (NULL, 10), (1, 99), (2, 7)) \
                 SELECT z FROM t3 \
                 WHERE 1 NOT IN (SELECT t4.id FROM t4 WHERE t4.z = t3.z) \
                 ORDER BY z",
            ),
            // Same correlated NOT IN with a constant in a SELECT expression (null-aware LeftMark).
            (
                "correlated_constant_mark",
                "WITH t3(z) AS (VALUES (10), (NULL), (7)), \
                      t4(id, z) AS (VALUES (NULL, 10), (1, 99), (2, 7)) \
                 SELECT z, 1 NOT IN (SELECT t4.id FROM t4 WHERE t4.z = t3.z) AS res \
                 FROM t3 \
                 ORDER BY z",
            ),
            // Correlated column NOT IN across partitioned tables (null-aware LeftAnti, 2 keys).
            (
                "correlated_column_anti",
                "SELECT a, g FROM c1 \
                 WHERE a NOT IN (SELECT x FROM c2 WHERE c2.g = c1.g) \
                 ORDER BY g, a",
            ),
            // Correlated column NOT IN in a SELECT expression (null-aware LeftMark, 2 keys).
            (
                "correlated_column_mark",
                "SELECT a, g, a NOT IN (SELECT x FROM c2 WHERE c2.g = c1.g) AS res \
                 FROM c1 \
                 ORDER BY g, a",
            ),
            // Multi-column NOT IN (null_aware_value_keys = 2, distinguishes 2 from 1 on (1, NULL)).
            (
                "multi_column_anti",
                "SELECT a, g FROM c1 \
                 WHERE (a, g) NOT IN (SELECT x, g FROM c2) \
                 ORDER BY g, a",
            ),
            // Multi-column NOT IN mark join (null-aware LeftMark, null_aware_value_keys = 2).
            (
                "multi_column_mark",
                "SELECT a, g, (a, g) NOT IN (SELECT x, g FROM c2) AS res \
                 FROM c1 \
                 ORDER BY g, a",
            ),
            // Correlated multi-column NOT IN (3 keys: 2 value keys + 1 correlation key).
            (
                "correlated_multi_column_anti",
                "SELECT a, b, g FROM c1 \
                 WHERE (a, b) NOT IN (SELECT x, y FROM c2 WHERE c2.g = c1.g) \
                 ORDER BY g, a, b",
            ),
        ];

        let df_ctx = datafusion_context();
        register_csv_tables(&df_ctx, &dir, &["c1", "c2"]).await;
        let mut expected = vec![];
        for (_, sql) in queries {
            expected.push(collect_text(&df_ctx, sql).await);
        }

        let mut mismatches = vec![];
        for variant in ["aqe", "aqe_one_partition_per_task", "static"] {
            let ctx = SessionContext::standalone().await.unwrap();
            match variant {
                "aqe" => {
                    set_option(&ctx, "ballista.planner.adaptive.enabled", "true").await;
                }
                "aqe_one_partition_per_task" => {
                    set_option(&ctx, "ballista.planner.adaptive.enabled", "true").await;
                    set_option(&ctx, "ballista.scheduler.max_partitions_per_task", "1")
                        .await;
                }
                "static" => {
                    set_option(&ctx, "ballista.planner.adaptive.enabled", "false").await;
                }
                _ => unreachable!(),
            }
            register_csv_tables(&ctx, &dir, &["c1", "c2"]).await;

            for ((name, sql), expected) in queries.iter().zip(&expected) {
                let label = format!("correlated/{variant}/{name}");
                check_matches(&ctx, &label, sql, expected, &mut mismatches).await;
            }
        }

        assert!(mismatches.is_empty(), "{}", mismatches.join("\n\n"));
    }
}
