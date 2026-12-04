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

/// End-to-end test of a query that reads an empty table under adaptive query
/// planning.
#[cfg(test)]
#[cfg(feature = "standalone")]
mod empty_input {
    use crate::common::{
        ballista_state, collect_lines, collect_text, register_csv_tables,
    };
    use ballista::prelude::SessionContextExt;
    use ballista_core::config::{
        BALLISTA_ADAPTIVE_PLANNER_ENABLED, BALLISTA_BROADCAST_JOIN_THRESHOLD_BYTES,
    };
    use datafusion::prelude::SessionContext;
    use std::io::Write;
    use std::ops::Range;
    use std::path::Path;
    use std::time::Duration;
    use tempfile::TempDir;

    /// The join finishes and returns the same rows as a run of the static
    /// planner.
    #[tokio::test]
    async fn left_join_with_an_empty_table_finishes() {
        let sql = "SELECT c.id, e.id AS other FROM customers c \
                   LEFT JOIN empty e ON e.email = c.email ORDER BY c.id";
        let dir = TempDir::new().unwrap();
        write_tables(dir.path(), &[("customers", 0..100), ("empty", 0..0)]);
        let tables = ["customers", "empty"];
        let reference = context(
            dir.path(),
            &tables,
            &[(BALLISTA_ADAPTIVE_PLANNER_ENABLED, "false")],
        )
        .await;
        let ctx = context(
            dir.path(),
            &tables,
            &[(BALLISTA_ADAPTIVE_PLANNER_ENABLED, "true")],
        )
        .await;

        let expected = collect_lines(&reference, sql).await;
        let actual =
            tokio::time::timeout(Duration::from_secs(60), collect_lines(&ctx, sql))
                .await
                .expect("the query finishes in 60 seconds");
        assert_eq!(actual, expected);
    }

    /// An inner join whose key ranges, measured on the finished shuffles of
    /// both sides, don't overlap is replaced by an empty result, and still
    /// returns the same rows as the static planner.
    #[tokio::test]
    async fn join_on_disjoint_key_ranges_is_skipped() {
        let sql = "SELECT e.id, l.id AS other FROM early e JOIN late l ON e.id = l.id";
        let dir = TempDir::new().unwrap();
        write_tables(dir.path(), &[("early", 0..100), ("late", 1000..1100)]);
        let tables = ["early", "late"];
        let shuffled = (BALLISTA_BROADCAST_JOIN_THRESHOLD_BYTES, "0");
        let reference = context(
            dir.path(),
            &tables,
            &[(BALLISTA_ADAPTIVE_PLANNER_ENABLED, "false"), shuffled],
        )
        .await;
        let ctx = context(
            dir.path(),
            &tables,
            &[(BALLISTA_ADAPTIVE_PLANNER_ENABLED, "true"), shuffled],
        )
        .await;

        assert_eq!(row_count(&reference, sql).await, 0);
        assert_eq!(row_count(&ctx, sql).await, 0);

        let plan = collect_text(&ctx, &format!("EXPLAIN ANALYZE {sql}")).await;
        assert!(plan.contains("EmptyExec"), "join was not skipped:\n{plan}");
        assert!(
            !plan.contains("HashJoinExec"),
            "join was not skipped:\n{plan}"
        );
    }

    /// The number of rows `sql` returns. [`collect_lines`] can't tell an empty
    /// result apart, since the formatted table always has its borders.
    async fn row_count(ctx: &SessionContext, sql: &str) -> usize {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches.iter().map(|batch| batch.num_rows()).sum()
    }

    /// Writes each of `tables` to `dir` as CSV of `(id, email)` rows, one per id.
    fn write_tables(dir: &Path, tables: &[(&str, Range<i32>)]) {
        for (name, ids) in tables {
            let table = dir.join(name);
            std::fs::create_dir(&table).unwrap();
            let mut out = std::fs::File::create(table.join("part-0.csv")).unwrap();
            writeln!(out, "id,email").unwrap();
            for id in ids.clone() {
                writeln!(out, "{id},user{id}@example.com").unwrap();
            }
        }
    }

    /// A standalone cluster over [`ballista_state`] with `options`, with the
    /// `tables` in `dir` registered, that plans every hash join as partitioned.
    async fn context(
        dir: &Path,
        tables: &[&str],
        options: &[(&str, &str)],
    ) -> SessionContext {
        let mut all_options = options.to_vec();
        all_options.extend([
            (
                "datafusion.optimizer.hash_join_single_partition_threshold",
                "0",
            ),
            (
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                "0",
            ),
        ]);
        let state = ballista_state(&all_options);
        let ctx = SessionContext::standalone_with_state(state).await.unwrap();
        register_csv_tables(&ctx, dir, tables).await;
        ctx
    }
}
