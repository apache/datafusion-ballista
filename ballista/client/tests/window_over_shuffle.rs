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

/// Windows partitioned on keys that need a hash shuffle between them. A
/// shuffle mixes the rows of every input partition, so whatever order they
/// had is gone, and the window above needs its own sort again.
#[cfg(test)]
#[cfg(feature = "standalone")]
mod window_over_shuffle {
    use crate::common::{ballista_state, collect_text};
    use ballista::prelude::SessionContextExt;
    use ballista_core::config::BALLISTA_ADAPTIVE_PLANNER_ENABLED;
    use datafusion::prelude::{CsvReadOptions, SessionConfig, SessionContext};
    use rstest::rstest;
    use std::path::Path;
    use std::time::Duration;

    const PREFER_EXISTING_SORT: &str = "datafusion.optimizer.prefer_existing_sort";

    async fn register(ctx: &SessionContext) {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/testdata/aggregate_test_100.csv");
        ctx.register_csv(
            "aggregate_test_100",
            path.to_str().unwrap(),
            CsvReadOptions::new().has_header(true),
        )
        .await
        .unwrap();
    }

    // https://github.com/apache/datafusion-ballista/issues/2951
    //
    // With `prefer_existing_sort` DataFusion keeps the order across the hash
    // repartition instead of sorting again above it, which a shuffle can't do,
    // so both planners sort again above the shuffle.
    #[rstest]
    #[case::adaptive("true", "false")]
    #[case::static_planner("false", "false")]
    #[case::adaptive_prefer_existing_sort("true", "true")]
    #[case::static_planner_prefer_existing_sort("false", "true")]
    #[tokio::test]
    async fn window_partitioned_by_a_prefix_of_a_shuffled_window(
        #[case] adaptive: &str,
        #[case] prefer_existing_sort: &str,
    ) {
        let sql = "SELECT c9, \
                     row_number() OVER (PARTITION BY c2, c9) AS row_number, \
                     count(c3) OVER (PARTITION BY c2) AS count_c3 \
                   FROM aggregate_test_100 ORDER BY c9 LIMIT 5";

        let oracle_ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(4)
                .set_str(PREFER_EXISTING_SORT, prefer_existing_sort),
        );
        register(&oracle_ctx).await;
        let expected = collect_text(&oracle_ctx, sql).await;

        let ctx = SessionContext::standalone_with_state(ballista_state(&[
            (BALLISTA_ADAPTIVE_PLANNER_ENABLED, adaptive),
            (PREFER_EXISTING_SORT, prefer_existing_sort),
        ]))
        .await
        .unwrap();
        register(&ctx).await;
        let actual =
            tokio::time::timeout(Duration::from_secs(60), collect_text(&ctx, sql))
                .await
                .expect("the query finishes in 60 seconds");

        assert_eq!(expected, actual, "{sql}");
    }
}
