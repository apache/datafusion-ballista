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

/// Dictionary-encoded columns keep their type through shuffles and the final
/// fetch, so the batches the client gets match the plan's schema.
#[cfg(test)]
#[cfg(feature = "standalone")]
mod dictionary {
    use crate::common::state_with_config;
    use ballista::prelude::{SessionConfigExt, SessionContextExt};
    use ballista_core::config::{
        BALLISTA_ADAPTIVE_PLANNER_ENABLED, BALLISTA_SHUFFLE_READER_FORCE_REMOTE_READ,
        BALLISTA_SHUFFLE_READER_REMOTE_PREFER_FLIGHT,
    };
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use rstest::rstest;

    async fn context(adaptive: bool, remote_flight: bool) -> SessionContext {
        let mut config = SessionConfig::new_with_ballista()
            .with_target_partitions(4)
            .set_bool(BALLISTA_ADAPTIVE_PLANNER_ENABLED, adaptive);
        if remote_flight {
            config = config
                .set_str(BALLISTA_SHUFFLE_READER_FORCE_REMOTE_READ, "true")
                .set_str(BALLISTA_SHUFFLE_READER_REMOTE_PREFER_FLIGHT, "true");
        }
        SessionContext::standalone_with_state(state_with_config(config))
            .await
            .unwrap()
    }

    #[rstest]
    #[case::project(
        "SELECT arrow_cast(column1, 'Dictionary(Int32, Utf8)') AS c \
                     FROM (VALUES ('a'), ('b'), ('a')) ORDER BY c"
    )]
    #[case::shuffle(
        "SELECT c, count(*) AS n FROM (SELECT arrow_cast(column1, \
                     'Dictionary(Int32, Utf8)') AS c FROM (VALUES ('a'), ('b'), ('a'))) \
                     GROUP BY c ORDER BY c"
    )]
    #[tokio::test]
    async fn batches_keep_dictionary_columns(
        #[case] sql: &str,
        #[values(false, true)] adaptive: bool,
        #[values(false, true)] remote_flight: bool,
    ) {
        let ctx = context(adaptive, remote_flight).await;
        let df = ctx.sql(sql).await.unwrap();
        let expected = df.schema().as_arrow().clone();
        let batches = df.collect().await.unwrap();

        assert!(!batches.is_empty());
        for batch in &batches {
            for (field, expected) in batch.schema().fields().iter().zip(expected.fields())
            {
                assert_eq!(
                    field.data_type(),
                    expected.data_type(),
                    "column {}",
                    field.name()
                );
            }
        }
        let column = pretty_format_batches(&batches).unwrap().to_string();
        assert!(column.contains("| a "), "{column}");
        assert!(column.contains("| b "), "{column}");
    }
}
