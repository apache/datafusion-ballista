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
mod float16 {
    use crate::common::ballista_state;
    use ballista::prelude::SessionContextExt;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{DataType, Float16Type};
    use datafusion::prelude::*;

    /// Arithmetic over `Float16` values keeps the `Float16` type the plan
    /// schema promises, under both planners. The literals in this query
    /// used to widen to `Float32` on their way through the protobuf plan
    /// encoding, so the batches came back as `Float32` (#2964).
    #[tokio::test]
    async fn float16_arithmetic_keeps_float16_batches() {
        let sql = concat!(
            "SELECT column1 + 1::tinyint AS x ",
            "FROM (VALUES (arrow_cast(1, 'Float16')), ",
            "(arrow_cast(2, 'Float16'))) t(column1) ",
            "ORDER BY x"
        );
        for adaptive in ["true", "false"] {
            let state =
                ballista_state(&[("ballista.planner.adaptive.enabled", adaptive)]);
            let ctx = SessionContext::standalone_with_state(state).await.unwrap();
            let df = ctx.sql(sql).await.unwrap();
            let schema = df.schema().inner().clone();
            assert_eq!(schema.field(0).data_type(), &DataType::Float16);
            let batches = df.collect().await.unwrap();
            assert!(!batches.is_empty(), "adaptive = {adaptive}");
            let mut values = vec![];
            for batch in &batches {
                assert_eq!(batch.schema(), schema, "adaptive = {adaptive}");
                assert_eq!(
                    batch.column(0).data_type(),
                    &DataType::Float16,
                    "adaptive = {adaptive}"
                );
                values.extend(
                    batch
                        .column(0)
                        .as_primitive::<Float16Type>()
                        .values()
                        .iter()
                        .map(|value| value.to_f32()),
                );
            }
            assert_eq!(values, vec![2.0, 3.0], "adaptive = {adaptive}");
        }
    }

    /// `Float16` literals in other expression positions keep their type
    /// too, and a null `Float16` literal stays `Float16`.
    #[tokio::test]
    async fn float16_literals_keep_float16_batches() {
        let queries = [
            "SELECT arrow_cast(1, 'Float16') AS x",
            "SELECT arrow_cast(NULL, 'Float16') AS x",
            concat!(
                "SELECT column1 AS x ",
                "FROM (VALUES (arrow_cast(1, 'Float16')), ",
                "(arrow_cast(2, 'Float16'))) t(column1) ",
                "WHERE column1 > arrow_cast(1, 'Float16')"
            ),
            concat!(
                "SELECT column1 + 1::tinyint ",
                "FROM (VALUES (arrow_cast(1, 'Float16'))) t(column1)"
            ),
        ];
        for adaptive in ["true", "false"] {
            let state =
                ballista_state(&[("ballista.planner.adaptive.enabled", adaptive)]);
            let ctx = SessionContext::standalone_with_state(state).await.unwrap();
            for sql in queries {
                let df = ctx.sql(sql).await.unwrap();
                let schema = df.schema().inner().clone();
                assert_eq!(
                    schema.field(0).data_type(),
                    &DataType::Float16,
                    "adaptive = {adaptive}, sql = {sql}"
                );
                let batches = df.collect().await.unwrap();
                assert!(!batches.is_empty(), "adaptive = {adaptive}, sql = {sql}");
                for batch in &batches {
                    assert_eq!(
                        batch.schema(),
                        schema,
                        "adaptive = {adaptive}, sql = {sql}"
                    );
                    assert_eq!(
                        batch.column(0).data_type(),
                        &DataType::Float16,
                        "adaptive = {adaptive}, sql = {sql}"
                    );
                }
            }
        }
    }
}
