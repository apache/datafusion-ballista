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
mod join_ordering {
    use crate::common::{ballista_state, collect_text, datafusion_context};
    use ballista::prelude::SessionContextExt;
    use datafusion::prelude::SessionContext;

    // DataFusion sorts the probe side, `small`, for the ORDER BY or the window.
    // Ballista would swap the inputs once it knows their sizes.
    const QUERIES: &[&str] = &[
        "SELECT small.id FROM (SELECT unnest(range(0, 1000)) AS id) big \
         JOIN (SELECT unnest(range(0, 10)) AS id) small ON big.id = small.id \
         ORDER BY small.id DESC",
        "SELECT small.id, row_number() OVER (PARTITION BY small.id ORDER BY small.id) AS rn \
         FROM (SELECT unnest(range(0, 1000)) % 300 AS id) big \
         JOIN (SELECT unnest(range(0, 10)) AS id) small ON big.id = small.id \
         ORDER BY small.id, rn",
    ];

    /// Regression for <https://github.com/apache/datafusion-ballista/issues/3147>
    #[tokio::test]
    async fn join_keeps_the_order_of_its_probe_side() {
        let ctx = SessionContext::standalone_with_state(ballista_state(&[
            ("ballista.planner.adaptive.enabled", "false"),
            ("datafusion.optimizer.prefer_hash_join", "true"),
        ]))
        .await
        .unwrap();
        for sql in QUERIES {
            let expected = collect_text(&datafusion_context(), sql).await;
            assert_eq!(collect_text(&ctx, sql).await, expected, "{sql}");
        }
    }
}
