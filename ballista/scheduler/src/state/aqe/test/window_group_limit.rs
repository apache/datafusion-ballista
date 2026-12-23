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

use crate::state::aqe::planner::AdaptivePlanner;
use crate::state::aqe::test::{
    mock_batch, mock_context, mock_partitions_with_statistics,
};
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;

/// The shape of TPC-DS q67: rank an aggregate within a group, keep the top.
const TOP_PER_GROUP: &str = "select * from ( \
    select c, s, rank() over (partition by c order by s desc) as rk \
    from (select c, b, sum(a) as s from t group by c, b)) \
    where rk <= 1";

#[tokio::test]
async fn the_rank_filter_runs_below_the_window_shuffle() {
    let ctx = SessionContext::new_with_config(mock_context().copied_config());
    ctx.register_batch("t", mock_batch().unwrap()).unwrap();
    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, TOP_PER_GROUP)
        .await
        .unwrap();

    // The aggregate's partial stage, then the stage that finishes it, which
    // now also ranks each partition before writing the window's shuffle.
    let mut writes_ranked = false;
    for stage in 0..4 {
        let Some(stages) = planner.identify_runnable_stages().unwrap() else {
            break;
        };
        for plan in &stages {
            let text = displayable(plan.as_ref()).indent(true).to_string();
            if text.contains("AggregateExec: mode=FinalPartitioned")
                && text.contains("PartitionedBoundedWindowAggExec")
            {
                writes_ranked = true;
            }
        }
        if stages.is_empty() {
            break;
        }
        planner
            .finalise_stage_internal(stage, mock_partitions_with_statistics())
            .unwrap();
    }
    assert!(writes_ranked);
}
