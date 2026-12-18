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

//! [`LogicalPlanHook`]s for testing where and how often hooks run.

use std::sync::atomic::{AtomicI64, Ordering};

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, Values, lit};

use crate::logical_plan_hook::LogicalPlanHook;

/// Replaces every `VALUES` list in a plan with one row holding `n`, the number
/// of times this hook has been called, starting at 1.
///
/// A run of a query calls it once, plus once for each cache whose subplan the
/// run hooks. Run on `SELECT column1 AS run FROM (VALUES (0))`, which holds no
/// cache, a query returns which run it is, so a result of 1 and then 2 shows
/// the hook ran exactly once per run, and that the plan it returned is the one
/// that ran. A list in a cached frame shows which call hooked the cache.
#[derive(Debug, Default)]
pub struct CountCalls(AtomicI64);

#[async_trait]
impl LogicalPlanHook for CountCalls {
    async fn before_submit(
        &self,
        plan: LogicalPlan,
        _session: &dyn Session,
    ) -> Result<LogicalPlan> {
        let call = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        let plan = plan.transform_up_with_subqueries(|node| {
            Ok(match node {
                LogicalPlan::Values(Values { schema, .. }) => {
                    Transformed::yes(LogicalPlan::Values(Values {
                        schema,
                        values: vec![vec![lit(call)]],
                    }))
                }
                node => Transformed::no(node),
            })
        })?;
        Ok(plan.data)
    }
}

/// Fails every query it runs on, with `Execution error: rejected by AlwaysFail`.
#[derive(Debug)]
pub struct AlwaysFail;

#[async_trait]
impl LogicalPlanHook for AlwaysFail {
    async fn before_submit(
        &self,
        _plan: LogicalPlan,
        _session: &dyn Session,
    ) -> Result<LogicalPlan> {
        exec_err!("rejected by AlwaysFail")
    }
}

/// Filters out every row of the plan it's given.
///
/// The optimizer then replaces the plan with an empty one, so it shows in a
/// physical plan, such as the one `EXPLAIN ANALYZE` prints, whether the hooked
/// plan is the one that ran.
#[derive(Debug)]
pub struct RemoveAllRows;

#[async_trait]
impl LogicalPlanHook for RemoveAllRows {
    async fn before_submit(
        &self,
        plan: LogicalPlan,
        _session: &dyn Session,
    ) -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(plan).filter(lit(false))?.build()
    }
}
