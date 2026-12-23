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
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Result, exec_err};
use datafusion::datasource::provider_as_source;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, Values, lit};

use crate::logical_plan_hook::LogicalPlanHook;

/// Replaces every `VALUES` list in a plan with one row holding `n`, the number
/// of times this hook has been called, starting at 1.
///
/// Run on `SELECT column1 AS run FROM (VALUES (0))`, a query returns which run it
/// is, so a result of 1 and then 2 shows the hook ran exactly once per run, and
/// that the plan it returned is the one that ran. A list in a cached frame shows
/// which run hooked the cache.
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

/// Makes every scan read `self.0`, with the columns, filters and limit it was
/// planned with, as a hook that pins table versions does.
#[derive(Debug)]
pub struct ReadVersion(Mutex<Arc<dyn TableProvider>>);

impl ReadVersion {
    /// A hook that makes scans read `version`.
    pub fn new(version: Arc<dyn TableProvider>) -> Self {
        Self(Mutex::new(version))
    }

    /// Makes scans read `version` from the next run on.
    pub fn set(&self, version: Arc<dyn TableProvider>) {
        *self.0.lock().unwrap() = version;
    }
}

#[async_trait]
impl LogicalPlanHook for ReadVersion {
    async fn before_submit(
        &self,
        plan: LogicalPlan,
        _session: &dyn Session,
    ) -> Result<LogicalPlan> {
        let source = provider_as_source(Arc::clone(&self.0.lock().unwrap()));
        let plan = plan.transform_up_with_subqueries(|node| {
            Ok(match node {
                LogicalPlan::TableScan(mut scan) => {
                    // `projection` holds positions in the old source's schema.
                    let schema = source.schema();
                    let columns = scan.projected_schema.fields().iter();
                    scan.projection = Some(
                        columns
                            .map(|field| schema.index_of(field.name()))
                            .collect::<Result<_, _>>()?,
                    );
                    scan.source = Arc::clone(&source);
                    Transformed::yes(LogicalPlan::TableScan(scan))
                }
                node => Transformed::no(node),
            })
        })?;
        Ok(plan.data)
    }
}
