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

//! Copies of plans whose exchanges share no state with the original's.

use super::exchange::Launched;
use super::{AdaptiveDatafusionExec, ExchangeExec, RangeRepartitionRouting};
use ballista_core::execution_plans::{CoalescePlan, SkewJoinPlan};
use ballista_core::serde::scheduler::PartitionLocation;
use datafusion::common::ColumnStatistics;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

/// State that exchanges and the adaptive root share through an `Arc`, which
/// a copy of the plan gets a copy of.
pub(super) trait Slot {
    fn copy(&self) -> Self;
}

impl Slot for AtomicI64 {
    fn copy(&self) -> Self {
        AtomicI64::new(self.load(Ordering::Relaxed))
    }
}

impl Slot for AtomicBool {
    fn copy(&self) -> Self {
        AtomicBool::new(self.load(Ordering::Relaxed))
    }
}

impl<T: Clone> Slot for Mutex<T> {
    fn copy(&self) -> Self {
        Mutex::new(self.lock().clone())
    }
}

impl<T: Clone> Slot for OnceLock<T> {
    fn copy(&self) -> Self {
        self.clone()
    }
}

/// The copies of slots of one type, by the slot they copy.
pub(super) struct SlotCopies<T>(HashMap<*const T, Arc<T>>);

impl<T> Default for SlotCopies<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T: Slot> SlotCopies<T> {
    /// The copy of `slot`, the same for every node that shares `slot`.
    pub(super) fn of(&mut self, slot: &Arc<T>) -> Arc<T> {
        Arc::clone(
            self.0
                .entry(Arc::as_ptr(slot))
                .or_insert_with(|| Arc::new(slot.as_ref().copy())),
        )
    }
}

/// Copies of the slots of the plans [`Self::detach`] copies. Nodes that share
/// a slot in the plans share its copy, so one `DetachedState` used for a plan
/// and the nodes a planner holds apart from it links them as the originals
/// are linked.
#[derive(Default)]
pub(crate) struct DetachedState {
    pub(super) stage_ids: SlotCopies<AtomicI64>,
    pub(super) final_flags: SlotCopies<AtomicBool>,
    pub(super) shuffle_partitions: SlotCopies<Mutex<Option<Vec<Vec<PartitionLocation>>>>>,
    pub(super) launched: SlotCopies<OnceLock<Launched>>,
    pub(super) column_statistics: SlotCopies<Mutex<Option<Vec<ColumnStatistics>>>>,
    pub(super) coalesce: SlotCopies<Mutex<Option<Arc<CoalescePlan>>>>,
    pub(super) skew_join: SlotCopies<Mutex<Option<Arc<SkewJoinPlan>>>>,
    pub(super) range_repartition_routing:
        SlotCopies<Mutex<Option<RangeRepartitionRouting>>>,
}

impl DetachedState {
    /// `plan` with every exchange and adaptive root replaced by one holding
    /// copies of its slots. A node above a replaced one is rebuilt over it
    /// with `with_new_children`, and the rest are shared. `RangeFilterExec`
    /// keeps its bounds in an `Arc<Mutex<..>>`. It sits above an exchange, so
    /// it is rebuilt, and `with_new_children` gives the rebuilt node a copy of
    /// the bounds.
    pub(crate) fn detach(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Arc::clone(plan)
            .transform_up(|node| {
                if let Some(exchange) = node.downcast_ref::<ExchangeExec>() {
                    Ok(Transformed::yes(Arc::new(exchange.detached(self))))
                } else if let Some(root) = node.downcast_ref::<AdaptiveDatafusionExec>() {
                    Ok(Transformed::yes(Arc::new(root.detached(self))))
                } else {
                    Ok(Transformed::no(node))
                }
            })
            .map(|transformed| transformed.data)
    }
}
