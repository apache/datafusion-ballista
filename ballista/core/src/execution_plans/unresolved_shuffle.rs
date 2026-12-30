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

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};

use crate::execution_plans::CoalescePlan;

/// UnresolvedShuffleExec represents a dependency on the results of a ShuffleWriterExec node which hasn't computed yet.
///
/// An ExecutionPlan that contains an UnresolvedShuffleExec isn't ready for execution. The presence of this ExecutionPlan
/// is used as a signal so the scheduler knows it can't start computation until the dependent shuffle has completed.
#[derive(Debug, Clone)]
pub struct UnresolvedShuffleExec {
    /// The query stage ID which needs to be computed.
    pub stage_id: usize,

    /// The schema this node will have once it is replaced with a ShuffleReaderExec.
    pub schema: SchemaRef,

    /// The partition count this node will have once it is replaced with a ShuffleReaderExec.
    pub output_partition_count: usize,

    /// The number of shuffle output partitions on the upstream stage. For
    /// non-broadcast, non-coalesced readers this equals `output_partition_count`.
    /// For broadcast readers this is M (one logical output partition fans in
    /// all M upstream partition files). For coalesced readers this is M
    /// (= `coalesce.upstream_partition_count`).
    pub upstream_partition_count: usize,

    /// When true, the resolved `ShuffleReaderExec` reads *all* upstream
    /// partition files into its single output partition (broadcast pattern).
    pub broadcast: bool,

    /// Optional coalesce metadata. `None` means the unresolved placeholder will
    /// resolve to a non-coalesced ShuffleReaderExec (legacy behavior). When `Some`,
    /// the value is forwarded at resolution time so the resulting reader is
    /// constructed via `ShuffleReaderExec::try_new_coalesced`.
    pub coalesce: Option<CoalescePlan>,

    properties: Arc<PlanProperties>,
}

impl UnresolvedShuffleExec {
    /// Create a new UnresolvedShuffleExec for a standard one-to-one
    /// per-partition read.
    pub fn new(stage_id: usize, schema: SchemaRef, partitioning: Partitioning) -> Self {
        let partition_count = partitioning.partition_count();
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
            partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Self {
            stage_id,
            schema,
            output_partition_count: partition_count,
            upstream_partition_count: partition_count,
            broadcast: false,
            coalesce: None,
            properties,
        }
    }

    /// Create a broadcast UnresolvedShuffleExec. The resolved reader has
    /// one logical output partition that fans in all `upstream_partition_count`
    /// shuffle files from the upstream stage.
    pub fn new_broadcast(
        stage_id: usize,
        schema: SchemaRef,
        upstream_partition_count: usize,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Self {
            stage_id,
            schema,
            output_partition_count: 1,
            upstream_partition_count,
            broadcast: true,
            coalesce: None,
            properties,
        }
    }

    /// Create a new coalesce-aware UnresolvedShuffleExec.
    ///
    /// `partitioning` MUST already reflect the post-coalesce K (e.g. `Partitioning::Hash(keys, K)`)
    /// so `output_partition_count == K` matches `coalesce.groups.len()`. The forwarding
    /// to `ShuffleReaderExec::try_new_coalesced` happens at stage resolution time.
    pub fn new_coalesced(
        stage_id: usize,
        schema: SchemaRef,
        partitioning: Partitioning,
        coalesce: CoalescePlan,
    ) -> Self {
        debug_assert_eq!(
            partitioning.partition_count(),
            coalesce.groups.len(),
            "partitioning.partition_count() must equal coalesce.groups.len() (= K)",
        );
        let upstream_partition_count = coalesce.upstream_partition_count as usize;
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
            partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Self {
            stage_id,
            schema,
            output_partition_count: properties.partitioning.partition_count(),
            upstream_partition_count,
            broadcast: false,
            coalesce: Some(coalesce),
            properties,
        }
    }

    /// Advertise the ordering this node's data will have once it is replaced by
    /// a `ShuffleReaderExec`.
    ///
    /// Only a one-to-one read preserves the upstream partitioning, so a
    /// broadcast or coalesced node concatenates several sources per output
    /// partition and cannot claim any ordering; the request is ignored for
    /// them. Callers pass `None` when the producing stage did not guarantee an
    /// ordering (for example a repartitioning writer).
    pub fn with_output_ordering(mut self, ordering: Option<LexOrdering>) -> Self {
        let Some(ordering) = ordering else {
            return self;
        };
        if self.broadcast || self.coalesce.is_some() {
            return self;
        }
        self.properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new_with_orderings(
                self.schema.clone(),
                vec![ordering],
            ),
            self.properties.partitioning.clone(),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        self
    }
}

impl DisplayAs for UnresolvedShuffleExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                if self.broadcast {
                    write!(
                        f,
                        "UnresolvedShuffleExec: stage={}, broadcast=true, upstream_partitions: {}",
                        self.stage_id, self.upstream_partition_count,
                    )
                } else {
                    write!(
                        f,
                        "UnresolvedShuffleExec: stage={}, partitioning: {}",
                        self.stage_id,
                        self.properties().output_partitioning()
                    )?;
                    if let Some(c) = &self.coalesce {
                        write!(
                            f,
                            ", coalesce: {} of {}",
                            c.groups.len(),
                            c.upstream_partition_count,
                        )?;
                    }
                    Ok(())
                }
            }
            DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "partitioning={}",
                    self.properties().output_partitioning()
                )
            }
        }
    }
}

impl ExecutionPlan for UnresolvedShuffleExec {
    fn name(&self) -> &str {
        "UnresolvedShuffleExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    /// Owns no expressions — a placeholder replaced by a `ShuffleReaderExec`
    /// before execution.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Plan(
                "Ballista UnresolvedShuffleExec does not support children plans"
                    .to_owned(),
            ))
        }
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        Err(DataFusionError::Plan(
            "Ballista UnresolvedShuffleExec does not support execution".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution_plans::PartitionGroup;
    use crate::execution_plans::test_util::int32_schema;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};

    fn int32_ordering() -> LexOrdering {
        LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(Column::new(
            "a", 0,
        )))])
        .unwrap()
    }

    #[test]
    fn with_output_ordering_sets_ordering_on_one_to_one_node() {
        let ordering = int32_ordering();
        let exec = UnresolvedShuffleExec::new(
            1,
            int32_schema(),
            Partitioning::UnknownPartitioning(2),
        )
        .with_output_ordering(Some(ordering.clone()));
        assert_eq!(exec.properties().output_ordering(), Some(&ordering));
    }

    #[test]
    fn broadcast_and_coalesced_nodes_ignore_output_ordering() {
        let ordering = int32_ordering();
        let broadcast = UnresolvedShuffleExec::new_broadcast(1, int32_schema(), 2)
            .with_output_ordering(Some(ordering.clone()));
        assert_eq!(broadcast.properties().output_ordering(), None);

        let coalesce = CoalescePlan {
            upstream_partition_count: 2,
            groups: vec![
                PartitionGroup {
                    upstream_indices: vec![0],
                },
                PartitionGroup {
                    upstream_indices: vec![1],
                },
            ],
        };
        let coalesced = UnresolvedShuffleExec::new_coalesced(
            1,
            int32_schema(),
            Partitioning::UnknownPartitioning(2),
            coalesce,
        )
        .with_output_ordering(Some(ordering));
        assert_eq!(coalesced.properties().output_ordering(), None);
    }

    #[tokio::test]
    async fn test_unresolved_shuffle_exec_display_with_coalesce_renders_k_of_m() {
        let schema = int32_schema();
        let coalesce = CoalescePlan {
            upstream_partition_count: 8,
            groups: vec![
                PartitionGroup {
                    upstream_indices: vec![0, 1, 2],
                },
                PartitionGroup {
                    upstream_indices: vec![3, 4],
                },
                PartitionGroup {
                    upstream_indices: vec![5, 6, 7],
                },
            ],
        };
        let exec = UnresolvedShuffleExec::new_coalesced(
            1,
            schema,
            Partitioning::UnknownPartitioning(3),
            coalesce,
        );
        let s = format!(
            "{}",
            datafusion::physical_plan::displayable(&exec).indent(false)
        );
        assert!(
            s.contains(", coalesce: 3 of 8"),
            "expected ', coalesce: 3 of 8' annotation; got: {s}"
        );
    }

    #[test]
    fn display_includes_stage_id() {
        let schema = int32_schema();
        let exec =
            UnresolvedShuffleExec::new(3, schema, Partitioning::UnknownPartitioning(4));
        let s = format!(
            "{}",
            datafusion::physical_plan::displayable(&exec).indent(false)
        );
        assert!(
            s.contains("stage=3"),
            "expected stage id in display, got: {s}"
        );
    }
}
