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

//! REST response DTOs shared by the live scheduler API handlers and the history
//! server, so both serialize byte-identical JSON.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Summary of one job, served by `GET /api/jobs` and `GET /api/job/{job_id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct JobResponse {
    /// A `String` rather than `ballista_core::JobId` so this crate stays a
    /// serde-only leaf. `JobId` is `#[serde(transparent)]` over `String`, so
    /// the serialized JSON is unchanged.
    pub job_id: String,
    /// Human-readable job name.
    pub job_name: String,
    /// Verbose status, including the completion or failure detail.
    pub job_status: String,
    /// Plain status word: `Queued`, `Running`, `Completed`, `Failed`, or `Invalid`.
    pub status: String,
    /// Total number of stages in the job.
    pub num_stages: usize,
    /// Number of stages that finished successfully.
    pub completed_stages: usize,
    /// Progress as a percentage of completed stages.
    pub percent_complete: u8,
    /// Timestamp when the job started.
    pub start_time: u64,
    /// Timestamp when the job ended (0 if still running).
    pub end_time: u64,
    /// Rendered logical plan. Absent in the job list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_plan: Option<String>,
    /// Rendered physical plan. Absent in the job list. For an adaptive job
    /// this is the plan as last replanned; the `stage_plan` of each
    /// [`QueryStageSummary`] records what that stage actually ran.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub physical_plan: Option<String>,
    /// Rendered stage DAG. Absent in the job list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_plan: Option<String>,
    /// Physical plan the job was first planned with, before any adaptive
    /// replan, rendered as when it was planned (indented, whatever the
    /// requested plan format). Absent in the job list and for a job that is
    /// not adaptive.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submitted_physical_plan: Option<String>,
    /// Whether the job ran under the adaptive planner. Absent in the job list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adaptive: Option<bool>,
    /// Number of adaptive replan passes after the first plan, whether or not
    /// they changed it; 0 for a job that is not adaptive. Absent in the job
    /// list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replans: Option<u32>,
}

/// Terminal or in-flight state of a single task.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub enum TaskStatus {
    /// Task is currently executing.
    Running,
    /// Task completed successfully.
    Successful,
    /// Task failed, with the classified reason and the underlying error.
    Failed {
        /// Failure category, e.g. `ExecutionError` or `FetchPartitionError`.
        reason: String,
        /// Underlying error message.
        error: String,
    },
}

/// Per-task detail within a stage.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct TaskSummary {
    /// task id
    pub id: usize,
    /// Task status
    pub status: TaskStatus,
    /// Global partition ids covered by this task. For a single-partition
    /// task this is a one-element list — JSON-compatible with the old
    /// scalar `partition_id` for callers that read `partition_id[0]`, and
    /// honestly plural for multi-partition tasks.
    pub partition_id: Vec<u32>,
    /// Scheduler schedule time
    pub scheduled_time: u64,
    /// Scheduler launch time (ms since epoch)
    pub launch_time: u64,
    /// The time the Executor start to run the task (ms since epoch)
    pub start_exec_time: u64,
    /// The time the Executor finish the task (ms since epoch)
    pub end_exec_time: u64,
    /// total execution time (ms)
    pub exec_duration: u64,
    /// Scheduler side finish time (ms since epoch)
    pub finish_time: u64,
    /// Rows the task read: rows produced by the stage plan's leaf operators
    /// (shuffle readers, data sources) for the task's partitions.
    pub input_rows: usize,
    /// Rows the task wrote: rows produced by the stage's shuffle writer for
    /// the task's partitions.
    pub output_rows: usize,
}

/// Five-number summary over a stage's tasks, used to spot skew.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Percentiles {
    /// Smallest observed value.
    pub min: u64,
    /// 25th percentile.
    pub p25: u64,
    /// 50th percentile.
    pub median: u64,
    /// 75th percentile.
    pub p75: u64,
    /// Largest observed value.
    pub max: u64,
}

/// Summary of one query stage, served by `GET /api/job/{job_id}/stages`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct QueryStageSummary {
    /// Stage id, as a string.
    pub stage_id: String,
    /// Stage state, e.g. `Running`, `Successful`, `Failed`.
    pub stage_status: String,
    /// Rows read by the stage, summed across tasks: rows produced by the
    /// stage plan's leaf operators (shuffle readers, data sources).
    pub input_rows: usize,
    /// Rows written by the stage, summed across tasks: rows produced by the
    /// stage's shuffle writer.
    pub output_rows: usize,
    /// Formatted wall time across the stage's tasks, if any have started.
    pub elapsed_compute: Option<String>,
    /// Rendered plan for this stage, in the requested [`PlanFormat`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_plan: Option<String>,
    /// Distribution of per-task execution time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_duration_percentiles: Option<Percentiles>,
    /// Distribution of per-task input row counts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_input_percentiles: Option<Percentiles>,
    /// One entry per task. Always `Some` today; the `Option` predates
    /// multi-partition tasks, when this list was indexed by partition and
    /// could be sparse.
    pub tasks: Vec<Option<TaskSummary>>,
}

/// Response body for `GET /api/job/{job_id}/stages`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct QueryStagesResponse {
    /// One summary per stage, in stage order.
    pub stages: Vec<QueryStageSummary>,
}

/// How a plan should be rendered. Parsed from the `?plan_format=` query
/// parameter, and part of the REST contract, so it lives alongside the
/// response types rather than with the HTTP handlers.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlanFormat {
    /// `?plan_format=default` => plain indent, no metrics
    #[default]
    Default,
    /// `?plan_format=tree` => tree render, no metrics
    Tree,
    /// `?plan_format=metrics` => indent with aggregated metrics
    Metrics,
}

/// Session config for one job, as flat key/value pairs. Served by
/// `GET /api/job/{job_id}/config`.
///
/// A `BTreeMap` so key order is deterministic: the same job must serialize
/// identically whether it is served live or replayed from a stored log.
pub type JobConfig = BTreeMap<String, String>;

#[cfg(all(test, feature = "utoipa"))]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use utoipa::ToSchema;

    fn get_schema_property_names<T: ToSchema>() -> BTreeSet<String> {
        let schema_ref = T::schema();
        match schema_ref {
            utoipa::openapi::RefOr::T(utoipa::openapi::Schema::Object(obj)) => {
                obj.properties.keys().cloned().collect()
            }
            _ => panic!("Expected Object schema"),
        }
    }

    fn get_json_property_names<T: Serialize>(value: &T) -> BTreeSet<String> {
        let json = serde_json::to_value(value).expect("serialize to value");
        match json {
            serde_json::Value::Object(map) => map.keys().cloned().collect(),
            _ => panic!("Expected JSON Object"),
        }
    }

    #[test]
    fn test_dto_schemas() {
        assert_eq!(JobResponse::name(), "JobResponse");
        assert_eq!(TaskStatus::name(), "TaskStatus");
        assert_eq!(TaskSummary::name(), "TaskSummary");
        assert_eq!(Percentiles::name(), "Percentiles");
        assert_eq!(QueryStageSummary::name(), "QueryStageSummary");
        assert_eq!(QueryStagesResponse::name(), "QueryStagesResponse");
        assert_eq!(PlanFormat::name(), "PlanFormat");

        let task_summary = TaskSummary {
            id: 1,
            status: TaskStatus::Running,
            partition_id: vec![0],
            scheduled_time: 100,
            launch_time: 100,
            start_exec_time: 100,
            end_exec_time: 200,
            exec_duration: 100,
            finish_time: 200,
            input_rows: 10,
            output_rows: 10,
        };
        assert_eq!(
            get_schema_property_names::<TaskSummary>(),
            get_json_property_names(&task_summary)
        );

        let percentiles = Percentiles {
            min: 1,
            p25: 2,
            median: 3,
            p75: 4,
            max: 5,
        };
        assert_eq!(
            get_schema_property_names::<Percentiles>(),
            get_json_property_names(&percentiles)
        );

        let job = JobResponse {
            job_id: "j".into(),
            job_name: "q".into(),
            job_status: "Completed".into(),
            status: "Completed".into(),
            num_stages: 1,
            completed_stages: 1,
            percent_complete: 100,
            start_time: 1,
            end_time: 2,
            logical_plan: Some("Projection".into()),
            physical_plan: Some("ProjectionExec".into()),
            stage_plan: Some("stage".into()),
            submitted_physical_plan: Some("ProjectionExec".into()),
            adaptive: Some(true),
            replans: Some(1),
        };
        assert_eq!(
            get_schema_property_names::<JobResponse>(),
            get_json_property_names(&job)
        );

        let query_stages = QueryStagesResponse { stages: vec![] };
        assert_eq!(
            get_schema_property_names::<QueryStagesResponse>(),
            get_json_property_names(&query_stages)
        );
    }
}
