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

//! Job-success lifecycle tests for the adaptive execution graph.

use crate::api::dto_build::graph_to_job_response;
use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::aqe::SchedulerExtensions;
use crate::state::aqe::test::{mock_batch, mock_context};
use crate::state::execution_graph::{ExecutionGraph, ExecutionGraphBox};
use crate::state::execution_stage::ExecutionStage;
use crate::test_utils::{
    mock_completed_task, mock_executor, revive_graph_and_complete_next_stage,
};
use ballista_api_types::dto::PlanFormat;
use ballista_core::error::Result;
use ballista_core::serde::protobuf::{OperatorMetricsSet, job_status};
use ballista_core::utils::collect_plan_metrics;
use std::collections::{HashMap, HashSet};

/// Plans `sql` as an adaptive job and completes its stages one by one until
/// the job succeeds. While the job is running no stage may be reported as
/// intermediate, because the final stage is not known yet.
async fn run_to_success(sql: &str) -> Result<AdaptiveExecutionGraph> {
    let mut graph = plan_job(sql).await?;
    while !graph.is_successful() {
        assert!(graph.intermediate_stage_ids().is_empty());
        assert!(graph.final_stage_ids().is_empty());
        revive_graph_and_complete_next_stage(&mut graph)?;
    }
    assert!(matches!(
        graph.status().status.as_ref(),
        Some(job_status::Status::Successful(_))
    ));

    Ok(graph)
}

/// Plans `sql` over the mock table `t` as an adaptive job.
async fn plan_job(sql: &str) -> Result<AdaptiveExecutionGraph> {
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch()?)?;
    let logical_plan = ctx.sql(sql).await?.logical_plan().clone();

    AdaptiveExecutionGraph::try_new(
        "localhost:50050",
        &"job".into(),
        "",
        &ctx,
        &logical_plan,
        0,
        SchedulerExtensions::default(),
    )
    .await
}

/// After success, every stage except the one the job's output locations point
/// at is intermediate, so its shuffle data can be reclaimed right away.
fn assert_intermediate_excludes_only_final_stage(graph: &AdaptiveExecutionGraph) {
    let final_stage_ids: HashSet<usize> = graph
        .output_locations()
        .iter()
        .map(|location| location.partition_id.stage_id)
        .collect();
    assert_eq!(final_stage_ids.len(), 1);
    assert_eq!(graph.final_stage_ids(), final_stage_ids);

    let mut expected: Vec<u32> = graph
        .stages()
        .keys()
        .filter(|stage_id| !final_stage_ids.contains(stage_id))
        .map(|stage_id| *stage_id as u32)
        .collect();
    expected.sort_unstable();
    assert!(!expected.is_empty(), "expected a multi-stage job");

    let mut intermediate = graph.intermediate_stage_ids();
    intermediate.sort_unstable();
    assert_eq!(intermediate, expected);
}

/// The job response of an adaptive job keeps the plan the job was first
/// planned with next to the plan as last replanned, and counts the replans
/// (#2422).
#[tokio::test]
async fn job_response_reports_the_submitted_plan_and_replans() -> Result<()> {
    let mut graph = plan_job("select min(a), c from t group by c").await?;
    let mut finished_stages = 0;
    while !graph.is_successful() {
        revive_graph_and_complete_next_stage(&mut graph)?;
        finished_stages += 1;
    }
    let graph: ExecutionGraphBox = Box::new(graph);

    let job = graph_to_job_response(&graph, PlanFormat::Default);
    assert_eq!(job.adaptive, Some(true));
    // Every stage but the last is followed by a replan; the last ends the job.
    assert_eq!(job.replans, Some(finished_stages - 1));
    let exchange = "ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0";
    let submitted = job.submitted_physical_plan.unwrap();
    assert!(
        submitted.contains(&format!(
            "{exchange}, stage_id=pending, stage_resolved=false"
        )),
        "{submitted}"
    );
    let last = job.physical_plan.unwrap();
    assert!(
        last.contains(&format!("{exchange}, stage_id=0, stage_resolved=true")),
        "{last}"
    );
    Ok(())
}

#[tokio::test]
async fn aggregation_reports_non_final_stages_as_intermediate() -> Result<()> {
    let graph = run_to_success("select min(a), c from t group by c").await?;
    assert_intermediate_excludes_only_final_stage(&graph);
    Ok(())
}

#[tokio::test]
async fn nested_aggregation_reports_non_final_stages_as_intermediate() -> Result<()> {
    let graph = run_to_success(
        "select cnt, count(*) from (select c, count(*) as cnt from t group by c) \
         group by cnt",
    )
    .await?;
    assert_intermediate_excludes_only_final_stage(&graph);
    Ok(())
}

/// Tasks of one stage can run plans that report different numbers of operator
/// metrics: the scheduler restricts each task's copy of the stage plan to its
/// partitions, and that can swap a leaf without metrics (`EmptyExec` under a
/// `UnionExec`, say) for one with them. The metrics of such a task cannot be
/// merged with the stage's, but the task still succeeded. Its status must be
/// applied anyway, or the stage never completes and the job hangs.
#[tokio::test]
async fn tasks_reporting_different_metrics_counts_complete_the_job() -> Result<()> {
    let mut graph = plan_job("select min(a), c from t group by c").await?;
    let executor = mock_executor("executor-id1".to_string());
    let mut tasks_per_stage: HashMap<usize, usize> = HashMap::new();

    while !graph.is_successful() {
        graph.revive();
        let mut progressed = false;
        while let Some(task) = graph.pop_next_task(&executor.id)? {
            let stage_id = task.key.stage_id;
            let nth = tasks_per_stage.entry(stage_id).or_default();
            let mut status = mock_completed_task(task, &executor.id);
            // One operator metrics set for the stage's first task, two for the
            // next, and so on.
            status.metrics = vec![OperatorMetricsSet::default(); 1 + *nth % 2];
            *nth += 1;
            graph.update_task_status(&executor, vec![status], 1, 1)?;
            progressed = true;
        }
        assert!(progressed, "no task to run, but the job has not succeeded");
    }

    assert!(
        tasks_per_stage.values().any(|&n| n > 1),
        "expected a stage with more than one task: {tasks_per_stage:?}"
    );
    assert!(matches!(
        graph.status().status.as_ref(),
        Some(job_status::Status::Successful(_))
    ));
    Ok(())
}

/// The first task of a stage to report may be one whose restricted plan has a
/// different shape from the stage plan. Its metrics are skipped, and they must
/// not set the shape for the stage: every later task that matches the stage
/// plan still merges, so a finished stage has one metrics set per operator of
/// its plan.
#[tokio::test]
async fn mismatched_first_task_does_not_crowd_out_the_stage_metrics() -> Result<()> {
    let mut graph = plan_job("select min(a), c from t group by c").await?;
    let executor = mock_executor("executor-id1".to_string());
    let mut tasks_per_stage: HashMap<usize, usize> = HashMap::new();

    while !graph.is_successful() {
        graph.revive();
        let mut progressed = false;
        while let Some(task) = graph.pop_next_task(&executor.id)? {
            let stage_id = task.key.stage_id;
            let plan_metrics =
                collect_plan_metrics(graph.stages()[&stage_id].plan()).len();
            let nth = tasks_per_stage.entry(stage_id).or_default();
            let mut status = mock_completed_task(task, &executor.id);
            // The stage's first task reports one metrics set too many. The
            // rest report one per operator, like a task that ran the stage
            // plan as is.
            let reported = if *nth == 0 {
                plan_metrics + 1
            } else {
                plan_metrics
            };
            status.metrics = vec![OperatorMetricsSet::default(); reported];
            *nth += 1;
            graph.update_task_status(&executor, vec![status], 1, 1)?;
            progressed = true;
        }
        assert!(progressed, "no task to run, but the job has not succeeded");
    }

    assert!(
        tasks_per_stage.values().any(|&n| n > 1),
        "expected a stage with more than one task: {tasks_per_stage:?}"
    );
    for (stage_id, stage) in graph.stages() {
        let ExecutionStage::Successful(stage) = stage else {
            panic!("stage {stage_id} is {}", stage.variant_name());
        };
        let plan_metrics = collect_plan_metrics(stage.plan.as_ref()).len();
        if tasks_per_stage[stage_id] > 1 {
            assert_eq!(
                stage.stage_metrics.len(),
                plan_metrics,
                "stage {stage_id} lost the metrics of the tasks that matched its plan"
            );
        } else {
            // Its only task was the mismatched one, so it has no metrics.
            assert!(stage.stage_metrics.is_empty(), "stage {stage_id}");
        }
    }
    Ok(())
}
