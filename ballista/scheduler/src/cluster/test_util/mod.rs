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

use crate::cluster::{JobState, JobStateEvent};
use crate::scheduler_server::timestamp_millis;
use crate::state::execution_graph::ExecutionGraphBox;
use crate::state::task_manager::JobOverview;
use crate::test_utils::{await_condition, drain_tasks};
use ballista_core::JobId;
use ballista_core::error::Result;
use ballista_core::serde::protobuf::job_status::Status;
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// Test harness for verifying job state transitions.
pub struct JobStateTest<S: JobState> {
    state: Arc<S>,
    events: Arc<RwLock<Vec<JobStateEvent>>>,
}

impl<S: JobState> JobStateTest<S> {
    /// Creates a new job state test harness that listens for state events.
    pub async fn new(state: S) -> Result<Self> {
        let events = Arc::new(RwLock::new(vec![]));

        let mut event_stream = state.job_state_events().await?;
        let events_clone = events.clone();
        tokio::spawn(async move {
            while let Some(event) = event_stream.next().await {
                let mut guard = events_clone.write().await;

                guard.push(event);
            }
        });

        Ok(Self {
            state: Arc::new(state),
            events,
        })
    }

    /// Queues a job with the given ID.
    pub fn queue_job(self, job_id: &JobId) -> Result<Self> {
        self.state.accept_job(job_id, "", timestamp_millis())?;
        Ok(self)
    }

    /// Marks a job as failed during planning.
    pub async fn fail_planning(self, job_id: &JobId) -> Result<Self> {
        self.state
            .fail_unscheduled_job(job_id, "failed planning".to_string())
            .await?;
        Ok(self)
    }

    /// Asserts the job is in queued status.
    pub async fn assert_queued(self, job_id: &JobId) -> Result<Self> {
        self.assert_status(job_id, "queued", |s| matches!(s, Status::Queued(_)))
            .await
    }

    /// Asserts the job is in running status.
    pub async fn assert_job_running(self, job_id: &JobId) -> Result<Self> {
        self.assert_status(job_id, "running", |s| matches!(s, Status::Running(_)))
            .await
    }

    /// Asserts the job is in failed status.
    pub async fn assert_job_failed(self, job_id: &JobId) -> Result<Self> {
        self.assert_status(job_id, "failed", |s| matches!(s, Status::Failed(_)))
            .await
    }

    /// Asserts the job completed successfully.
    pub async fn assert_job_successful(self, job_id: &JobId) -> Result<Self> {
        self.assert_status(job_id, "successful", |s| matches!(s, Status::Successful(_)))
            .await
    }

    async fn assert_status(
        self,
        job_id: &JobId,
        expected: &str,
        is_expected: impl Fn(&Status) -> bool,
    ) -> Result<Self> {
        let status = self.state.get_job_status(job_id).await?;
        let status =
            status.unwrap_or_else(|| panic!("Job status not found for {job_id}"));

        assert!(
            status.job_id.as_str() == job_id.as_str()
                && status.status.as_ref().is_some_and(is_expected),
            "Expected {expected} status but found {status:?}"
        );

        Ok(self)
    }

    /// Submits a job with the given execution graph.
    pub async fn submit_job(self, graph: &ExecutionGraphBox) -> Result<Self> {
        self.state
            .submit_job(graph.job_id().to_owned(), graph, None)
            .await?;
        Ok(self)
    }

    /// Updates the job with the given execution graph.
    pub async fn update_job(self, graph: &ExecutionGraphBox) -> Result<Self> {
        self.state.save_job(graph.job_id(), graph).await?;
        Ok(self)
    }

    /// Asserts that a specific event was received.
    pub async fn assert_event(self, event: JobStateEvent) -> Result<Self> {
        let events = self.events.clone();
        let found = await_condition(Duration::from_millis(50), 10, || async {
            let guard = events.read().await;

            Ok(guard.iter().any(|ev| ev == &event))
        })
        .await?;

        assert!(found, "Expected event {:?}", event);

        Ok(self)
    }
}

/// Tests the complete job lifecycle from queued to successful.
pub async fn test_job_lifecycle<S: JobState>(
    state: S,
    mut graph: ExecutionGraphBox,
) -> Result<()> {
    let test = JobStateTest::new(state).await?;

    let job_id = graph.job_id().to_owned();

    let test = test
        .queue_job(&job_id)?
        .assert_queued(&job_id)
        .await?
        .submit_job(&graph)
        .await?
        .assert_job_running(&job_id)
        .await?;

    drain_tasks(graph.as_mut())?;
    graph.succeed_job()?;

    let test = test
        .update_job(&graph)
        .await?
        .assert_job_successful(&job_id)
        .await?;

    // A finished job's overview must match the overview of a copy of its graph.
    let state = &test.state;
    let copy = state.get_execution_graph(&job_id).await?.expect("a graph");
    let overview = state.get_job_overview(&job_id).await?.expect("an overview");
    assert_eq!(overview, JobOverview::from(&copy));
    assert_eq!(overview.num_stages, graph.stage_count());
    assert_eq!(overview.completed_stages, graph.stage_count());

    Ok(())
}

/// Tests failure of the job `job_id` during the planning phase.
pub async fn test_job_planning_failure<S: JobState>(
    state: S,
    job_id: &JobId,
) -> Result<()> {
    let test = JobStateTest::new(state).await?;

    test.queue_job(job_id)?
        .fail_planning(job_id)
        .await?
        .assert_job_failed(job_id)
        .await?;

    Ok(())
}
