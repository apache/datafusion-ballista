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

//! Recovery of an adaptive job that loses an executor, and with it the output
//! of stages that had already finished.

use crate::cache::{CACHE_DATA_LOST, EXTERNAL_STAGE_ID_BASE};
use crate::scheduler_server::event::QueryStageSchedulerEvent;
use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::aqe::SchedulerExtensions;
use crate::state::aqe::test::{
    coalesce_config, coalesce_context, mock_batch, mock_context,
    register_partitioned_table,
};
use crate::state::execution_graph::{ExecutionGraph, StageOutput, TaskDescription};
use crate::state::execution_stage::ExecutionStage;
use crate::test_utils::{
    drain_tasks_with_executor, execution_failure, fetch_partition_failure,
    mock_completed_task, mock_executor, mock_failed_task,
};
use ballista_core::error::Result;
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::protobuf::{
    ShuffleWritePartition, TaskStatus, job_status, task_status,
};
use datafusion::prelude::SessionContext;
use rstest::rstest;

/// A map stage 0 and a reduce stage 1.
const AGGREGATION: &str = "select c, sum(a) from t group by c";
/// Stages 0 and 1 both feed stage 2.
const UNION_OF_AGGREGATIONS: &str = "select c, sum(a) from t group by c \
    union all select b, sum(a) from t group by b";
/// Stage 0 feeds stage 1 and stage 2, which feed stage 3.
const TWO_READERS: &str = "with v as (select c, sum(a) as s from t group by c) \
    select s, count(*) from v group by s union all select -s, count(*) from v group by -s";
/// Stage 0 feeds both sides of the union in stage 1.
const UNION_OF_SHARED_AGGREGATION: &str = "with v as (select c, sum(a) as s from t group by c) \
    select c, s from v union all select c, s from v";
/// Stage 0 feeds stage 1, which feeds stage 2.
const TWO_AGGREGATIONS: &str = "select s, count(*) from \
    (select c, sum(a) as s from t group by c) group by s";

async fn graph(ctx: &SessionContext, sql: &str) -> AdaptiveExecutionGraph {
    let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
    AdaptiveExecutionGraph::try_new(
        "localhost:50050",
        &"job".into(),
        "",
        ctx,
        &plan,
        0,
        SchedulerExtensions::default(),
    )
    .await
    .unwrap()
}

/// Plans `sql` over a table of one partition. Every other stage of it has two
/// tasks.
async fn small_graph(sql: &str) -> AdaptiveExecutionGraph {
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch().unwrap()).unwrap();
    graph(&ctx, sql).await
}

/// Starts the next task on `executor`.
fn start(graph: &mut AdaptiveExecutionGraph, executor: &str) -> TaskDescription {
    graph.pop_next_task(executor).unwrap().expect("a task")
}

/// Reports `status` from `executor`.
fn report(
    graph: &mut AdaptiveExecutionGraph,
    executor: &str,
    status: Vec<TaskStatus>,
) -> Vec<QueryStageSchedulerEvent> {
    graph
        .update_task_status(&mock_executor(executor.to_string()), status, 4, 4)
        .unwrap()
}

/// What `task` reports from `executor` when it is done, with `change` made to
/// each partition it wrote.
fn completed_with(
    task: TaskDescription,
    executor: &str,
    change: impl Fn(&mut ShuffleWritePartition),
) -> TaskStatus {
    let mut status = mock_completed_task(task, executor);
    let Some(task_status::Status::Successful(task)) = &mut status.status else {
        unreachable!()
    };
    task.partitions.iter_mut().for_each(change);
    status
}

/// Runs the next task on `executor`, and returns its stage.
fn run(graph: &mut AdaptiveExecutionGraph, executor: &str) -> usize {
    let task = start(graph, executor);
    let stage_id = task.key.stage_id;
    report(graph, executor, vec![mock_completed_task(task, executor)]);
    stage_id
}

/// Runs everything left of the job on `executor`, and returns the stage of
/// each task.
fn finish(graph: &mut dyn ExecutionGraph, executor: &str) -> Vec<usize> {
    let tasks =
        drain_tasks_with_executor(graph, &mock_executor(executor.to_string())).unwrap();
    assert!(graph.is_successful(), "{:?}", graph.status());
    tasks.into_iter().map(|(stage_id, _)| stage_id).collect()
}

/// Reports that `task`, on `executor`, could not fetch the output of stage
/// `input` from `lost`.
fn fail_to_fetch(
    graph: &mut AdaptiveExecutionGraph,
    executor: &str,
    task: TaskDescription,
    input: u32,
    lost: &str,
) -> Vec<QueryStageSchedulerEvent> {
    let failure = mock_failed_task(task, fetch_partition_failure(lost, input, 0));
    report(graph, executor, vec![failure])
}

/// Loses "a" after stage 0 ran on `stage_0` and the tasks of stage 1 ran on
/// `stage_1`, while stage 2 runs. `rerun` is the stages of the tasks that run
/// then.
#[rstest]
#[case::a_stage_no_one_reads_any_more("a", ["b", "b"], &[2, 2])]
#[case::part_of_a_stage("b", ["a", "b"], &[1, 2, 2])]
#[case::a_whole_stage("b", ["a", "a"], &[1, 1, 2, 2])]
#[case::a_stage_and_its_input("a", ["a", "a"], &[0, 1, 1, 2, 2])]
// What stage 1 has left goes too, as the static graph has it.
#[case::part_of_a_stage_and_its_input("a", ["a", "b"], &[0, 1, 1, 2, 2])]
#[tokio::test]
async fn lost_output_that_is_still_needed_is_rerun(
    #[case] stage_0: &str,
    #[case] stage_1: [&str; 2],
    #[case] rerun: &[usize],
) -> Result<()> {
    let mut graph = small_graph(TWO_AGGREGATIONS).await;
    assert_eq!(run(&mut graph, stage_0), 0);
    for executor in stage_1 {
        assert_eq!(run(&mut graph, executor), 1);
    }
    assert_eq!(start(&mut graph, "a").key.stage_id, 2);

    graph.reset_stages_on_lost_executor("a")?;

    assert_eq!(finish(&mut graph, "b"), rerun);
    Ok(())
}

#[tokio::test]
async fn only_the_tasks_running_on_a_lost_executor_run_again() -> Result<()> {
    let mut graph = small_graph(AGGREGATION).await;
    run(&mut graph, "b");
    start(&mut graph, "a");
    let other = start(&mut graph, "b");

    let (reset, cancel) = graph.reset_stages_on_lost_executor("a")?;

    assert_eq!(reset, [1].into());
    assert!(cancel.is_empty(), "{cancel:?}");
    assert_eq!(graph.available_tasks(), 1);
    report(&mut graph, "b", vec![mock_completed_task(other, "b")]);
    assert_eq!(finish(&mut graph, "b"), [1]);
    Ok(())
}

// The stage that reads it is only planned once stage 1 is done too, so until
// then only the planner knows that the output is needed.
#[tokio::test]
async fn lost_output_that_no_stage_reads_yet_is_rerun() -> Result<()> {
    let mut graph = small_graph(UNION_OF_AGGREGATIONS).await;
    run(&mut graph, "a");
    assert_eq!(graph.running_stages(), [1]);

    let (reset, _) = graph.reset_stages_on_lost_executor("a")?;

    assert_eq!(reset, [0].into());
    assert_eq!(finish(&mut graph, "b")[..2], [0, 1]);
    Ok(())
}

#[tokio::test]
async fn a_stage_that_wrote_nothing_on_a_lost_executor_is_not_rerun() -> Result<()> {
    let ctx = mock_context();
    register_partitioned_table(&ctx, "t", 2)?;
    let mut graph = graph(&ctx, AGGREGATION).await;
    let task = start(&mut graph, "a");
    let mut done = mock_completed_task(task, "a");
    let Some(task_status::Status::Successful(task)) = &mut done.status else {
        unreachable!()
    };
    task.partitions.clear();
    report(&mut graph, "a", vec![done]);
    assert_eq!(run(&mut graph, "b"), 0);

    let (reset, _) = graph.reset_stages_on_lost_executor("a")?;

    assert!(reset.is_empty(), "{reset:?}");
    assert_eq!(finish(&mut graph, "b"), [1, 1]);
    Ok(())
}

/// Nothing reads the output of stage 0 any more when it is lost, one executor
/// after the other. It has to be there again before stage 1 can rerun.
#[rstest]
#[tokio::test]
async fn output_lost_earlier_is_rerun_when_it_is_needed(
    #[values(true, false)] heartbeat: bool,
) -> Result<()> {
    let ctx = mock_context();
    register_partitioned_table(&ctx, "t", 2)?;
    let mut graph = graph(&ctx, TWO_AGGREGATIONS).await;
    assert_eq!([run(&mut graph, "a"), run(&mut graph, "b")], [0, 0]);
    assert_eq!([run(&mut graph, "c"), run(&mut graph, "c")], [1, 1]);
    let reader = start(&mut graph, "d");
    for executor in ["a", "b"] {
        let (reset, _) = graph.reset_stages_on_lost_executor(executor)?;
        assert!(reset.is_empty(), "{reset:?}");
    }

    if heartbeat {
        let (reset, _) = graph.reset_stages_on_lost_executor("c")?;
        assert_eq!(reset, [0, 1, 2].into());
    } else {
        fail_to_fetch(&mut graph, "d", reader, 1, "c");
    }

    assert_eq!(finish(&mut graph, "d"), [0, 0, 1, 1, 2, 2]);
    Ok(())
}

#[tokio::test]
async fn a_second_loss_during_recovery_is_recovered_from() -> Result<()> {
    let mut graph = small_graph(TWO_AGGREGATIONS).await;
    for _ in 0..3 {
        run(&mut graph, "a");
    }
    start(&mut graph, "b");

    graph.reset_stages_on_lost_executor("a")?;
    assert_eq!([run(&mut graph, "b"), run(&mut graph, "b")], [0, 1]);
    graph.reset_stages_on_lost_executor("b")?;

    assert_eq!(finish(&mut graph, "c"), [0, 1, 1, 2, 2]);
    Ok(())
}

#[tokio::test]
async fn a_shared_stage_is_rerun_once() -> Result<()> {
    let undisturbed = finish(&mut small_graph(UNION_OF_SHARED_AGGREGATION).await, "b");
    let mut graph = small_graph(UNION_OF_SHARED_AGGREGATION).await;
    run(&mut graph, "a");
    start(&mut graph, "b");

    graph.reset_stages_on_lost_executor("a")?;

    assert_eq!(finish(&mut graph, "b"), undisturbed);
    assert_eq!(undisturbed, [0, 1, 1]);
    Ok(())
}

// The other side of its join turns out to be empty.
#[tokio::test]
async fn a_replan_drops_a_stage_that_waits_for_a_rerun() -> Result<()> {
    // Stages 2 and 3 read stage 0. Stage 3 and stage 1 feed the join.
    let sql = "with v as (select c, sum(a) as s from t group by c) \
        select s, count(*) from v group by s union all \
        select v.s, w.n from v join \
            (select b, count(*) as n from t group by b) w on v.s = w.n";
    let mut graph = small_graph(sql).await;
    assert_eq!(run(&mut graph, "a"), 0);
    let empty_side = start(&mut graph, "b");
    assert_eq!([run(&mut graph, "b"), run(&mut graph, "b")], [2, 2]);
    assert_eq!(start(&mut graph, "c").key.stage_id, 3);

    let (reset, _) = graph.reset_stages_on_lost_executor("a")?;
    assert_eq!(reset, [0, 3].into());
    let empty = completed_with(empty_side, "b", |partition| partition.num_rows = 0);
    report(&mut graph, "b", vec![empty]);

    assert_eq!(graph.retired_stages, [0, 3].into());

    // Stage 2 has to rerun, and with it what stage 0 did.
    graph.reset_stages_on_lost_executor("b")?;

    assert_eq!(finish(&mut graph, "c")[..3], [5, 2, 2]);
    Ok(())
}

#[tokio::test]
async fn a_finished_job_does_not_rerun_lost_output() -> Result<()> {
    let mut graph = small_graph(AGGREGATION).await;
    finish(&mut graph, "a");

    let (reset, _) = graph.reset_stages_on_lost_executor("a")?;

    assert!(reset.is_empty(), "{reset:?}");
    assert!(graph.is_successful());
    Ok(())
}

#[tokio::test]
async fn output_that_cannot_be_fetched_is_rerun() {
    let mut graph = small_graph(TWO_READERS).await;
    run(&mut graph, "a");
    let failing = start(&mut graph, "b");
    let mut running = [(); 3].map(|_| start(&mut graph, "c").key);

    let events = fail_to_fetch(&mut graph, "b", failing, 0, "a");

    // The other tasks, of both stages, read the same output, so they can only
    // fail too.
    let [QueryStageSchedulerEvent::CancelTasks(cancelled)] = &events[..] else {
        panic!("{events:?}");
    };
    let mut cancelled: Vec<_> = cancelled
        .iter()
        .map(|task| (task.stage_id, task.task_id))
        .collect();
    cancelled.sort();
    running.sort_by_key(|task| task.stage_id);
    assert_eq!(cancelled, running.map(|task| (task.stage_id, task.task_id)));
    assert_eq!(finish(&mut graph, "b")[..5], [0, 1, 1, 2, 2]);
}

// An executor that has lost one output has most likely lost them all, and the
// stage would only fail again for each of them.
#[tokio::test]
async fn a_fetch_failure_reruns_all_that_a_stage_reads_from_the_executor() {
    let mut graph = small_graph(UNION_OF_AGGREGATIONS).await;
    assert_eq!([run(&mut graph, "a"), run(&mut graph, "a")], [0, 1]);
    let failing = start(&mut graph, "b");
    assert_eq!(failing.key.stage_id, 2);

    fail_to_fetch(&mut graph, "b", failing, 1, "a");

    assert_eq!(finish(&mut graph, "b"), [0, 1, 2, 2]);
}

// There is nothing to rerun, but the stage still has to run again.
#[tokio::test]
async fn a_failure_to_fetch_what_is_not_lost_starts_the_stage_over() {
    let mut graph = small_graph(AGGREGATION).await;
    run(&mut graph, "a");
    let failing = start(&mut graph, "b");

    fail_to_fetch(&mut graph, "b", failing, 0, "elsewhere");

    assert_eq!(graph.failed_stage_attempts[&1], [0].into());
    assert_eq!(finish(&mut graph, "b"), [1, 1]);
}

/// A graph whose stage 0 ran on "a", "b" and "c", and whose stage 1 has a task
/// running on "d" for each entry returned.
async fn five_readers_of_three_executors()
-> (AdaptiveExecutionGraph, [TaskDescription; 5]) {
    let config = mock_context().copied_config().with_target_partitions(5);
    let ctx = SessionContext::new_with_config(config);
    register_partitioned_table(&ctx, "t", 3).unwrap();
    let mut graph = graph(&ctx, AGGREGATION).await;
    for executor in ["a", "b", "c"] {
        assert_eq!(run(&mut graph, executor), 0);
    }
    let readers = std::array::from_fn(|_| start(&mut graph, "d"));
    (graph, readers)
}

// The tasks of one attempt fail one by one. What each could not fetch is rerun
// together, and the attempt counts once towards the limit.
#[tokio::test]
async fn late_fetch_failures_add_to_what_is_rerun() {
    let (mut graph, readers) = five_readers_of_three_executors().await;
    let [first, same_loss, other_loss, success, very_late] = readers;

    fail_to_fetch(&mut graph, "d", first, 0, "a");
    assert_eq!(graph.available_tasks(), 1);
    fail_to_fetch(&mut graph, "d", same_loss, 0, "a");
    assert_eq!(graph.available_tasks(), 1, "it is being rerun already");
    // "b" has lost what it wrote, not the task it runs.
    let rerun = start(&mut graph, "b");
    fail_to_fetch(&mut graph, "d", other_loss, 0, "b");
    assert_eq!(graph.available_tasks(), 1);
    report(&mut graph, "d", vec![mock_completed_task(success, "d")]);
    report(&mut graph, "b", vec![mock_completed_task(rerun, "b")]);
    assert_eq!(run(&mut graph, "d"), 0);

    // The next attempt runs, and finds out itself if "c" is lost too.
    let next = start(&mut graph, "d");
    fail_to_fetch(&mut graph, "d", very_late.clone(), 0, "c");
    assert_eq!(graph.running_stages(), [1]);
    assert_eq!(graph.failed_stage_attempts[&1], [0].into());
    // Once it does, the first attempt can't tell what the third will miss.
    fail_to_fetch(&mut graph, "d", next, 0, "c");
    fail_to_fetch(&mut graph, "d", very_late, 0, "b");
    assert_eq!(graph.available_tasks(), 1);
    assert_eq!(graph.failed_stage_attempts[&1], [0, 1].into());

    assert_eq!(finish(&mut graph, "d"), [0, 1, 1, 1, 1, 1]);
    assert!(graph.failed_stage_attempts.is_empty());
}

// Without the late failure, the last task would finish stage 0 and launch
// stage 1 on output that is lost.
#[tokio::test]
async fn a_late_fetch_failure_comes_before_the_end_of_the_rerun() {
    let (mut graph, [first, late, ..]) = five_readers_of_three_executors().await;
    fail_to_fetch(&mut graph, "d", first, 0, "a");
    let last = start(&mut graph, "d");

    let late = mock_failed_task(late, fetch_partition_failure("b", 0, 0));
    report(&mut graph, "d", vec![mock_completed_task(last, "d"), late]);

    assert_eq!(finish(&mut graph, "d"), [0, 1, 1, 1, 1, 1]);
}

// What it wrote since is not what the first attempt missed.
#[tokio::test]
async fn an_executor_may_return_under_its_id() -> Result<()> {
    let (mut graph, [late, ..]) = five_readers_of_three_executors().await;
    for executor in ["a", "b"] {
        graph.reset_stages_on_lost_executor(executor)?;
    }
    assert_eq!(run(&mut graph, "a"), 0);

    fail_to_fetch(&mut graph, "d", late, 0, "a");

    assert_eq!(finish(&mut graph, "d"), [0, 1, 1, 1, 1, 1]);
    Ok(())
}

// Stage 3 still waits for stage 1 then.
#[tokio::test]
async fn a_late_fetch_failure_does_not_rerun_what_has_been_rerun() -> Result<()> {
    // Stage 2 reads stage 0. Stage 3 reads both stage 0 and stage 1.
    let sql = "with v as (select c, sum(a) as s from t group by c) \
        select s, count(*) from v group by s union all \
        select -s, count(*) from (select s from v union all \
            select sum(a) as s from t group by b) group by -s";
    let mut graph = small_graph(sql).await;
    let [stage_0, stage_1] = [start(&mut graph, "a"), start(&mut graph, "c")];
    assert_eq!([stage_0.key.stage_id, stage_1.key.stage_id], [0, 1]);
    report(&mut graph, "a", vec![mock_completed_task(stage_0, "a")]);
    report(&mut graph, "c", vec![mock_completed_task(stage_1, "c")]);
    graph.revive();
    let mut readers = vec![];
    while graph.available_tasks() > 0 {
        readers.push(start(&mut graph, "d"));
    }
    let [first, late] = [2, 3].map(|stage_id| {
        let of_stage = |task: &TaskDescription| task.key.stage_id == stage_id;
        readers.swap_remove(readers.iter().position(of_stage).unwrap())
    });

    fail_to_fetch(&mut graph, "d", first, 0, "a");
    let rerun = start(&mut graph, "d");
    assert_eq!(rerun.key.stage_id, 0);
    graph.reset_stages_on_lost_executor("c")?;
    report(&mut graph, "d", vec![mock_completed_task(rerun, "d")]);
    fail_to_fetch(&mut graph, "d", late, 0, "a");

    assert!(!finish(&mut graph, "d").contains(&0));
    Ok(())
}

#[tokio::test]
async fn a_late_execution_error_fails_the_job() {
    let (mut graph, [first, late, ..]) = five_readers_of_three_executors().await;
    fail_to_fetch(&mut graph, "d", first, 0, "a");

    let late = mock_failed_task(late, execution_failure("divided by zero"));
    let events = report(&mut graph, "d", vec![late]);

    assert!(
        matches!(&events[..], [QueryStageSchedulerEvent::JobRunningFailed {
            fail_message, ..
        }] if fail_message.contains("stage 1 failed: divided by zero")),
        "{events:?}"
    );
}

/// Each time, a task of stage 1 takes down the executor that ran stage 0. It
/// may read what stage 0 wrote there, or nothing at all.
#[rstest]
#[case::its_input_is_lost_too(AGGREGATION, "Stage 1 has failed 4 times")]
#[case::other_output_is_lost(UNION_OF_AGGREGATIONS, "in Stage 1 failed 4 times")]
#[tokio::test]
async fn a_task_that_keeps_losing_its_executor_fails_the_job(
    #[case] sql: &str,
    #[case] expected: &str,
) {
    let mut graph = small_graph(sql).await;
    for loss in 1.. {
        let executor = format!("executor-{loss}");
        assert_eq!(run(&mut graph, &executor), 0);
        assert_eq!(start(&mut graph, &executor).key.stage_id, 1);
        if let Err(reason) = graph.reset_stages_on_lost_executor(&executor) {
            let reason = reason.to_string();
            assert!(reason.contains(expected), "{reason}");
            assert!(reason.contains("executor-4"), "{reason}");
            assert_eq!(loss, 4);
            // The job's tasks are cancelled as it fails.
            assert_eq!(graph.running_tasks().len(), 1);
            return;
        }
        assert!(loss < 4, "the job runs forever");
    }
}

// Its tasks can't be what takes the executors down.
#[tokio::test]
async fn a_stage_that_runs_elsewhere_outlives_any_loss_of_its_input() -> Result<()> {
    let mut graph = small_graph(AGGREGATION).await;
    for loss in 0..10 {
        let executor = format!("executor-{loss}");
        assert_eq!(run(&mut graph, &executor), 0);
        assert_eq!(start(&mut graph, "b").key.stage_id, 1);
        graph.reset_stages_on_lost_executor(&executor)?;
    }
    assert_eq!(finish(&mut graph, "b"), [0, 1, 1]);
    Ok(())
}

#[tokio::test]
async fn a_stage_that_keeps_failing_to_fetch_fails_the_job() {
    let mut graph = small_graph(AGGREGATION).await;
    for attempt in 0..4 {
        let status = &graph.status().status;
        assert!(matches!(status, Some(job_status::Status::Running(_))));
        assert_eq!(run(&mut graph, "a"), 0);
        let task = start(&mut graph, "b");
        assert_eq!((task.key.stage_id, task.stage_attempt_num), (1, attempt));
        fail_to_fetch(&mut graph, "b", task, 0, "a");
    }
    let Some(job_status::Status::Failed(job)) = &graph.status().status else {
        panic!("{:?}", graph.status());
    };
    assert!(job.error.contains("Stage 1 has failed 4 times"), "{job:?}");
}

// An executor tells tasks, and their shuffle files, apart by these ids, and may
// still run the tasks of the first attempt.
#[tokio::test]
async fn a_stage_that_starts_over_does_not_reuse_task_ids() -> Result<()> {
    let mut graph = small_graph(AGGREGATION).await;
    run(&mut graph, "a");
    let first = [start(&mut graph, "b"), start(&mut graph, "b")];
    graph.reset_stages_on_lost_executor("a")?;
    run(&mut graph, "b");

    let second = [start(&mut graph, "b"), start(&mut graph, "b")];

    let ids = |tasks: &[TaskDescription]| -> Vec<_> {
        tasks
            .iter()
            .map(|task| (task.stage_attempt_num, task.key.stage_id, task.key.task_id))
            .collect()
    };
    assert_eq!(ids(&first), [(0, 1, 0), (0, 1, 1)]);
    assert_eq!(ids(&second), [(1, 1, 2), (1, 1, 3)]);
    Ok(())
}

/// Runs stage 0 on `executor`, reporting `bytes` for each of its partitions,
/// and returns the number of tasks of stage 1.
fn readers_of(graph: &mut AdaptiveExecutionGraph, executor: &str, bytes: u64) -> usize {
    let task = start(graph, executor);
    let done = completed_with(task, executor, |partition| partition.num_bytes = bytes);
    report(graph, executor, vec![done]);
    graph.revive();
    assert_eq!(graph.running_stages(), [1]);
    graph.available_tasks()
}

#[tokio::test]
async fn a_stage_is_planned_again_on_the_rerun_output() -> Result<()> {
    let ctx = coalesce_context(4, true);
    ctx.register_batch("t", mock_batch()?)?;
    let mut graph = graph(&ctx, AGGREGATION).await;

    // The target for a partition is 200 bytes.
    assert_eq!(readers_of(&mut graph, "a", 100), 2);
    graph.reset_stages_on_lost_executor("a")?;
    assert_eq!(readers_of(&mut graph, "b", 200), 4);
    graph.reset_stages_on_lost_executor("b")?;
    assert_eq!(readers_of(&mut graph, "c", 10), 1);

    assert_eq!(finish(&mut graph, "c"), [1]);
    Ok(())
}

// It split a partition by the files of stage 0. When it has to rerun, there are
// other files, so it starts over.
#[tokio::test]
async fn a_finished_stage_reruns_after_its_input_did() -> Result<()> {
    let config = coalesce_config(2, false)
        .with_ballista_broadcast_join_threshold_bytes(0)
        .with_ballista_broadcast_join_threshold_rows(0)
        .with_ballista_skew_join_enabled(true)
        .with_ballista_skew_join_partition_threshold_bytes(1)
        .with_ballista_skew_join_skewed_partition_factor(1.01)
        .with_ballista_skew_join_advisory_partition_bytes(1);
    let ctx = SessionContext::new_with_config(config);
    register_partitioned_table(&ctx, "t", 2)?;
    // Stages 1 and 2 both join stage 0 with itself.
    let join = "from t x join t y on x.c = y.c group by x.a";
    let sql =
        format!("select x.a, sum(y.a) {join} union all select x.a, max(y.a) {join}");
    let mut graph = graph(&ctx, &sql).await;
    let skewed = |partition: &mut ShuffleWritePartition| {
        partition.num_bytes = if partition.partition_id == 0 { 100 } else { 1 };
    };
    for _ in 0..2 {
        let task = start(&mut graph, "a");
        report(&mut graph, "a", vec![completed_with(task, "a", skewed)]);
    }
    // Four tasks for the large partition, as each side has two files.
    for _ in 0..5 {
        assert_eq!(run(&mut graph, "b"), 1);
    }
    assert_eq!(start(&mut graph, "c").key.stage_id, 2);

    graph.reset_stages_on_lost_executor("a")?;
    let stage = graph.fetch_running_stage(&[]).unwrap();
    let whole_input = stage.pending.next_slice(2);
    let task = stage.append_task("session", &"job".into(), "c", whole_input, 2);
    report(&mut graph, "c", vec![completed_with(task, "c", skewed)]);
    graph.reset_stages_on_lost_executor("b")?;

    assert_eq!(finish(&mut graph, "c")[..4], [1, 1, 2, 2]);
    Ok(())
}

// The copy of a graph shares no state with it.
#[tokio::test]
async fn a_graph_and_its_copy_recover_apart() -> Result<()> {
    let mut graph = small_graph(AGGREGATION).await;
    run(&mut graph, "a");
    let mut copy = graph.cloned();

    copy.reset_stages_on_lost_executor("a")?;

    assert_eq!(finish(&mut graph, "b"), [1, 1]);
    assert_eq!(finish(copy.as_mut(), "b"), [0, 1, 1]);
    Ok(())
}

// The data of `DataFrame::cache()` is another job's output.
#[tokio::test]
async fn a_rerun_that_needs_lost_cache_data_fails_the_job() {
    let mut graph = small_graph(AGGREGATION).await;
    run(&mut graph, "a");
    let Some(ExecutionStage::Successful(stage)) = graph.stages.get_mut(&0) else {
        panic!("stage 0 is finished");
    };
    let mut cached = StageOutput::new();
    let mut location = crate::state::aqe::test::mock_partition_location(0, 1, 1);
    location.executor_meta = std::sync::Arc::new((&mock_executor("a".into())).into());
    cached.add_partition(location);
    stage.inputs.insert(EXTERNAL_STAGE_ID_BASE, cached);
    start(&mut graph, "b");

    let error = graph.reset_stages_on_lost_executor("a").unwrap_err();

    assert!(error.to_string().contains(CACHE_DATA_LOST), "{error}");
    // The job's tasks are cancelled as it fails.
    assert_eq!(graph.running_tasks().len(), 1);
}
