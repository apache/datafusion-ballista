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

//! The results of adaptive jobs that lose shuffle output, with every task run
//! for real. The reports of mocked tasks (see `stage_recovery`) fit together
//! whatever a recovered stage reads, so they can't tell a wrong result.

use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::aqe::SchedulerExtensions;
use crate::state::execution_graph::{
    ExecutionGraph, TaskDescription, partition_to_location,
};
use crate::state::task_builder::restrict_plan_to_partitions;
use crate::test_utils::mock_executor;
use ballista_core::error::{BallistaError, Result};
use ballista_core::execution_plans::{
    ShuffleReaderExec, compute_global_output_partition_ids,
};
use ballista_core::extension::{SessionConfigExt, SessionConfigHelperExt};
use ballista_core::serde::BallistaCodec;
use ballista_core::serde::protobuf::{SuccessfulTask, TaskStatus, task_status};
use ballista_core::serde::scheduler::{ExecutorEndpoint, ExecutorMetadata};
use ballista_executor::execution_engine::{DefaultExecutionEngine, ExecutionEngine};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::{Partitioning, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::physical_plan::AsExecutionPlan;
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
use rstest::rstest;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;

/// Runs tasks as executors do, short of the network: they share a directory,
/// and nothing listens on their address. So once a file is deleted, fetching it
/// fails as from an executor that is gone.
struct Executors {
    work_dir: TempDir,
    /// The files each executor wrote.
    files: HashMap<String, HashSet<PathBuf>>,
}

impl Executors {
    fn metadata(id: &str) -> ExecutorMetadata {
        ExecutorMetadata {
            host: "127.0.0.1".to_string(),
            port: 1,
            ..mock_executor(id.to_string())
        }
    }

    fn work_dir(&self) -> &str {
        self.work_dir.path().to_str().unwrap()
    }

    /// Runs `task` on `executor`, and returns what it reports.
    async fn run(&mut self, task: TaskDescription, executor: &str) -> Result<TaskStatus> {
        let key = &task.key;
        let config = SessionConfig::new_with_ballista()
            .update_from_key_value_pair(&task.session_config.to_key_value_pairs());
        let ctx = SessionContext::new_with_config(config.clone()).task_ctx();
        let slice = &task.global_input_partition_ids;
        let codec = BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::default();
        let codec = codec.physical_extension_codec();
        let plan = restrict_plan_to_partitions(Arc::clone(&task.plan), slice, None)?;
        let plan = PhysicalPlanNode::try_from_physical_plan(plan, codec)?
            .try_into_physical_plan(&ctx, codec)?;
        let stage = DefaultExecutionEngine::new().create_query_stage_exec(
            key.job_id.clone(),
            key.stage_id,
            key.task_id,
            compute_global_output_partition_ids(&task.plan, slice),
            plan,
            self.work_dir(),
            &config,
        )?;
        let status = match stage.execute_query_stage(key.task_id, ctx).await {
            Ok(partitions) => {
                for file in partition_to_location(
                    &key.job_id,
                    key.task_id,
                    key.stage_id,
                    &Arc::new(ExecutorEndpoint::from(&Self::metadata(executor))),
                    partitions.clone(),
                ) {
                    let path = file.path(self.work_dir())?;
                    let files = self.files.entry(executor.to_string()).or_default();
                    files.insert(path);
                }
                task_status::Status::Successful(SuccessfulTask {
                    executor_id: executor.to_string(),
                    partitions,
                    runtime_stats: stage.collect_runtime_stats_reports(),
                    window_state: stage.collect_window_state_reports()?,
                    task_column_stats: stage.collect_column_stats(),
                    runtime_filters: stage.collect_runtime_filter_reports(),
                })
            }
            Err(e) => task_status::Status::Failed(BallistaError::from(e).into()),
        };
        Ok(TaskStatus {
            task_id: key.task_id as u32,
            job_id: key.job_id.to_string(),
            stage_id: key.stage_id as u32,
            stage_attempt_num: task.stage_attempt_num as u32,
            status: Some(status),
            ..Default::default()
        })
    }

    fn lose_files(&mut self, executor: &str) {
        for file in self.files.remove(executor).unwrap_or_default() {
            std::fs::remove_file(file).unwrap();
        }
    }
}

/// What happens once a task is done.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Loss {
    /// Its executor is lost, and with it the files of all its tasks.
    Executor,
    /// Its executor is lost, and had run no other task.
    NewExecutor,
    /// Its executor restarts without its files. The scheduler learns of it from
    /// tasks that can't fetch them.
    Files,
    /// The executor of the job's first task is lost, and had run no other. All
    /// later tasks report files of 1000 times their size, so that the rest of
    /// the job may be planned differently.
    FirstExecutor,
}

struct JobRun {
    rows: Vec<String>,
    /// How many tasks it took.
    tasks: usize,
    /// See [`stage_plans`].
    stages: String,
}

/// Runs `plan` on two executors in turn, with `loss` after the given task,
/// counting from 1.
async fn run_job(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    loss: Option<(usize, Loss)>,
) -> Result<JobRun> {
    let extensions = SchedulerExtensions::default();
    let job = "job".into();
    let mut graph =
        AdaptiveExecutionGraph::try_new("", &job, "", ctx, plan, 0, extensions).await?;
    let mut executors = Executors {
        work_dir: TempDir::new()?,
        files: HashMap::new(),
    };
    let mut tasks = 0;
    while !graph.is_successful() {
        tasks += 1;
        let executor = match loss {
            Some((task, Loss::NewExecutor)) if task == tasks => "c",
            Some((_, Loss::FirstExecutor)) if tasks == 1 => "c",
            _ => ["a", "b"][tasks % 2],
        };
        let task = graph.pop_next_task(executor)?.expect("a task to run");
        let mut status = executors.run(task, executor).await?;
        if let Some((after, Loss::FirstExecutor)) = loss
            && tasks > after
            && let Some(task_status::Status::Successful(task)) = &mut status.status
        {
            task.partitions
                .iter_mut()
                .for_each(|file| file.num_bytes *= 1000);
        }
        graph.update_task_status(&Executors::metadata(executor), vec![status], 1, 4)?;
        if let Some((after, loss)) = loss
            && tasks == after
        {
            let executor = match loss {
                Loss::FirstExecutor => "c",
                _ => executor,
            };
            executors.lose_files(executor);
            if loss != Loss::Files {
                graph.reset_stages_on_lost_executor(executor)?;
            }
        }
    }

    // Read the result as a client does.
    let schema = graph.physical_plan().schema();
    let locations = vec![graph.output_locations()];
    let partitioning = Partitioning::UnknownPartitioning(1);
    let reader = ShuffleReaderExec::try_new(0, locations, schema, partitioning)?
        .with_work_dir(executors.work_dir().to_string());
    let result = collect(Arc::new(reader), ctx.task_ctx()).await?;
    Ok(JobRun {
        rows: rows(&result),
        tasks,
        stages: stage_plans(&graph),
    })
}

/// The plans the stages of `graph` ran, without the bounds of range stages,
/// which depend on the order their tasks finished in.
fn stage_plans(graph: &AdaptiveExecutionGraph) -> String {
    let plans = graph.stages.values().map(|stage| {
        let plan = displayable(stage.plan()).indent(false).to_string();
        let lines = plan.lines().map(|line| line.split(", bounds").next());
        lines.flatten().collect::<Vec<_>>().join("\n")
    });
    let mut plans: Vec<_> = plans.collect();
    plans.sort();
    plans.join("\n")
}

fn rows(result: &[RecordBatch]) -> Vec<String> {
    let table = pretty_format_batches(result).unwrap().to_string();
    let mut rows: Vec<_> = table.lines().map(str::to_string).collect();
    rows.sort();
    rows
}

/// A table `t` of 3 partitions, each too large for the sketches of a range stage
/// to be exact. Half of its rows have `k` 0.
fn context(config: SessionConfig) -> SessionContext {
    let ctx = SessionContext::new_with_config(config);
    let partitions = (0..3)
        .map(|partition| {
            let ids = (0..3000).filter(move |id| id % 3 == partition);
            let column = |value: fn(i64) -> i64| {
                Arc::new(Int64Array::from_iter_values(ids.clone().map(value))) as _
            };
            vec![
                RecordBatch::try_from_iter([
                    ("id", column(|id| id)),
                    ("k", column(|id| if id % 2 == 0 { 0 } else { id % 10 })),
                    ("v", column(|id| id * 7 % 101)),
                ])
                .unwrap(),
            ]
        })
        .collect::<Vec<_>>();
    let table = MemTable::try_new(partitions[0][0].schema(), partitions).unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    ctx
}

#[rstest]
#[case::skewed_join_of_merged_partitions(
    "select x.id, y.n from t x join \
     (select k, count(*) as n from t group by k) y on x.k = y.k",
    &[
        ("ballista.optimizer.broadcast_join_threshold_bytes", "0"),
        ("ballista.optimizer.broadcast_join_threshold_rows", "0"),
        ("ballista.planner.coalesce.enabled", "true"),
        ("ballista.planner.coalesce.target_partition_bytes", "2048"),
        ("ballista.planner.skew_join.enabled", "true"),
        ("ballista.planner.skew_join.partition_threshold_bytes", "256"),
        ("ballista.planner.skew_join.skewed_partition_factor", "1.01"),
        ("ballista.planner.skew_join.advisory_partition_bytes", "256"),
    ],
    &["coalesce: 1 of 3", "skew_join: 5 of 3"]
)]
#[case::broadcast_join_with_filter(
    "select x.id, y.v from t x join t y on x.k = y.id where y.v < 50",
    &[("ballista.planner.runtime_filter.enabled", "true")],
    &["broadcast: true", "RuntimeFilterApplyExec: id=0, key=id@0, ready=true"]
)]
// Both joins read stage 0. The one that finishes first has more partitions than
// that stage, and does not run again when that one does.
#[case::joins_that_share_a_stage(
    "with x as (select id from t where v < 5), \
     y as (select id from t union all select id from t) \
     select l.n, r.n as m from \
     (select count(*) as n from x cross join y where x.id + y.id < 3000) l cross join \
     (select count(*) as n from x cross join y where x.id + y.id < 2000) r",
    &[],
    &["upstream_stage: 0, partitioning: UnknownPartitioning(3)", "upstream_stage: 1, partitioning: UnknownPartitioning(6)"]
)]
#[case::range_window(
    "select id, sum(v) over (order by id range between 9 preceding and 9 following) \
     from t",
    &[("ballista.planner.parallel_window.enabled", "true")],
    &["RangeShuffleReaderExec", "halo=[9, 9]"]
)]
#[case::range_window_over_a_join(
    "select x.id, sum(x.v) over (order by x.id range between 9 preceding \
     and 9 following) from t x join t y on x.k = y.id",
    &[
        ("ballista.optimizer.broadcast_join_threshold_bytes", "0"),
        ("ballista.optimizer.broadcast_join_threshold_rows", "0"),
        ("ballista.planner.parallel_window.enabled", "true"),
    ],
    &["OrderedRangeRepartitionExec", "HashJoinExec", "halo=[9, 9]"]
)]
#[case::running_sum(
    "select id, sum(v) over (order by id rows between unbounded preceding \
     and current row) from t",
    &[("ballista.planner.parallel_window.enabled", "true")],
    &["RangeShuffleReaderExec", "PrefixMergeExec"]
)]
#[case::stage_read_as_broadcast_and_by_partition(
    "with s as (select x.k, x.v from t x join t y on x.id = y.id where y.v < 5) \
     select t.v, w.total from s join t on s.k = t.id join \
     (select v, sum(v) over (partition by k) as total from s) w on s.v = w.v",
    &[
        ("datafusion.execution.target_partitions", "2"),
        ("ballista.planner.coalesce.enabled", "true"),
    ],
    &["upstream_stage: 1, broadcast: true", "upstream_stage: 1, partitioning: Hash([k@0], 1), coalesce: 1 of 2"]
)]
#[tokio::test]
async fn losing_output_does_not_change_the_result(
    #[case] sql: &str,
    #[case] options: &[(&str, &str)],
    #[case] features: &[&str],
    #[values(Loss::Executor, Loss::NewExecutor, Loss::Files, Loss::FirstExecutor)]
    loss: Loss,
) -> Result<()> {
    let mut config = SessionConfig::new_with_ballista()
        .with_target_partitions(3)
        .set_str("ballista.client.io_retries_times", "1")
        .set_str("ballista.client.io_retry_wait_time_ms", "0");
    for (option, value) in options {
        config = config.set_str(option, value);
    }
    let ctx = context(config);
    let local = context(SessionConfig::new());
    let expected = rows(&local.sql(sql).await?.collect().await?);

    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    let undisturbed = run_job(&ctx, &plan, None).await?;
    assert_eq!(undisturbed.rows, expected);
    let stages = undisturbed.stages;
    for feature in features {
        assert!(stages.contains(feature), "no {feature} in:\n{stages}");
    }

    for task in 1..undisturbed.tasks {
        let recovered = run_job(&ctx, &plan, Some((task, loss))).await?;
        assert_eq!(recovered.rows, expected, "after task {task}");
        if loss != Loss::FirstExecutor {
            assert_eq!(recovered.stages, stages, "after task {task}");
            assert!(recovered.tasks > undisturbed.tasks, "after task {task}");
        }
    }
    Ok(())
}
