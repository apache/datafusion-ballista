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

use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::aqe::SchedulerExtensions;
use crate::state::aqe::execution_plan::ExchangeExec;
use crate::state::aqe::planner::AdaptivePlanner;
use crate::state::aqe::test::{
    mock_batch, mock_context, mock_memory_table, mock_partitions_with_statistics,
    mock_partitions_with_statistics_no_data, mock_schema, partitions_with_byte_sizes,
    unknown_statistics_exec,
};
use crate::state::execution_graph::ExecutionGraph;
use ballista_core::JobId;
use ballista_core::assert_plan;
use ballista_core::execution_plans::SortShuffleWriterExec;
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::protobuf::job_status::Status;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_plan::union::InterleaveExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, displayable};
use std::collections::HashSet;
use std::sync::Arc;

#[tokio::test]
async fn should_add_exchanges() -> datafusion::error::Result<()> {
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch()?)?;

    let q = r#"
            select min(a) as c0, max(b) as c1, c as c2 from t group by c
        "#;

    let planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=1, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, max(t.b)@2 as c1, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a), max(t.b)]
          ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0, stage_id=pending, stage_resolved=false
            AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    Ok(())
}

#[tokio::test]
async fn should_split_plan_into_runnable_stages_internal() -> datafusion::error::Result<()>
{
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch()?)?;

    let q = r#"
            select min(a) as c0, max(b) as c1, c as c2 from t group by c
        "#;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=1, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, max(t.b)@2 as c1, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a), max(t.b)]
          ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0, stage_id=pending, stage_resolved=false
            AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    let stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages.first().unwrap().as_ref(),  @ r"
    ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0, stage_id=0, stage_resolved=false
      AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
        DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    planner.finalise_stage_internal(0, mock_partitions_with_statistics())?;

    let stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages.first().unwrap().as_ref(),  @ r"
    AdaptiveDatafusionExec: is_final=true, plan_id=1, stage_id=1, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, max(t.b)@2 as c1, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a), max(t.b)]
          ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0, stage_id=0, stage_resolved=true
            AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    planner.finalise_stage_internal(1, mock_partitions_with_statistics())?;

    let stages = planner.identify_runnable_stages()?;
    assert!(stages.is_none());

    Ok(())
}

#[tokio::test]
async fn should_split_plan_into_stages() -> datafusion::error::Result<()> {
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch()?)?;

    let q = r#"
            select min(a) as c0, max(b) as c1, c as c2 from t group by c
        "#;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    assert_plan!(planner.current_plan(),  @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=1, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[min(t.a)@1 as c0, max(t.b)@2 as c1, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a), max(t.b)]
          ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0, stage_id=pending, stage_resolved=false
            AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
              DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages.first().unwrap().plan.as_ref(),  @ r"
    SortShuffleWriterExec: partitioning=Hash([c@0], 2)
      AggregateExec: mode=Partial, gby=[c@2 as c], aggr=[min(t.a), max(t.b)]
        DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    assert_eq!(stages.first().unwrap().plan.job_id().as_str(), "test_job");

    planner.finalise_stage_internal(0, mock_partitions_with_statistics())?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());
    assert_plan!(stages.first().unwrap().plan.as_ref(),  @ r"
    ShuffleWriterExec: partitioning: Hash([c2@2], 2)
      ProjectionExec: expr=[min(t.a)@1 as c0, max(t.b)@2 as c1, c@0 as c2]
        AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a), max(t.b)]
          ShuffleReaderExec: upstream_stage: 0, partitioning: Hash([c@0], 2)
    ");
    assert_eq!(stages.first().unwrap().plan.job_id().as_str(), "test_job");
    planner.finalise_stage_internal(1, mock_partitions_with_statistics())?;

    let stages = planner.runnable_stages()?;
    assert!(stages.is_none());

    Ok(())
}

#[tokio::test]
async fn should_create_initial_plan() -> datafusion::error::Result<()> {
    let ctx = mock_context();

    ctx.register_batch("t", mock_batch()?)?;

    let q = r#"
            select sum(t0.c0)
            from
                ( select min(a) as c0, max(b) as c1, c as c2 from t group by c) as t0
                JOIN
                ( select min(a) as p0, max(b) as p1, c as p2 from t group by c) as t2
                ON c2 = p2
            group by t0.c0
        "#;

    let planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    // plan has only two exchanges after initial planning
    // other stages will be added as stages get resolved
    assert_plan!(planner.current_plan(), @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=2, stage_id=pending, stage_resolved=false
      ProjectionExec: expr=[sum(t0.c0)@1 as sum(t0.c0)]
        AggregateExec: mode=FinalPartitioned, gby=[c0@0 as c0], aggr=[sum(t0.c0)]
          RepartitionExec: partitioning=Hash([c0@0], 2), input_partitions=2
            AggregateExec: mode=Partial, gby=[c0@0 as c0], aggr=[sum(t0.c0)]
              HashJoinExec: mode=CollectLeft, join_type=RightSemi, on=[(p2@0, c2@1)], projection=[c0@0]
                CoalescePartitionsExec
                  ProjectionExec: expr=[c@0 as p2]
                    AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[]
                      ExchangeExec: partitioning=Hash([c@0], 2), plan_id=0, stage_id=pending, stage_resolved=false
                        AggregateExec: mode=Partial, gby=[c@0 as c], aggr=[]
                          DataSourceExec: partitions=1, partition_sizes=[1]
                ProjectionExec: expr=[min(t.a)@1 as c0, c@0 as c2]
                  AggregateExec: mode=FinalPartitioned, gby=[c@0 as c], aggr=[min(t.a)]
                    ExchangeExec: partitioning=Hash([c@0], 2), plan_id=1, stage_id=pending, stage_resolved=false
                      AggregateExec: mode=Partial, gby=[c@1 as c], aggr=[min(t.a)]
                        DataSourceExec: partitions=1, partition_sizes=[1]
    ");

    Ok(())
}

#[tokio::test]
async fn should_split_stages_resolve_right_branch() -> datafusion::error::Result<()> {
    let partition_locations = mock_partitions_with_statistics();
    let ctx = mock_context();

    ctx.register_table("t", mock_memory_table())?;

    let q = r#"
            select sum(t0.c0)
            from
                ( select min(a) as c0, max(b) as c1, c as c2 from t group by c) as t0
                JOIN
                ( select min(a) as p0, max(b) as p1, c as p2 from t group by c) as t2
                ON c2 = p2
            group by t0.c0
        "#;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(2, runnable_stages.len());

    assert_eq!(
        HashSet::from_iter(vec![0, 1].into_iter()),
        planner.inspect_runnable_stages()?
    );

    planner.finalise_stage_internal(1, partition_locations.clone())?;

    //
    // we finish one of them
    //
    let runnable_stages = planner.identify_runnable_stages()?.unwrap();

    assert_eq!(1, runnable_stages.len());

    planner.finalise_stage_internal(0, partition_locations.clone())?;
    //
    // we should find the number 2
    //

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, runnable_stages.len());

    planner.finalise_stage_internal(2, partition_locations.clone())?;

    //
    // the other one should be returned again
    //

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, runnable_stages.len());
    planner.finalise_stage_internal(3, partition_locations.clone())?;

    let runnable_stages = planner.identify_runnable_stages()?;
    assert_eq!(1, runnable_stages.unwrap().len());

    planner.finalise_stage_internal(4, partition_locations.clone())?;
    let runnable_stages = planner.identify_runnable_stages()?;
    assert!(runnable_stages.is_none());

    Ok(())
}

#[tokio::test]
async fn should_split_stages_resolve_left_branch() -> datafusion::error::Result<()> {
    let partition_locations = mock_partitions_with_statistics();
    let ctx = mock_context();

    ctx.register_table("t", mock_memory_table())?;

    let q = r#"
        select sum(t0.c0)
        from
            ( select min(a) as c0, max(b) as c1, c as c2 from t group by c) as t0
            JOIN
            ( select min(a) as p0, max(b) as p1, c as p2 from t group by c) as t2
            ON c2 = p2
        group by t0.c0
        "#;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(2, runnable_stages.len());

    // we run one of them setting partition location

    assert_eq!(
        HashSet::from_iter(vec![0, 1].into_iter()),
        planner.inspect_runnable_stages()?
    );

    planner.finalise_stage_internal(0, partition_locations.clone())?;
    //
    // we finish one of them
    //
    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(2, runnable_stages.len());
    assert_eq!(
        HashSet::from_iter(vec![2, 1].into_iter()),
        planner.inspect_runnable_stages()?
    );

    planner.finalise_stage_internal(1, partition_locations.clone())?;
    //
    // we should find the number 2
    //

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, runnable_stages.len());

    planner.finalise_stage_internal(2, partition_locations.clone())?;
    //
    // the other one should be returned again
    //

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, runnable_stages.len());
    planner.finalise_stage_internal(3, partition_locations.clone())?;

    let runnable_stages = planner.identify_runnable_stages()?;
    assert_eq!(1, runnable_stages.unwrap().len());

    planner.finalise_stage_internal(4, partition_locations.clone())?;
    let runnable_stages = planner.identify_runnable_stages()?;
    assert!(runnable_stages.is_none());

    Ok(())
}

#[tokio::test]
async fn should_split_stages_resolve_both() -> datafusion::error::Result<()> {
    let partition_locations = mock_partitions_with_statistics();
    let ctx = mock_context();

    ctx.register_table("t", mock_memory_table())?;

    //let q = "select sum(c0) as s0, sum(c1) as s2 from (select min(a) c0, max(b) c1, c c2 from t group by c) group by c2";

    let q = r#"
        select sum(t0.c0)
        from
            ( select min(a) as c0, max(b) as c1, c as c2 from t group by c) as t0
            JOIN
            ( select min(a) as p0, max(b) as p1, c as p2 from t group by c) as t2
            ON c2 = p2
        group by t0.c0
        "#;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(2, runnable_stages.len());

    assert_eq!(
        HashSet::from_iter(vec![0, 1].into_iter()),
        planner.inspect_runnable_stages()?
    );

    // resolve both of them
    planner.finalise_stage_internal(0, partition_locations.clone())?;
    planner.finalise_stage_internal(1, partition_locations.clone())?;
    //
    // we finish one of them
    //
    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, runnable_stages.len());

    planner.finalise_stage_internal(2, partition_locations.clone())?;

    let runnable_stages = planner.identify_runnable_stages()?.unwrap();
    assert_eq!(1, runnable_stages.len());
    planner.finalise_stage_internal(3, partition_locations.clone())?;
    //
    // the other one should be returned again
    //

    let runnable_stages = planner.identify_runnable_stages()?;
    assert_eq!(1, runnable_stages.unwrap().len());

    planner.finalise_stage_internal(4, partition_locations.clone())?;
    let runnable_stages = planner.identify_runnable_stages()?;
    assert!(runnable_stages.is_none());

    Ok(())
}

#[tokio::test]
async fn should_ignore_inactive_stages() -> datafusion::error::Result<()> {
    let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
    let empty_exec = unknown_statistics_exec(&schema);

    let mut exchange_exec = ExchangeExec::new(empty_exec, None, 0);
    // we're testing that making stage inactive
    // it won't show up in the runnable stages
    exchange_exec.inactive_stage = true;

    let exchange_exec = Arc::new(exchange_exec);
    let ctx = mock_context();

    let mut planner = AdaptivePlanner::try_from_plan(
        ctx.state().config(),
        exchange_exec,
        "test_job".into(),
    )?;

    assert_plan!(planner.current_plan(), @ r"
    AdaptiveDatafusionExec: is_final=false, plan_id=0, stage_id=pending, stage_resolved=false
      ExchangeExec: partitioning=None, plan_id=0, stage_id=pending, stage_resolved=false
        CooperativeExec
          StatisticsExec: col_count=1, row_count=Absent
    ");

    let runnable_stages = planner.runnable_stages()?.unwrap();
    assert_eq!(0, runnable_stages.len());

    Ok(())
}

#[tokio::test]
async fn should_use_sort_shuffle_by_default() -> datafusion::error::Result<()> {
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch()?)?;

    let q = r#"
            select min(a) as c0, max(b) as c1, c as c2 from t group by c
        "#;

    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, q).await?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(1, stages.len());

    let plan = stages.first().unwrap().plan.as_ref();
    assert!(
        (plan as &dyn ExecutionPlan)
            .downcast_ref::<SortShuffleWriterExec>()
            .is_some(),
        "expected SortShuffleWriterExec by default, got plan: {plan:?}"
    );

    Ok(())
}

#[tokio::test]
async fn newly_built_adaptive_graph_has_expected_state()
-> ballista_core::error::Result<()> {
    let ctx = mock_context();
    ctx.register_batch("t", mock_batch()?)?;

    let q = r#"
            select min(a) as c0, max(b) as c1, c as c2 from t group by c
        "#;
    let logical_plan = ctx.sql(q).await?.logical_plan().clone();
    let job_id: JobId = "job-id-xyz".into();

    let mut graph = AdaptiveExecutionGraph::try_new(
        "scheduler-1",
        &job_id,
        "my job name",
        &ctx,
        &logical_plan,
        7,
        SchedulerExtensions::default(),
    )
    .await?;

    // Identity comes straight from the constructor arguments.
    assert_eq!(graph.job_id().as_str(), "job-id-xyz");
    assert_eq!(graph.job_name(), "my job name");
    assert_eq!(graph.session_id(), ctx.session_id().as_str());
    assert!(graph.logical_plan().is_some());

    // A freshly built graph is a running job that has done no work yet.
    assert!(matches!(
        graph.status().status.as_ref(),
        Some(Status::Running(_))
    ));
    assert!(graph.start_time() > 0);
    assert_eq!(graph.end_time(), 0);
    assert_eq!(graph.completed_stages(), 0);
    assert!(!graph.is_successful());
    assert!(graph.output_locations().is_empty());

    // The plan was split into stages that expose runnable tasks once revived.
    assert!(graph.revive());
    assert!(!graph.running_stages().is_empty());
    assert!(graph.available_tasks() > 0);

    Ok(())
}

/// Runs `sql` through the adaptive planner over the mock table in two
/// partitions, `t`, and in one, `one`, finishing each stage as soon as it can
/// run, and displays every stage in the order they ran.
async fn stages_of(sql: &str) -> datafusion::error::Result<String> {
    let ctx = mock_context();
    ctx.register_table("t", mock_memory_table())?;
    ctx.register_batch("one", mock_batch()?)?;
    let mut planner = AdaptivePlanner::from_physical_sql(&ctx, sql).await?;

    let mut stages = vec![];
    while let Some(mut runnable) = planner.runnable_stages()? {
        runnable.sort_by_key(|stage| stage.plan.stage_id());
        for stage in runnable {
            let stage_id = stage.plan.stage_id();
            let plan = displayable(stage.plan.as_ref()).indent(true);
            stages.push(format!("stage {stage_id}:\n{plan}"));
            planner
                .finalise_stage_internal(stage_id, mock_partitions_with_statistics())?;
        }
    }
    Ok(stages.join("\n"))
}

/// An empty stage loses its hash partitioning when `PropagateEmptyExecRule`
/// replaces its exchange with an `EmptyExec`. Rebuilding the interleave used
/// to fail before DataFusion could turn it back into a union (#2047).
#[tokio::test]
async fn replan_interleave_after_empty_stage() -> datafusion::error::Result<()> {
    let schema = mock_schema();
    let hash = Partitioning::Hash(vec![col("a", &schema)?], 2);
    let branch = |id| -> Arc<dyn ExecutionPlan> {
        Arc::new(ExchangeExec::new(
            unknown_statistics_exec(&schema),
            Some(hash.clone()),
            id,
        ))
    };
    let plan = InterleaveExec::try_new(vec![branch(1), branch(2)])?;
    // The two identical inputs need independent stage results.
    let config = mock_context()
        .copied_config()
        .with_ballista_reuse_exchange_enabled(false)
        .with_ballista_coalesce_enabled(false);
    let mut planner =
        AdaptivePlanner::try_from_plan(&config, Arc::new(plan), "test_job".into())?;

    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(stages.len(), 2);
    let live = stages[0].plan.stage_id();
    let empty = stages[1].plan.stage_id();
    planner.finalise_stage_internal(live, partitions_with_byte_sizes(&[10, 10]))?;
    assert_plan!(planner.current_plan(), @r"
    AdaptiveDatafusionExec: is_final=false, plan_id=0, stage_id=pending, stage_resolved=false
      InterleaveExec
        ExchangeExec: partitioning=Hash([a@0], 2), plan_id=1, stage_id=0, stage_resolved=true
          CooperativeExec
            StatisticsExec: col_count=3, row_count=Absent
        ExchangeExec: partitioning=Hash([a@0], 2), plan_id=2, stage_id=1, stage_resolved=false
          CooperativeExec
            StatisticsExec: col_count=3, row_count=Absent
    ");

    planner.finalise_stage_internal(empty, mock_partitions_with_statistics_no_data())?;
    let stages = planner.runnable_stages()?.unwrap();
    assert_eq!(stages.len(), 1);
    assert_plan!(stages[0].plan.as_ref(), @r"
    ShuffleWriterExec: partitioning: UnknownPartitioning(4)
      UnionExec
        ShuffleReaderExec: upstream_stage: 0, partitioning: Hash([a@0], 2)
        EmptyExec
    ");
    planner.finalise_stage_internal(
        stages[0].plan.stage_id(),
        mock_partitions_with_statistics(),
    )?;
    assert!(planner.runnable_stages()?.is_none());
    Ok(())
}

/// Each branch of a `UNION ALL` of global aggregates merges its input into one
/// partition, so it gets a stage of its own once its partial aggregate has
/// run, and the union's stage, which reads each branch through a shuffle
/// reader, can be split between tasks.
#[tokio::test]
async fn union_of_global_aggregates_stages_each_branch() -> datafusion::error::Result<()>
{
    let sql = "select count(*) as n from t where a > 1 \
               union all select count(*) from t where b > 1";
    insta::assert_snapshot!(stages_of(sql).await?, @r"
    stage 0:
    ShuffleWriterExec: partitioning: UnknownPartitioning(2)
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        FilterExec: a@0 > 1, projection=[]
          DataSourceExec: partitions=2, partition_sizes=[1, 1]

    stage 1:
    ShuffleWriterExec: partitioning: UnknownPartitioning(2)
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        FilterExec: b@0 > 1, projection=[]
          DataSourceExec: partitions=2, partition_sizes=[1, 1]

    stage 2:
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      ProjectionExec: expr=[count(Int64(1))@0 as n]
        AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
          CoalescePartitionsExec
            ShuffleReaderExec: upstream_stage: 0, partitioning: UnknownPartitioning(2)

    stage 3:
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      ProjectionExec: expr=[count(Int64(1))@0 as n]
        AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
          CoalescePartitionsExec
            ShuffleReaderExec: upstream_stage: 1, partitioning: UnknownPartitioning(2)

    stage 4:
    ShuffleWriterExec: partitioning: UnknownPartitioning(2)
      UnionExec
        ShuffleReaderExec: upstream_stage: 2, partitioning: UnknownPartitioning(1)
        ShuffleReaderExec: upstream_stage: 3, partitioning: UnknownPartitioning(1)
    ");
    Ok(())
}

/// `ORDER BY` over a `UNION ALL` of one-partition branches sorts each branch
/// into one partition. Each sort gets a stage of its own, and the merge reads
/// the sorted readers in its own stage, with no copy of the union between.
#[tokio::test]
async fn union_under_order_by_stages_each_sorted_branch() -> datafusion::error::Result<()>
{
    let sql = "select a from one union all select b from one order by a";
    insta::assert_snapshot!(stages_of(sql).await?, @r"
    stage 0:
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      SortExec: expr=[a@0 ASC NULLS LAST], preserve_partitioning=[false]
        DataSourceExec: partitions=1, partition_sizes=[1]

    stage 1:
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      ProjectionExec: expr=[b@0 as a]
        SortExec: expr=[b@0 ASC NULLS LAST], preserve_partitioning=[false]
          DataSourceExec: partitions=1, partition_sizes=[1]

    stage 2:
    ShuffleWriterExec: partitioning: UnknownPartitioning(1)
      SortPreservingMergeExec: [a@0 ASC NULLS LAST]
        UnionExec
          RangeShuffleReaderExec: upstream_stage: 0, partitions: 1, ordering: a@0 ASC NULLS LAST, bounds: none
          RangeShuffleReaderExec: upstream_stage: 1, partitions: 1, ordering: a@0 ASC NULLS LAST, bounds: none
    ");
    Ok(())
}
