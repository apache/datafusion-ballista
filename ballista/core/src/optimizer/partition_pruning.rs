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

//! Prunes the partitions of a table joined on its Hive partition column with a
//! small filtered dimension, using the dimension's key values.
//!
//! TPC-DS partitions its fact tables by date surrogate key and filters dates
//! through `date_dim`:
//!
//! ```text
//! Inner Join: store_sales.ss_sold_date_sk = date_dim.d_date_sk
//!   TableScan: store_sales                      (1,824 date partitions)
//!   Filter: d_year = 2000 AND d_moy = 11
//!     TableScan: date_dim
//! ```
//!
//! Only 30 of the partitions can match, but nothing in the plan says which, so
//! every file of `store_sales` is listed and read. Spark finds them at run time
//! with dynamic partition pruning. Here the scheduler does it while planning:
//! [`apply_dynamic_partition_pruning`] reads the dimension's distinct key values
//! (the dimension is one small filtered table scan, at most
//! `ballista.optimizer.broadcast_join_threshold_rows` rows by its estimate),
//! keeps those that name a partition of the table, and adds a filter on the
//! partition column above the join's other input:
//!
//! ```text
//! Inner Join: store_sales.ss_sold_date_sk = date_dim.d_date_sk
//!   Filter: store_sales.ss_sold_date_sk BETWEEN 2451850 AND 2451879
//!     TableScan: store_sales
//!   ...
//! ```
//!
//! The filter is implied by the join, so it never changes the result. It only
//! uses the partition column, so DataFusion pushes it into the scan, and the
//! listing skips the partitions it rejects.
//!
//! DataFusion builds a partition filter again for every file it lists, so its
//! cost grows with the number of files times the size of the filter (a 366-value
//! IN list over 30,000 files takes over a second). The values are therefore
//! written as a few ranges of consecutive partitions, with nearby ranges merged
//! into a wider one (which only lets more partitions through) when there are
//! many.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, ExprSchema, NullEquality, Result, ScalarValue};
use datafusion::datasource::listing::ListingTable;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{
    Expr, Join, JoinType, LogicalPlan, LogicalPlanBuilder, and, lit, or,
};
use datafusion::physical_plan::collect;
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use futures::TryStreamExt;
use log::{debug, info, warn};

use super::semi_join_pushdown::with_inputs;
use super::semi_join_reduction::estimated_rows;
use crate::extension::SessionConfigExt;

/// Most distinct key values read from a dimension. A dimension with more is
/// not used.
const MAX_DIMENSION_VALUES: usize = 100_000;

/// Most ranges in a pruning filter; nearby ranges are merged beyond this.
const MAX_RANGES: usize = 16;

/// A dimension read for its key values: the join input and its key column.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Dimension {
    plan: LogicalPlan,
    key: Column,
}

/// A use of a dimension: the partitioned tables and partition columns that
/// the other side's join key comes from.
#[derive(Clone)]
struct PartitionSource {
    table: Arc<dyn TableProvider>,
    column: String,
}

impl PartitionSource {
    fn listing_table(&self) -> &ListingTable {
        self.table
            .downcast_ref::<ListingTable>()
            .expect("a partition source is a listing table")
    }
}

/// Adds the pruning filters described in the [module docs](self) to `plan`,
/// or returns it unchanged. Failures are logged and leave the plan as it was.
pub async fn apply_dynamic_partition_pruning(
    state: &SessionState,
    plan: &LogicalPlan,
) -> Result<LogicalPlan> {
    match try_apply(state, plan).await {
        Ok(Some(pruned)) => Ok(pruned),
        Ok(None) => Ok(plan.clone()),
        Err(e) => {
            warn!("Skipping dynamic partition pruning: {e}");
            Ok(plan.clone())
        }
    }
}

async fn try_apply(
    state: &SessionState,
    plan: &LogicalPlan,
) -> Result<Option<LogicalPlan>> {
    let config = state.config().ballista_config();
    let threshold = config.broadcast_join_threshold_rows();
    if !config.dynamic_partition_pruning_enabled() || threshold == 0 {
        return Ok(None);
    }
    if !matches!(
        plan,
        LogicalPlan::Projection(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::SubqueryAlias(_)
    ) || !plan.exists(|node| Ok(matches!(node, LogicalPlan::Join(_))))?
    {
        return Ok(None);
    }
    let optimized = state.optimize(plan)?;

    // 1. The dimensions whose key meets a partition column.
    let mut uses: HashMap<Dimension, Vec<PartitionSource>> = HashMap::new();
    optimized.apply_with_subqueries(|node| {
        if let LogicalPlan::Join(join) = node {
            for (dimension, sources) in candidates(join)? {
                uses.entry(dimension).or_default().extend(sources);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if uses.is_empty() {
        return Ok(None);
    }

    // 2. Each dimension's key values, kept to the partitions that exist.
    let mut filters: HashMap<Dimension, Option<Vec<i64>>> = HashMap::new();
    for (dimension, sources) in &uses {
        let values = match dimension_values(state, dimension, threshold).await? {
            Some(values) => values,
            None => {
                filters.insert(dimension.clone(), None);
                continue;
            }
        };
        let mut domain = BTreeSet::new();
        for source in sources {
            domain.extend(partition_values(state, source).await?);
        }
        let kept: Vec<i64> = domain.intersection(&values).copied().collect();
        debug!(
            "dynamic partition pruning: {} keeps {} of {} partitions",
            dimension.key,
            kept.len(),
            domain.len()
        );
        filters.insert(dimension.clone(), Some(ranges_over(&kept, &domain)));
    }

    // 3. The filters, above the join input that holds the partition column.
    let mut changed = 0;
    let pruned = optimized
        .transform_up_with_subqueries(|node| {
            let LogicalPlan::Join(join) = &node else {
                return Ok(Transformed::no(node));
            };
            let Some(rewritten) = add_filters(join, &filters)? else {
                return Ok(Transformed::no(node));
            };
            changed += 1;
            Ok(Transformed::yes(LogicalPlan::Join(rewritten)))
        })?
        .data;
    if changed == 0 {
        return Ok(None);
    }
    info!("dynamic partition pruning added {changed} partition filter(s)");
    Ok(Some(pruned))
}

/// The keys of `join` that pair a dimension column with a partition column of
/// the other input, for the join types where every row the join keeps has a
/// matching dimension key.
fn join_pairs(join: &Join) -> Vec<(bool, Column, Column)> {
    if join.null_equality != NullEquality::NullEqualsNothing || join.null_aware {
        return vec![];
    }
    // (dimension on the right?) for each join type: the other side may only be
    // filtered when the join drops its rows without a match.
    let sides: &[bool] = match join.join_type {
        JoinType::Inner => &[true, false],
        JoinType::LeftSemi => &[true],
        JoinType::RightSemi => &[false],
        _ => &[],
    };
    let mut out = vec![];
    for &dim_on_right in sides {
        for (l, r) in &join.on {
            let (other, dim) = if dim_on_right { (l, r) } else { (r, l) };
            if let (Expr::Column(other), Expr::Column(dim)) = (other, dim) {
                out.push((dim_on_right, other.clone(), dim.clone()));
            }
        }
    }
    out
}

fn candidates(join: &Join) -> Result<Vec<(Dimension, Vec<PartitionSource>)>> {
    let mut out = vec![];
    for (dim_on_right, other_key, dim_key) in join_pairs(join) {
        let (dim, other) = if dim_on_right {
            (&join.right, &join.left)
        } else {
            (&join.left, &join.right)
        };
        if !is_filtered_scan(dim) || !supported_type(dim, &dim_key) {
            continue;
        }
        let Some(sources) = partition_sources(other, &other_key)? else {
            continue;
        };
        out.push((
            Dimension {
                plan: dim.as_ref().clone(),
                key: dim_key,
            },
            sources,
        ));
    }
    Ok(out)
}

/// Rebuilds `join` with a pruning filter above each input whose key is a
/// partition column paired with a dimension in `filters`.
fn add_filters(
    join: &Join,
    filters: &HashMap<Dimension, Option<Vec<i64>>>,
) -> Result<Option<Join>> {
    let mut left = Arc::clone(&join.left);
    let mut right = Arc::clone(&join.right);
    let mut changed = false;
    for (dim_on_right, other_key, dim_key) in join_pairs(join) {
        let dim = if dim_on_right {
            &join.right
        } else {
            &join.left
        };
        let dimension = Dimension {
            plan: dim.as_ref().clone(),
            key: dim_key,
        };
        let Some(Some(ranges)) = filters.get(&dimension) else {
            continue;
        };
        let other = if dim_on_right { &mut left } else { &mut right };
        let data_type = other
            .schema()
            .field_from_column(&other_key)?
            .data_type()
            .clone();
        let Some(predicate) = range_predicate(&other_key, ranges, &data_type)? else {
            continue;
        };
        *other = Arc::new(
            LogicalPlanBuilder::from(other.as_ref().clone())
                .filter(predicate)?
                .build()?,
        );
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(with_inputs(join, left, right)?))
}

/// One table scan, with only projections, filters and aliases above it.
fn is_filtered_scan(plan: &LogicalPlan) -> bool {
    let mut node = plan;
    let mut filtered = false;
    loop {
        match node {
            LogicalPlan::SubqueryAlias(a) => node = a.input.as_ref(),
            LogicalPlan::Projection(p) => node = p.input.as_ref(),
            LogicalPlan::Filter(f) => {
                filtered = true;
                node = f.input.as_ref();
            }
            LogicalPlan::TableScan(scan) => {
                return filtered || !scan.filters.is_empty();
            }
            _ => return false,
        }
    }
}

fn supported_type(plan: &LogicalPlan, key: &Column) -> bool {
    plan.schema()
        .field_from_column(key)
        .is_ok_and(|f| f.data_type().is_integer())
}

/// The partitioned listing tables and partition columns that `column` of
/// `plan` comes from, or `None` if it does not come only from partition
/// columns.
fn partition_sources(
    plan: &LogicalPlan,
    column: &Column,
) -> Result<Option<Vec<PartitionSource>>> {
    let Ok(index) = plan.schema().index_of_column(column) else {
        return Ok(None);
    };
    match plan {
        LogicalPlan::TableScan(scan) => {
            let Ok(provider) = source_as_provider(&scan.source) else {
                return Ok(None);
            };
            let Some(table) = provider.downcast_ref::<ListingTable>() else {
                return Ok(None);
            };
            let name = scan.projected_schema.field(index).name();
            if !table
                .options()
                .table_partition_cols
                .iter()
                .any(|(c, _)| c == name)
            {
                return Ok(None);
            }
            Ok(Some(vec![PartitionSource {
                table: Arc::clone(&provider),
                column: name.clone(),
            }]))
        }
        LogicalPlan::Projection(p) => {
            // A column, or an expression of one column such as the cast that
            // maps a NULL partition's directory name to NULL.
            let expr = &p.expr[index];
            let refs = expr.column_refs();
            if refs.len() != 1 || expr.is_volatile() {
                return Ok(None);
            }
            let input_column = (*refs.iter().next().unwrap()).clone();
            partition_sources(&p.input, &input_column)
        }
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::SubqueryAlias(_) => {
            let input = plan.inputs()[0];
            let input_column = Column::from(input.schema().qualified_field(index));
            partition_sources(input, &input_column)
        }
        LogicalPlan::Join(join) => {
            if join.left.schema().has_column(column) {
                partition_sources(&join.left, column)
            } else if join.right.schema().has_column(column) {
                partition_sources(&join.right, column)
            } else {
                Ok(None)
            }
        }
        LogicalPlan::Union(union) => {
            let mut out = vec![];
            for input in &union.inputs {
                let input_column = Column::from(input.schema().qualified_field(index));
                match partition_sources(input, &input_column)? {
                    Some(sources) => out.extend(sources),
                    None => return Ok(None),
                }
            }
            Ok(Some(out))
        }
        _ => Ok(None),
    }
}

/// The distinct non-null key values of `dimension`, or `None` when it is
/// estimated above `threshold` rows or has more than [`MAX_DIMENSION_VALUES`].
async fn dimension_values(
    state: &SessionState,
    dimension: &Dimension,
    threshold: usize,
) -> Result<Option<BTreeSet<i64>>> {
    match estimated_rows(state, &dimension.plan).await? {
        Some(rows) if rows <= threshold => {}
        _ => return Ok(None),
    }
    let key = Expr::Column(dimension.key.clone());
    let distinct = LogicalPlanBuilder::from(dimension.plan.clone())
        .filter(key.clone().is_not_null())?
        .aggregate(vec![key], Vec::<Expr>::new())?
        .limit(0, Some(MAX_DIMENSION_VALUES + 1))?
        .build()?;
    let distinct = state.optimize(&distinct)?;
    let physical = DefaultPhysicalPlanner::default()
        .create_physical_plan(&distinct, state)
        .await?;
    let batches = collect(physical, state.task_ctx()).await?;
    let mut values = BTreeSet::new();
    for batch in batches {
        let column = cast(batch.column(0), &DataType::Int64)?;
        let column = column.as_primitive::<Int64Type>();
        values.extend(column.iter().flatten());
    }
    if values.len() > MAX_DIMENSION_VALUES {
        return Ok(None);
    }
    Ok(Some(values))
}

/// The integer values of `source`'s partition column that name a partition,
/// read from the table's file listing (which the scan then reuses from the
/// listing cache).
async fn partition_values(
    state: &SessionState,
    source: &PartitionSource,
) -> Result<BTreeSet<i64>> {
    let prefix = format!("{}=", source.column);
    let table = source.listing_table();
    let extension = table.options().file_extension.clone();
    let mut values = BTreeSet::new();
    for table_path in table.table_paths() {
        let store = state.runtime_env().object_store(table_path)?;
        let session: &dyn Session = state;
        let mut files = table_path
            .list_all_files(session, store.as_ref(), &extension)
            .await?;
        let mut seen: HashSet<String> = HashSet::new();
        while let Some(file) = files.try_next().await? {
            let Some(dirs) = table_path.strip_prefix(&file.location) else {
                continue;
            };
            for dir in dirs {
                if let Some(value) = dir.strip_prefix(&prefix)
                    && seen.insert(value.to_string())
                    && let Ok(value) = value.parse::<i64>()
                {
                    values.insert(value);
                }
            }
        }
    }
    Ok(values)
}

/// Inclusive ranges that cover `kept` and no other value of `domain` (each run
/// of `kept` values with no other `domain` value between them is one range),
/// merged across the smallest gaps down to [`MAX_RANGES`]. Returned flat as
/// `[lo0, hi0, lo1, hi1, ...]`; empty when nothing is kept.
fn ranges_over(kept: &[i64], domain: &BTreeSet<i64>) -> Vec<i64> {
    let kept_set: HashSet<i64> = kept.iter().copied().collect();
    // Runs over the domain's order.
    let mut runs: Vec<(i64, i64)> = vec![];
    let mut open: Option<(i64, i64)> = None;
    for &v in domain {
        if kept_set.contains(&v) {
            open = Some(match open {
                Some((lo, _)) => (lo, v),
                None => (v, v),
            });
        } else if let Some(run) = open.take() {
            runs.push(run);
        }
    }
    if let Some(run) = open {
        runs.push(run);
    }
    // Merge across the gaps that hold the fewest domain values.
    while runs.len() > MAX_RANGES {
        let (i, _) = runs
            .windows(2)
            .enumerate()
            .map(|(i, w)| (i, domain.range(w[0].1 + 1..w[1].0).count()))
            .min_by_key(|(_, gap)| *gap)
            .unwrap();
        runs[i].1 = runs[i + 1].1;
        runs.remove(i + 1);
    }
    runs.into_iter().flat_map(|(lo, hi)| [lo, hi]).collect()
}

/// `column` within the ranges, as literals of `data_type`; `false` when there
/// are none. `None` if a bound does not fit `data_type`.
fn range_predicate(
    column: &Column,
    ranges: &[i64],
    data_type: &DataType,
) -> Result<Option<Expr>> {
    if ranges.is_empty() {
        return Ok(Some(lit(false)));
    }
    let value = |v: i64| ScalarValue::Int64(Some(v)).cast_to(data_type).ok().map(lit);
    let col = Expr::Column(column.clone());
    let mut terms = vec![];
    for pair in ranges.chunks(2) {
        let (Some(lo), Some(hi)) = (value(pair[0]), value(pair[1])) else {
            return Ok(None);
        };
        terms.push(if pair[0] == pair[1] {
            col.clone().eq(lo)
        } else {
            and(col.clone().gt_eq(lo), col.clone().lt_eq(hi))
        });
    }
    Ok(terms.into_iter().reduce(or))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_cover_runs_over_the_domain() {
        // A missing domain value (5) does not split a run; a rejected one does.
        let domain: BTreeSet<i64> = [1, 2, 3, 4, 6, 7, 8, 9].into_iter().collect();
        assert_eq!(ranges_over(&[2, 3, 4, 6, 8], &domain), vec![2, 6, 8, 8]);
        assert_eq!(ranges_over(&[], &domain), Vec::<i64>::new());
    }

    #[test]
    fn ranges_merge_across_the_smallest_gaps() {
        let domain: BTreeSet<i64> = (0..200).collect();
        // Every other value: 100 runs of one value each.
        let kept: Vec<i64> = (0..200).step_by(2).collect();
        let ranges = ranges_over(&kept, &domain);
        assert_eq!(ranges.len(), MAX_RANGES * 2);
        assert_eq!(ranges[0], 0);
        assert_eq!(*ranges.last().unwrap(), 198);
        // Still covers every kept value.
        for v in kept {
            assert!(ranges.chunks(2).any(|r| r[0] <= v && v <= r[1]));
        }
    }

    #[test]
    fn range_predicate_is_false_without_ranges() -> Result<()> {
        let c = Column::from_name("p");
        assert_eq!(
            range_predicate(&c, &[], &DataType::Int32)?,
            Some(lit(false))
        );
        let p = range_predicate(&c, &[1, 1, 3, 5], &DataType::Int32)?.unwrap();
        assert_eq!(
            p.to_string(),
            "p = Int32(1) OR p >= Int32(3) AND p <= Int32(5)"
        );
        Ok(())
    }

    use crate::config::BALLISTA_DYNAMIC_PARTITION_PRUNING;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::dataframe::DataFrameWriteOptions;
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::{
        ListingOptions, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// `fact` is partitioned by `p` in 1..=20; `dim` has keys 1..=40, of which
    /// `d_attr = 1` selects 1, 5, 9, ... Returns the context and the query.
    async fn fixture(dir: &std::path::Path) -> Result<SessionContext> {
        let writer = SessionContext::new();
        writer
            .sql(
                "SELECT CAST(v AS INT) AS k, CAST(v % 20 + 1 AS INT) AS p \
                 FROM generate_series(1, 400) AS t(v)",
            )
            .await?
            .write_parquet(
                dir.join("fact").to_str().unwrap(),
                DataFrameWriteOptions::new().with_partition_by(vec!["p".into()]),
                None,
            )
            .await?;
        writer
            .sql(
                "SELECT CAST(v AS INT) AS d_key, CAST(v % 4 AS INT) AS d_attr \
                 FROM generate_series(1, 40) AS t(v)",
            )
            .await?
            .write_parquet(
                dir.join("dim/dim.parquet").to_str().unwrap(),
                DataFrameWriteOptions::new(),
                None,
            )
            .await?;

        let config = SessionConfig::new_with_ballista().with_target_partitions(4);
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        let url = ListingTableUrl::parse(dir.join("fact").to_str().unwrap())?;
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_table_partition_cols(vec![("p".into(), DataType::Int32)]);
        let schema = options.infer_schema(&ctx.state(), &url).await?;
        let table = ListingTable::try_new(
            ListingTableConfig::new(url)
                .with_listing_options(options)
                .with_schema(schema),
        )?;
        ctx.register_table("fact", Arc::new(table))?;
        ctx.register_parquet(
            "dim",
            dir.join("dim").to_str().unwrap(),
            Default::default(),
        )
        .await?;
        Ok(ctx)
    }

    const QUERY: &str = "SELECT count(*) AS n, sum(k) AS s FROM fact \
                         JOIN dim ON p = d_key WHERE d_attr = 1";

    fn fact_files(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let mut files = 0;
        plan.apply(|node| {
            if let Some(source) = node.downcast_ref::<DataSourceExec>()
                && let Some(config) =
                    source.data_source().downcast_ref::<FileScanConfig>()
            {
                let n: usize = config.file_groups.iter().map(|g| g.len()).sum();
                if config
                    .file_groups
                    .iter()
                    .flat_map(|g| g.iter())
                    .any(|f| f.object_meta.location.as_ref().contains("/fact/"))
                {
                    files += n;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        files
    }

    #[tokio::test]
    async fn prunes_partitions_without_changing_the_result() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = fixture(dir.path()).await?;
        let state = ctx.state();
        let plan = ctx.sql(QUERY).await?.into_unoptimized_plan();

        let pruned = apply_dynamic_partition_pruning(&state, &plan).await?;
        assert_ne!(pruned, plan, "expected a pruning filter");

        let unpruned_physical = state.create_physical_plan(&plan).await?;
        let pruned_physical = state.create_physical_plan(&pruned).await?;
        assert_eq!(20, fact_files(&unpruned_physical));
        // d_attr = 1 keeps keys 1, 5, 9, 13, 17 (and 21.. outside the table).
        assert_eq!(5, fact_files(&pruned_physical));

        let expected =
            pretty_format_batches(&collect(unpruned_physical, state.task_ctx()).await?)?
                .to_string();
        let actual =
            pretty_format_batches(&collect(pruned_physical, state.task_ctx()).await?)?
                .to_string();
        assert_eq!(expected, actual);
        Ok(())
    }

    #[tokio::test]
    async fn leaves_the_plan_alone_when_disabled() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = fixture(dir.path()).await?;
        ctx.sql(&format!("SET {BALLISTA_DYNAMIC_PARTITION_PRUNING} = false"))
            .await?
            .collect()
            .await?;
        let state = ctx.state();
        let plan = ctx.sql(QUERY).await?.into_unoptimized_plan();
        assert_eq!(plan, apply_dynamic_partition_pruning(&state, &plan).await?);
        Ok(())
    }

    #[tokio::test]
    async fn does_not_prune_a_left_join() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = fixture(dir.path()).await?;
        let state = ctx.state();
        let plan = ctx
            .sql(
                "SELECT count(*) FROM fact LEFT JOIN \
                 (SELECT * FROM dim WHERE d_attr = 1) d ON p = d_key",
            )
            .await?
            .into_unoptimized_plan();
        let pruned = apply_dynamic_partition_pruning(&state, &plan).await?;
        let physical = state.create_physical_plan(&pruned).await?;
        assert_eq!(20, fact_files(&physical));
        Ok(())
    }
}
