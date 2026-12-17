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

//! Encodes and decodes plans with the Iceberg codecs, as Ballista does between
//! client, scheduler and executors, and restricts scans to a task's partitions,
//! as the scheduler does.

mod common;

#[cfg(test)]
mod iceberg_nodes {
    use std::sync::Arc;

    use ballista_core::extension::SessionConfigExt;
    use ballista_iceberg::{IcebergOptions, register_iceberg};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::TableProvider;
    use datafusion::common::{Result, TableReference};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::{
        ExecutionPlan, collect, collect_partitioned, displayable,
    };
    use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
    use datafusion::{assert_batches_eq, assert_batches_sorted_eq};
    use datafusion_proto::bytes::{
        logical_plan_from_bytes_with_extension_codec,
        logical_plan_to_bytes_with_extension_codec,
    };
    use datafusion_proto::physical_plan::DefaultPhysicalProtoConverter;
    use iceberg::inspect::MetadataTableType;
    use iceberg::table::StaticTable;
    use iceberg_datafusion::metadata::IcebergMetadataTableProvider;
    use iceberg_datafusion::{
        DataFileConcurrencyLimit, IcebergDataFusionConfig, IcebergTableProvider,
        IcebergTableSource, to_datafusion_error,
    };

    use crate::common::{
        LocalStorageCodec, catalog_table, iceberg_state, iceberg_state_with, insert,
        memory_catalog,
    };

    /// A Ballista client session readied for Iceberg, with `target_partitions`.
    fn session(target_partitions: usize) -> SessionContext {
        let config = SessionConfig::new().with_target_partitions(target_partitions);
        SessionContext::new_with_state(iceberg_state(config))
    }

    /// `provider` as the scheduler receives it from the client.
    fn send_table(
        ctx: &SessionContext,
        provider: Arc<dyn TableProvider>,
    ) -> Result<Arc<dyn TableProvider>> {
        let codec = ctx.state().config().ballista_logical_extension_codec();
        let table = TableReference::bare("t");
        let schema = provider.schema();
        let mut buf = Vec::new();
        codec.try_encode_table_provider(&table, provider, &mut buf)?;
        codec.try_decode_table_provider(&buf, &table, schema, &ctx.task_ctx())
    }

    /// `plan` as an executor receives it from the scheduler.
    fn send_plan(
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The session's codecs: Ballista's, then Iceberg's.
        let codec = ctx.state().config().ballista_physical_extension_codec();
        let mut buf = Vec::new();
        codec.try_encode(plan, &mut buf, &DefaultPhysicalProtoConverter {})?;
        codec.try_decode(
            &buf,
            &[],
            &ctx.task_ctx(),
            &DefaultPhysicalProtoConverter {},
        )
    }

    fn one_line(plan: &Arc<dyn ExecutionPlan>) -> String {
        displayable(plan.as_ref()).one_line().to_string()
    }

    /// Commits `(1, 'a')`, `(2, 'b')` and `(3, 'c')` one at a time, so `ns.t`
    /// holds three files, and returns it scanned as the scheduler plans it, in
    /// `ctx`.
    async fn three_file_scan(
        dir: &std::path::Path,
        ctx: &SessionContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let catalog = memory_catalog(dir).await;
        insert(&catalog, "(1, 'a')").await;
        insert(&catalog, "(2, 'b')").await;
        let table = insert(&catalog, "(3, 'c')").await;
        let provider = IcebergTableProvider::from_table(table, None)?;
        send_table(ctx, Arc::new(provider))?
            .scan(&ctx.state(), None, &[], None)
            .await
    }

    /// Each partition's rows, as a table.
    fn partitions(result: &[Vec<RecordBatch>]) -> Vec<String> {
        result
            .iter()
            .map(|batches| pretty_format_batches(batches).unwrap().to_string())
            .collect()
    }

    /// `rows` of `ns.t`, as a table.
    fn id_name(rows: &[&str]) -> String {
        let border = "+----+------+";
        [border, "| id | name |", border]
            .into_iter()
            .chain(rows.iter().copied())
            .chain([border])
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[tokio::test]
    async fn should_keep_scan_snapshot_projection_filter_and_fetch() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let first = insert(&catalog, "(1, 'a'), (2, 'b'), (3, 'c')").await;
        let first = first.metadata().current_snapshot_id().unwrap();
        let table = insert(&catalog, "(4, 'd')").await;
        let provider = IcebergTableProvider::from_table(table, Some(first))?;
        let ctx = session(4);
        let filters = [col("id").gt(lit(1))];
        let scan = send_table(&ctx, Arc::new(provider))?
            .scan(&ctx.state(), Some(&[1]), &filters, Some(1))
            .await?;

        let decoded = send_plan(&ctx, scan)?;

        // The first snapshot holds one file, the table two.
        assert_eq!(
            one_line(&decoded),
            "DataSourceExec: format=iceberg, projection=[name], provider=eager, \
             planned_files=1, predicates=[id > 1], fetch=1\n"
        );
        let result = collect(decoded, ctx.task_ctx()).await?;
        let expected = ["+------+", "| name |", "+------+", "| b    |", "+------+"];
        assert_batches_eq!(expected, &result);

        Ok(())
    }

    #[test]
    fn should_turn_on_eager_file_planning_and_keep_other_iceberg_options() {
        let mut iceberg = IcebergDataFusionConfig::default();
        iceberg.execution.eager_file_planning = false;
        iceberg.execution.data_file_concurrency_limit =
            DataFileConcurrencyLimit::Fixed(4);
        let config = SessionConfig::new().with_option_extension(iceberg.clone());
        let state = SessionStateBuilder::new().with_config(config).build();

        let state = register_iceberg(state);

        iceberg.execution.eager_file_planning = true;
        // It has no `PartialEq`.
        let registered = state
            .config()
            .options()
            .extensions
            .get::<IcebergDataFusionConfig>();
        assert_eq!(format!("{registered:?}"), format!("{:?}", Some(&iceberg)));
    }

    #[tokio::test]
    async fn should_deal_a_scans_files_to_its_partitions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = session(2);

        let decoded = send_plan(&ctx, three_file_scan(dir.path(), &ctx).await?)?;

        assert_eq!(
            one_line(&decoded),
            "DataSourceExec: format=iceberg, projection=[id, name], provider=eager, \
             planned_files=3\n"
        );
        // Three files dealt in turn to two partitions. Which file goes where
        // varies: iceberg-rust lists them in no fixed order.
        let result = collect_partitioned(decoded, ctx.task_ctx()).await?;
        let rows = |batches: &Vec<RecordBatch>| -> usize {
            batches.iter().map(RecordBatch::num_rows).sum()
        };
        assert_eq!(result.iter().map(rows).collect::<Vec<_>>(), [2, 1]);
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "| 2  | b    |",
            "| 3  | c    |",
            "+----+------+",
        ];
        assert_batches_sorted_eq!(expected, &result.concat());

        Ok(())
    }

    #[tokio::test]
    async fn should_restrict_eager_scans_to_a_tasks_partitions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ctx = session(3);
        let scan = three_file_scan(dir.path(), &ctx).await?;
        let resolver = ctx
            .state()
            .config()
            .ballista_partition_sliceable_resolver()
            .unwrap();
        // Each partition holds one of the files, in no fixed order.
        let whole = partitions(&collect_partitioned(scan.clone(), ctx.task_ctx()).await?);
        let mut sorted = whole.clone();
        sorted.sort();
        assert_eq!(
            sorted,
            [
                id_name(&["| 1  | a    |"]),
                id_name(&["| 2  | b    |"]),
                id_name(&["| 3  | c    |"]),
            ]
        );

        let restricted = resolver
            .restrict_to_partitions(&scan, vec![], &[2, 0])
            .unwrap()?;
        let decoded = send_plan(&ctx, restricted)?;

        assert_eq!(
            one_line(&decoded),
            "DataSourceExec: format=iceberg, projection=[id, name], provider=eager, \
             planned_files=2\n"
        );
        let result = collect_partitioned(decoded, ctx.task_ctx()).await?;
        assert_eq!(partitions(&result), [whole[2].clone(), whole[0].clone()]);

        Ok(())
    }

    #[tokio::test]
    async fn should_pin_catalog_tables_when_planned() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let ctx = SessionContext::new_with_state(iceberg_state(SessionConfig::new()));
        ctx.register_table("t", Arc::new(catalog_table(&catalog).await))?;
        let codec = ctx.state().config().ballista_logical_extension_codec();
        let send = async |sql: &str| {
            let plan = ctx.state().create_logical_plan(sql).await?;
            logical_plan_to_bytes_with_extension_codec(&plan, codec.as_ref())
        };

        insert(&catalog, "(1, 'a')").await;
        let select = send("SELECT a.id, b.name FROM t a CROSS JOIN t b").await?;
        let insert_c = send("INSERT INTO t VALUES (3, 'c')").await?;
        insert(&catalog, "(2, 'b')").await;

        let run = async |bytes: &[u8]| {
            let plan = logical_plan_from_bytes_with_extension_codec(
                bytes,
                &ctx.task_ctx(),
                codec.as_ref(),
            )?;
            ctx.execute_logical_plan(plan).await?.collect().await
        };
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "+----+------+",
        ];
        assert_batches_eq!(expected, &run(&select).await?);
        assert_eq!(
            run(&insert_c).await.unwrap_err().to_string(),
            "This feature is not implemented: Write operations are not supported on a \
             detached Iceberg table"
        );

        Ok(())
    }

    #[tokio::test]
    async fn should_keep_whether_a_table_is_readonly() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let table = insert(&catalog, "(1, 'a')").await;
        let static_table = StaticTable::from_metadata_file(
            table.metadata_location().unwrap(),
            table.identifier().clone(),
            table.file_io().clone(),
        )
        .await
        .map_err(to_datafusion_error)?
        .into_table();
        let ctx = session(1);
        let readonly = |table| -> Result<Option<bool>> {
            let provider = IcebergTableProvider::from_table(table, None)?;
            let sent = send_table(&ctx, Arc::new(provider))?;
            Ok(
                match sent
                    .downcast_ref::<IcebergTableProvider>()
                    .map(IcebergTableProvider::source)
                {
                    Some(IcebergTableSource::Static { table, .. }) => {
                        Some(table.readonly())
                    }
                    _ => None,
                },
            )
        };

        assert_eq!(
            [readonly(table)?, readonly(static_table)?],
            [Some(false), Some(true)]
        );

        Ok(())
    }

    #[tokio::test]
    async fn should_refuse_a_table_decoded_with_another_schema() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let table = insert(&catalog, "(1, 'a')").await;
        let ctx = session(1);
        let codec = ctx.state().config().ballista_logical_extension_codec();
        let t = TableReference::bare("t");
        let mut buf = Vec::new();
        let provider = Arc::new(IcebergTableProvider::from_table(table, None)?);
        codec.try_encode_table_provider(&t, provider, &mut buf)?;

        let error = codec
            .try_decode_table_provider(
                &buf,
                &t,
                Arc::new(Schema::empty()),
                &ctx.task_ctx(),
            )
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Execution error: Iceberg table t decoded with another schema than it was \
             planned with: run the same ballista-iceberg on client and scheduler"
        );

        Ok(())
    }

    #[tokio::test]
    async fn should_refuse_a_table_sent_with_a_file_io_codec_it_lacks() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let table = insert(&catalog, "(1, 'a')").await;
        let options =
            IcebergOptions::default().with_file_io_codec(Arc::new(LocalStorageCodec));
        let client = iceberg_state_with(SessionConfig::new(), &options);
        let t = TableReference::bare("t");
        let provider = Arc::new(IcebergTableProvider::from_table(table, None)?);
        let schema = provider.schema();
        let mut buf = Vec::new();
        client
            .config()
            .ballista_logical_extension_codec()
            .try_encode_table_provider(&t, provider, &mut buf)?;

        let ctx = session(1);
        let error = ctx
            .state()
            .config()
            .ballista_logical_extension_codec()
            .try_decode_table_provider(&buf, &t, schema, &ctx.task_ctx())
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Execution error: The encoded Iceberg table needs a FileIOCodec to decode \
             its storage access: set the same IcebergOptions on the client and the \
             scheduler"
        );

        Ok(())
    }

    #[test]
    fn should_keep_the_session_id() {
        let state = SessionStateBuilder::new()
            .with_session_id("session_0".to_string())
            .build();

        assert_eq!(register_iceberg(state).session_id(), "session_0");
    }

    #[tokio::test]
    async fn should_refuse_unpinned_and_metadata_tables() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let table = insert(&catalog, "(1, 'a')").await;
        // The session's codecs: Ballista's, then Iceberg's.
        let codec = session(1)
            .state()
            .config()
            .ballista_logical_extension_codec();
        let encode = |provider: Arc<dyn TableProvider>| {
            codec
                .try_encode_table_provider(
                    &TableReference::bare("t"),
                    provider,
                    &mut Vec::new(),
                )
                .unwrap_err()
                .to_string()
        };

        assert_eq!(
            encode(Arc::new(catalog_table(&catalog).await)),
            "Execution error: no composed codec could encode it: codec 0: This feature is \
             not implemented: LogicalExtensionCodec is not provided; codec 1: Execution \
             error: Iceberg table t is catalog-backed but wasn't pinned to a version: \
             build the client's session with ballista_iceberg::register_iceberg"
        );
        assert_eq!(
            encode(Arc::new(IcebergMetadataTableProvider::try_new(
                table,
                MetadataTableType::Snapshots
            )?)),
            "Execution error: no composed codec could encode it: codec 0: This feature is \
             not implemented: LogicalExtensionCodec is not provided; codec 1: This \
             feature is not implemented: Iceberg metadata table t isn't supported on \
             Ballista yet"
        );

        Ok(())
    }
}

#[cfg(test)]
mod other_nodes {
    use std::sync::Arc;

    use ballista_core::execution_plans::plan_algebra::PartitionSliceableResolver;
    use ballista_core::extension::SessionConfigExt;
    use ballista_iceberg::register_iceberg;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::catalog::TableProvider;
    use datafusion::common::{Result, TableReference};
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::execution::{SessionStateBuilder, TaskContext};
    use datafusion::logical_expr::{Extension, LogicalPlan};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
    use datafusion::prelude::SessionConfig;
    use datafusion_proto::logical_plan::LogicalExtensionCodec;
    use iceberg_datafusion::IcebergTableProvider;

    use crate::common::{insert, memory_catalog};

    /// A codec that encodes any table as `inner`, and decodes only that, to
    /// an empty table.
    #[derive(Debug)]
    struct Inner;

    impl LogicalExtensionCodec for Inner {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[LogicalPlan],
            _ctx: &TaskContext,
        ) -> Result<Extension> {
            unreachable!()
        }

        fn try_encode(&self, _node: &Extension, _buf: &mut Vec<u8>) -> Result<()> {
            unreachable!()
        }

        fn try_decode_table_provider(
            &self,
            buf: &[u8],
            _table_ref: &TableReference,
            schema: Arc<Schema>,
            _ctx: &TaskContext,
        ) -> Result<Arc<dyn TableProvider>> {
            assert_eq!(buf, b"inner");
            Ok(Arc::new(EmptyTable::new(schema)))
        }

        fn try_encode_table_provider(
            &self,
            _table_ref: &TableReference,
            _node: Arc<dyn TableProvider>,
            buf: &mut Vec<u8>,
        ) -> Result<()> {
            buf.extend_from_slice(b"inner");
            Ok(())
        }
    }

    /// A resolver that restricts each node it `knows` to an `EmptyExec`, and
    /// leaves the rest.
    #[derive(Debug)]
    struct EmptyResolver {
        knows: fn(&Arc<dyn ExecutionPlan>) -> bool,
    }

    impl PartitionSliceableResolver for EmptyResolver {
        fn restrict_to_partitions(
            &self,
            plan: &Arc<dyn ExecutionPlan>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
            partitions: &[usize],
        ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
            if !(self.knows)(plan) {
                return None;
            }
            let empty = EmptyExec::new(plan.schema()).with_partitions(partitions.len());
            Some(Ok(Arc::new(empty)))
        }
    }

    /// The resolver of a session readied with `register_iceberg` after
    /// `resolver`, and a scan of `ns.t` as that session plans it: three files,
    /// one in each of three partitions.
    async fn resolver_and_scan(
        dir: &std::path::Path,
        resolver: EmptyResolver,
    ) -> Result<(Arc<dyn PartitionSliceableResolver>, Arc<dyn ExecutionPlan>)> {
        let catalog = memory_catalog(dir).await;
        insert(&catalog, "(1, 'a')").await;
        insert(&catalog, "(2, 'b')").await;
        let table = insert(&catalog, "(3, 'c')").await;
        let config = SessionConfig::new()
            .with_target_partitions(3)
            .with_ballista_partition_sliceable_resolver(Arc::new(resolver));
        let state =
            register_iceberg(SessionStateBuilder::new().with_config(config).build());
        let scan = IcebergTableProvider::from_table(table, None)?
            .scan(&state, None, &[], None)
            .await?;
        let resolver = state
            .config()
            .ballista_partition_sliceable_resolver()
            .unwrap();
        Ok((resolver, scan))
    }

    /// `plan` restricted to `partitions` by `resolver`, as the restricted
    /// node's name and partition count: an `EmptyExec`'s display doesn't show
    /// its partitions.
    fn restrict(
        resolver: &dyn PartitionSliceableResolver,
        plan: Arc<dyn ExecutionPlan>,
        partitions: &[usize],
    ) -> Option<std::result::Result<(String, usize), String>> {
        let restricted = resolver.restrict_to_partitions(&plan, vec![], partitions)?;
        Some(
            restricted
                .map(|plan| {
                    let count = plan.output_partitioning().partition_count();
                    (plan.name().to_string(), count)
                })
                .map_err(|e| e.to_string()),
        )
    }

    // A static Iceberg table, which both codecs can encode, comes back as the
    // session codec's empty table.
    #[tokio::test]
    async fn should_keep_the_session_codecs_first() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let table = insert(&catalog, "(1, 'a')").await;
        let config =
            SessionConfig::new().with_ballista_logical_extension_codec(Arc::new(Inner));
        let state = SessionStateBuilder::new().with_config(config).build();
        let codec = register_iceberg(state)
            .config()
            .ballista_logical_extension_codec();
        let t = TableReference::bare("t");
        let provider = Arc::new(IcebergTableProvider::from_table(table, None)?);
        let schema = provider.schema();

        let mut buf = Vec::new();
        codec.try_encode_table_provider(&t, provider, &mut buf)?;
        let decoded = codec.try_decode_table_provider(
            &buf,
            &t,
            schema.clone(),
            &TaskContext::default(),
        )?;

        assert_eq!(
            format!("{decoded:?}"),
            format!("{:?}", EmptyTable::new(schema))
        );

        Ok(())
    }

    // Iceberg's resolver restricts the Iceberg scan the session's leaves, and
    // neither restricts the `PlaceholderRowExec`.
    #[tokio::test]
    async fn should_ask_icebergs_resolver_after_the_sessions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let session = EmptyResolver {
            knows: |plan| plan.is::<EmptyExec>(),
        };
        let (resolver, scan) = resolver_and_scan(dir.path(), session).await?;
        let schema = Arc::new(Schema::empty());
        let empty = Arc::new(EmptyExec::new(schema.clone()));
        let row = Arc::new(PlaceholderRowExec::new(schema));

        assert_eq!(
            [
                restrict(resolver.as_ref(), empty, &[3, 5]),
                restrict(resolver.as_ref(), scan, &[2, 0]),
                restrict(resolver.as_ref(), row, &[0]),
            ],
            [
                Some(Ok(("EmptyExec".to_string(), 2))),
                Some(Ok(("DataSourceExec".to_string(), 2))),
                None,
            ]
        );

        Ok(())
    }

    // An Iceberg scan, which both resolvers can restrict, comes back as the
    // session resolver's `EmptyExec`.
    #[tokio::test]
    async fn should_keep_the_session_resolver_first() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let session = EmptyResolver { knows: |_| true };
        let (resolver, scan) = resolver_and_scan(dir.path(), session).await?;

        assert_eq!(
            restrict(resolver.as_ref(), scan, &[2, 0]),
            Some(Ok(("EmptyExec".to_string(), 2)))
        );

        Ok(())
    }

    #[test]
    fn should_refuse_other_tables() {
        let schema = Arc::new(Schema::empty());
        let state = SessionStateBuilder::new().build();
        let codec = register_iceberg(state)
            .config()
            .ballista_logical_extension_codec();
        let error = codec
            .try_encode_table_provider(
                &TableReference::bare("t"),
                Arc::new(EmptyTable::new(schema)),
                &mut Vec::new(),
            )
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Execution error: no composed codec could encode it: codec 0: This feature is \
             not implemented: LogicalExtensionCodec is not provided; codec 1: This \
             feature is not implemented: t isn't an Iceberg table"
        );
    }
}
