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

//! Queries Iceberg tables through a scheduler's Flight SQL frontend, as a SQL
//! client with no catalog of its own does.

mod common;

#[cfg(test)]
mod flight_sql {
    use std::error::Error;
    use std::sync::Arc;

    use arrow_flight::sql::client::FlightSqlServiceClient;
    use ballista_core::config::TaskSchedulingPolicy;
    use ballista_core::serde::BallistaCodec;
    use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
    use ballista_executor::executor_process::ExecutorProcessConfig;
    use std::collections::HashMap;

    use ballista_core::extension::SessionConfigExt;
    use ballista_iceberg::{
        ExecutorProcessConfigExt, IcebergOptions, SchedulerConfigExt,
    };
    use ballista_scheduler::cluster::BallistaCluster;
    use ballista_scheduler::config::SchedulerConfig;
    use ballista_scheduler::scheduler_process::{
        create_scheduler, start_grpc_service_with_listener,
    };
    use ballista_scheduler::scheduler_server::SchedulerServer;
    use datafusion::arrow::array::RecordBatch;
    use datafusion::catalog::{CatalogProvider, TableProvider};
    use datafusion::common::TableReference;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion::{assert_batches_eq, assert_batches_sorted_eq};
    use datafusion_proto::physical_plan::DefaultPhysicalProtoConverter;
    use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
    use futures::TryStreamExt;
    use iceberg_datafusion::IcebergCatalogProvider;
    use iceberg_datafusion::read::IcebergDataSource;
    use iceberg_datafusion::{IcebergTableProvider, IcebergTableSource};
    use tonic::transport::Channel;

    use crate::common::{
        LocalStorageCodec, decoded_file_io_props, holds_secret, iceberg_state_with,
        insert, memory_catalog, with_secret,
    };

    type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

    #[tokio::test]
    async fn should_query_scheduler_catalogs_from_a_sql_client() -> Result {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        insert(&catalog, "(1, 'a'), (2, NULL)").await;
        let mount = IcebergCatalogProvider::catalog_builder(catalog.clone())
            .build()
            .await?;
        let catalogs = vec![("iceberg".to_string(), Arc::new(mount) as _)];
        let mut client = start_cluster(catalogs, &IcebergOptions::default()).await?;

        let query = "SELECT * FROM iceberg.ns.t ORDER BY id";
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "| 2  |      |",
            "+----+------+",
        ];
        assert_batches_eq!(expected, &run(&mut client, query).await?);

        insert(&catalog, "(3, 'c')").await;
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "| 2  |      |",
            "| 3  | c    |",
            "+----+------+",
        ];
        assert_batches_eq!(expected, &run(&mut client, query).await?);

        Ok(())
    }

    #[tokio::test]
    async fn should_query_with_a_file_io_codec() -> Result {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        insert(&catalog, "(1, 'a'), (2, NULL)").await;
        let mount = IcebergCatalogProvider::catalog_builder(catalog.clone())
            .build()
            .await?;
        let catalogs = vec![("iceberg".to_string(), Arc::new(mount) as _)];
        let options =
            IcebergOptions::default().with_file_io_codec(Arc::new(LocalStorageCodec));
        let mut client = start_cluster(catalogs, &options).await?;

        let query = "SELECT * FROM iceberg.ns.t ORDER BY id";
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "| 2  |      |",
            "+----+------+",
        ];
        assert_batches_eq!(expected, &run(&mut client, query).await?);

        Ok(())
    }

    /// Sends a table from a client to a scheduler, and a scan from the
    /// scheduler to an executor, each with the codecs `with_iceberg_options`
    /// gives it.
    #[tokio::test]
    async fn should_keep_storage_credentials_out_of_plans() -> Result {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        let table = with_secret(insert(&catalog, "(1, 'a'), (2, 'b')").await);
        let provider: Arc<dyn TableProvider> =
            Arc::new(IcebergTableProvider::from_table(table, None)?);
        let codec =
            IcebergOptions::default().with_file_io_codec(Arc::new(LocalStorageCodec));

        let without = send(provider.clone(), &IcebergOptions::default()).await?;
        let with = send(provider, &codec).await?;

        // Without a codec, both plans carry the FileIO's properties, credential
        // included.
        assert_eq!(
            (without.table_holds_secret, without.scan_holds_secret),
            (true, true)
        );
        assert_eq!(
            (with.table_holds_secret, with.scan_holds_secret),
            (false, false)
        );
        assert_eq!(with.table_props, decoded_file_io_props());
        assert_eq!(with.scan_props, decoded_file_io_props());
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "| 2  | b    |",
            "+----+------+",
        ];
        assert_batches_sorted_eq!(expected, &with.rows);

        Ok(())
    }

    /// What [`send`] observed.
    struct Sent {
        table_holds_secret: bool,
        scan_holds_secret: bool,
        /// The decoded table's storage properties, on the scheduler.
        table_props: HashMap<String, String>,
        /// The decoded scan's storage properties, on the executor.
        scan_props: HashMap<String, String>,
        /// What the decoded scan reads.
        rows: Vec<RecordBatch>,
    }

    /// Sends `provider` from a client to a scheduler, and a scan of it to an
    /// executor, all three readied with `options`.
    async fn send(
        provider: Arc<dyn TableProvider>,
        options: &IcebergOptions,
    ) -> Result<Sent> {
        let client = SessionContext::new_with_state(iceberg_state_with(
            SessionConfig::new(),
            options,
        ));
        let no_catalogs = Vec::<(String, Arc<dyn CatalogProvider>)>::new();
        let scheduler =
            SchedulerConfig::default().with_iceberg_options(no_catalogs, options);
        let executor = ExecutorProcessConfig::default().with_iceberg_options(options);
        let t = TableReference::bare("t");

        let mut table_bytes = Vec::new();
        client
            .state()
            .config()
            .ballista_logical_extension_codec()
            .try_encode_table_provider(&t, provider.clone(), &mut table_bytes)?;
        let table = scheduler
            .override_logical_codec
            .expect("set by with_iceberg_options")
            .try_decode_table_provider(
                &table_bytes,
                &t,
                provider.schema(),
                &client.task_ctx(),
            )?;
        let Some(IcebergTableSource::Static { table, .. }) = table
            .downcast_ref::<IcebergTableProvider>()
            .map(IcebergTableProvider::source)
        else {
            return Err("decoded table isn't a static Iceberg table".into());
        };
        let table_props = table.file_io().config().props().clone();

        // The scheduler plans a scan of the table as the client sent it.
        let scan = provider.scan(&client.state(), None, &[], None).await?;
        let mut scan_bytes = Vec::new();
        scheduler
            .override_physical_codec
            .expect("set by with_iceberg_options")
            .try_encode(scan, &mut scan_bytes, &DefaultPhysicalProtoConverter {})?;
        let scan = executor
            .override_physical_codec
            .expect("set by with_iceberg_options")
            .try_decode(
                &scan_bytes,
                &[],
                &client.task_ctx(),
                &DefaultPhysicalProtoConverter {},
            )?;
        let scan_props = scan
            .downcast_ref::<DataSourceExec>()
            .and_then(|exec| exec.data_source().downcast_ref::<IcebergDataSource>())
            .ok_or("decoded scan isn't an Iceberg scan")?
            .file_io()
            .config()
            .props()
            .clone();

        Ok(Sent {
            table_holds_secret: holds_secret(&table_bytes),
            scan_holds_secret: holds_secret(&scan_bytes),
            table_props,
            scan_props,
            rows: collect(scan, client.task_ctx()).await?,
        })
    }

    /// Starts a scheduler serving Flight SQL with `catalogs` mounted, plus one
    /// executor, both readied with `options`, and returns a Flight SQL client
    /// connected to it.
    async fn start_cluster(
        catalogs: Vec<(String, Arc<dyn CatalogProvider>)>,
        options: &IcebergOptions,
    ) -> Result<FlightSqlServiceClient<Channel>> {
        let config = SchedulerConfig::default()
            .with_scheduler_policy(TaskSchedulingPolicy::PullStaged)
            .with_flight_sql(true)
            .with_iceberg_options(catalogs, options);
        let cluster = BallistaCluster::new_from_config(&config).await?;
        let scheduler: SchedulerServer<LogicalPlanNode, PhysicalPlanNode> =
            create_scheduler(cluster, Arc::new(config)).await?;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        tokio::spawn(start_grpc_service_with_listener(listener, scheduler));

        let channel = Channel::from_shared(url)?.connect().await?;
        let executor = ExecutorProcessConfig::default().with_iceberg_options(options);
        let codec = BallistaCodec::new(
            executor
                .override_logical_codec
                .expect("set by with_iceberg"),
            executor
                .override_physical_codec
                .expect("set by with_iceberg"),
        );
        ballista_executor::new_standalone_executor(
            SchedulerGrpcClient::new(channel.clone()),
            2,
            codec,
        )
        .await?;
        let mut client = FlightSqlServiceClient::new(channel);
        client.handshake("anonymous", "").await?;
        Ok(client)
    }

    async fn run(
        client: &mut FlightSqlServiceClient<Channel>,
        query: &str,
    ) -> Result<Vec<RecordBatch>> {
        let info = client.execute(query.to_string(), None).await?;
        let mut batches = Vec::new();
        for endpoint in info.endpoint {
            let ticket = endpoint.ticket.ok_or("endpoint has no ticket")?;
            batches.extend(client.do_get(ticket).await?.try_collect::<Vec<_>>().await?);
        }
        Ok(batches)
    }
}
