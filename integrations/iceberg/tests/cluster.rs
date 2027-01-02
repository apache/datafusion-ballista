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

//! Scans an Iceberg table with a remote client, a scheduler and two
//! executors, talking over gRPC and Flight as separate processes would. Each
//! has codecs of its own, and only the client has the catalog. They all run in
//! this test's process and share its file system.

mod common;

#[cfg(test)]
mod cluster {
    use std::any::Any;
    use std::error::Error;
    use std::fmt;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    use ballista::prelude::{SessionConfigExt, SessionContextExt};
    use ballista_core::config::{
        BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK,
        BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY, TaskSchedulingPolicy,
    };
    use ballista_core::serde::BallistaCodec;
    use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
    use ballista_core::{ConfigProducer, RuntimeProducer};
    use ballista_executor::executor_process::ExecutorProcessConfig;
    use ballista_iceberg::{ExecutorProcessConfigExt, SchedulerConfigExt};
    use ballista_scheduler::cluster::BallistaCluster;
    use ballista_scheduler::config::SchedulerConfig;
    use ballista_scheduler::scheduler_process::{
        create_scheduler, start_grpc_service_with_listener,
    };
    use ballista_scheduler::scheduler_server::SchedulerServer;
    use datafusion::assert_batches_sorted_eq;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::{SessionStateBuilder, TaskContext};
    use datafusion::logical_expr::{AggregateUDF, ScalarUDF, WindowUDF};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_proto::physical_plan::{
        PhysicalExtensionCodec, PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
    use futures::TryStreamExt;
    use iceberg_datafusion::read::{EagerFileScanTaskProvider, IcebergDataSource};
    use tonic::transport::Channel;

    use crate::common::{catalog_table, iceberg_state, insert, memory_catalog};

    type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

    /// A scan of two files, split into one task per file, runs one task on
    /// each executor, and each executor reads only its own file.
    #[tokio::test]
    async fn should_split_a_scan_between_executors() -> Result {
        let dir = tempfile::tempdir()?;
        let catalog = memory_catalog(dir.path()).await;
        insert(&catalog, "(1, 'a')").await;
        let table = insert(&catalog, "(2, 'b')").await;

        let scheduler = start_scheduler().await?;
        let first = start_executor(scheduler).await?;
        let second = start_executor(scheduler).await?;

        let config = SessionConfig::new_with_ballista()
            .with_target_partitions(2)
            .set_str(BALLISTA_SCHEDULER_MAX_PARTITIONS_PER_TASK, "1");
        let ctx = SessionContext::remote_with_state(
            &format!("df://{scheduler}"),
            iceberg_state(config),
        )
        .await?;
        ctx.register_table("t", Arc::new(catalog_table(&catalog).await))?;

        let result = ctx.sql("SELECT id, name FROM t").await?.collect().await?;
        let expected = [
            "+----+------+",
            "| id | name |",
            "+----+------+",
            "| 1  | a    |",
            "| 2  | b    |",
            "+----+------+",
        ];
        assert_batches_sorted_eq!(expected, &result);

        let mut read = vec![first.files(), second.files()];
        read.sort();
        let mut files = table
            .scan()
            .build()?
            .plan_files()
            .await?
            .map_ok(|task| vec![task.data_file_path().to_string()])
            .try_collect::<Vec<_>>()
            .await?;
        files.sort();
        assert_eq!(read, files);

        Ok(())
    }

    /// Starts a push-staged scheduler readied with `with_iceberg`, and returns
    /// its address. It pushes each task to an executor with a free slot, so the
    /// two tasks of a stage go to two executors of one slot each.
    async fn start_scheduler() -> Result<SocketAddr> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        // Executors report their tasks' statuses to this address.
        let config = SchedulerConfig::default()
            .with_hostname(address.ip().to_string())
            .with_port(address.port())
            .with_scheduler_policy(TaskSchedulingPolicy::PushStaged)
            .with_iceberg(Vec::<(String, _)>::new());
        let cluster = BallistaCluster::new_from_config(&config).await?;
        let scheduler: SchedulerServer<LogicalPlanNode, PhysicalPlanNode> =
            create_scheduler(cluster, Arc::new(config)).await?;
        tokio::spawn(start_grpc_service_with_listener(listener, scheduler));
        Ok(address)
    }

    /// Starts an executor readied with `with_iceberg`, with one task slot so
    /// the scheduler can't give it both tasks of a stage, and registers it
    /// with the scheduler at `scheduler` before returning. The returned codec
    /// records the files of every Iceberg scan the executor decodes.
    async fn start_executor(scheduler: SocketAddr) -> Result<Arc<RecordingCodec>> {
        let executor = ExecutorProcessConfig::default().with_iceberg();
        let physical = Arc::new(RecordingCodec {
            inner: executor
                .override_physical_codec
                .expect("set by with_iceberg"),
            files: Mutex::default(),
        });
        let codec = BallistaCodec::new(
            executor
                .override_logical_codec
                .expect("set by with_iceberg"),
            physical.clone(),
        );

        // A standalone executor serves the tasks a scheduler pushes only when
        // its config says so; by default it polls for them.
        let config_producer: ConfigProducer = Arc::new(|| {
            SessionConfig::new_with_ballista().set_str(
                BALLISTA_STANDALONE_TASK_SCHEDULING_POLICY,
                &TaskSchedulingPolicy::PushStaged.to_string(),
            )
        });
        let state = SessionStateBuilder::new().with_default_features().build();
        let runtime = state.runtime_env().clone();
        let runtime_producer: RuntimeProducer = Arc::new(move |_| Ok(runtime.clone()));

        let channel = Channel::from_shared(format!("http://{scheduler}"))?
            .connect()
            .await?;
        ballista_executor::new_standalone_executor_from_builder(
            SchedulerGrpcClient::new(channel),
            1,
            config_producer,
            runtime_producer,
            codec,
            (&state).into(),
        )
        .await?;
        Ok(physical)
    }

    /// An executor's physical codec, recording the data files of every eager
    /// Iceberg scan it decodes.
    struct RecordingCodec {
        inner: Arc<dyn PhysicalExtensionCodec>,
        files: Mutex<Vec<String>>,
    }

    impl RecordingCodec {
        fn files(&self) -> Vec<String> {
            self.files.lock().unwrap().clone()
        }
    }

    impl fmt::Debug for RecordingCodec {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("RecordingCodec").finish_non_exhaustive()
        }
    }

    impl PhysicalExtensionCodec for RecordingCodec {
        fn try_decode(
            &self,
            buf: &[u8],
            inputs: &[Arc<dyn ExecutionPlan>],
            ctx: &TaskContext,
            proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let plan = self.inner.try_decode(buf, inputs, ctx, proto_converter)?;
            let eager = plan
                .downcast_ref::<DataSourceExec>()
                .and_then(|exec| exec.data_source().downcast_ref::<IcebergDataSource>())
                .and_then(|source| {
                    (source.file_scan_task_provider() as &dyn Any)
                        .downcast_ref::<EagerFileScanTaskProvider>()
                });
            if let Some(eager) = eager {
                self.files.lock().unwrap().extend(
                    eager
                        .groups()
                        .iter()
                        .flatten()
                        .map(|task| task.data_file_path().to_string()),
                );
            }
            Ok(plan)
        }

        fn try_encode(
            &self,
            node: Arc<dyn ExecutionPlan>,
            buf: &mut Vec<u8>,
            proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::error::Result<()> {
            self.inner.try_encode(node, buf, proto_converter)
        }

        fn try_decode_udf(
            &self,
            name: &str,
            buf: &[u8],
        ) -> datafusion::error::Result<Arc<ScalarUDF>> {
            self.inner.try_decode_udf(name, buf)
        }

        fn try_encode_udf(
            &self,
            node: &ScalarUDF,
            buf: &mut Vec<u8>,
        ) -> datafusion::error::Result<()> {
            self.inner.try_encode_udf(node, buf)
        }

        fn try_decode_udaf(
            &self,
            name: &str,
            buf: &[u8],
        ) -> datafusion::error::Result<Arc<AggregateUDF>> {
            self.inner.try_decode_udaf(name, buf)
        }

        fn try_encode_udaf(
            &self,
            node: &AggregateUDF,
            buf: &mut Vec<u8>,
        ) -> datafusion::error::Result<()> {
            self.inner.try_encode_udaf(node, buf)
        }

        fn try_decode_udwf(
            &self,
            name: &str,
            buf: &[u8],
        ) -> datafusion::error::Result<Arc<WindowUDF>> {
            self.inner.try_decode_udwf(name, buf)
        }

        fn try_encode_udwf(
            &self,
            node: &WindowUDF,
            buf: &mut Vec<u8>,
        ) -> datafusion::error::Result<()> {
            self.inner.try_encode_udwf(node, buf)
        }
    }
}
