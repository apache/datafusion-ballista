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

use crate::cluster::BallistaCluster;
use crate::config::SchedulerConfig;
use crate::metrics::default_metrics_collector;
use crate::scheduler_server::SchedulerServer;
use ballista_core::ConfigProducer;
use ballista_core::extension::SessionConfigExt;
use ballista_core::serde::BallistaCodec;
use ballista_core::utils::{
    GrpcServerConfig, create_grpc_server, default_config_producer,
    default_session_builder, tcp_incoming_from_listener,
};
use ballista_core::{
    BALLISTA_VERSION, error::Result,
    serde::protobuf::scheduler_grpc_server::SchedulerGrpcServer,
};
use datafusion::DATAFUSION_VERSION;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::SessionConfig;
use datafusion_proto::protobuf::LogicalPlanNode;
use datafusion_proto::protobuf::PhysicalPlanNode;
use log::info;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;

/// Creates a standalone scheduler with default configuration.
///
/// Returns the socket address the scheduler is listening on.
/// Useful for testing and single-node deployments.
pub async fn new_standalone_scheduler() -> Result<SocketAddr> {
    let codec = BallistaCodec::default();
    new_standalone_scheduler_with_builder(
        Arc::new(default_session_builder),
        Arc::new(default_config_producer),
        codec,
    )
    .await
}

/// Creates a standalone scheduler from an existing session state.
///
/// Uses the session state's configuration and codecs to create the scheduler.
/// Each query gets a session built from this state with the query's
/// configuration, so settings changed with `SET` reach the scheduler and
/// executors.
pub async fn new_standalone_scheduler_from_state(
    session_state: &SessionState,
) -> Result<SocketAddr> {
    let logical = session_state.config().ballista_logical_extension_codec();
    let physical = session_state.config().ballista_physical_extension_codec();
    let codec = BallistaCodec::new(logical, physical);
    let session_config = session_state.config().clone();
    let session_state = session_state.clone();
    let session_builder = Arc::new(move |config: SessionConfig| {
        // The state already has its catalogs. Creating the default one again
        // would replace it in the shared catalog list and drop its tables.
        let create_default = config.options().catalog.create_default_catalog_and_schema;
        // The scheduler optimizes the plan it receives before physical
        // planning, so its session needs Ballista's optimizer rules even
        // when the state it was built from does not carry them. Without
        // them a rewrite the client applied, such as the `Float16` literal
        // cast, is simplified away here and never restored.
        let optimizer_rules = ballista_core::optimizer::with_ballista_optimizer_rules(
            session_state.optimizers(),
        );
        let mut state = SessionStateBuilder::new_from_existing(session_state.clone())
            .with_config(config.set_bool(
                "datafusion.catalog.create_default_catalog_and_schema",
                false,
            ))
            .with_optimizer_rules(optimizer_rules)
            .build();
        state
            .config_mut()
            .options_mut()
            .catalog
            .create_default_catalog_and_schema = create_default;
        Ok(state)
    });
    let config_producer = Arc::new(move || session_config.clone());

    new_standalone_scheduler_with_builder(session_builder, config_producer, codec).await
}

/// Creates a standalone scheduler with custom session builder, config producer, and codec.
///
/// The scheduler waits for executors to poll it for work, unless
/// `ballista.standalone.task_scheduling_policy` is `push-staged` or the
/// configuration asks for pipelined execution: then it pushes tasks to
/// executors, which a standalone executor started from the same
/// configuration supports.
///
/// Returns the socket address the scheduler is listening on.
pub async fn new_standalone_scheduler_with_builder(
    session_builder: crate::scheduler_server::SessionBuilder,
    config_producer: ConfigProducer,
    codec: BallistaCodec,
) -> Result<SocketAddr> {
    let config = config_producer();
    let policy = config
        .ballista_config()
        .standalone_task_scheduling_policy()?;

    // Let the OS assign a random, free port. Bound before the scheduler is
    // built so the scheduler can advertise its real address: push-staged
    // executors report task status to the endpoint each launch names.
    let listener = TcpListener::bind("localhost:0").await?;
    let addr = listener.local_addr()?;
    let endpoint = format!("localhost:{}", addr.port());

    let cluster =
        BallistaCluster::new_memory(&endpoint, session_builder, config_producer);

    let metrics_collector = default_metrics_collector()?;

    // The gRPC server below uses the session's message size, so the scheduler
    // has to size its poll responses, and the task launches it pushes to
    // executors, against the same limit. The setting is 64-bit, so saturate
    // rather than wrap.
    let max_message_size =
        u32::try_from(config.ballista_grpc_client_max_message_size()).unwrap_or(u32::MAX);
    let mut scheduler_config = SchedulerConfig::default()
        .with_scheduler_policy(policy)
        .with_grpc_server_max_decoding_message_size(max_message_size)
        .with_grpc_server_max_encoding_message_size(max_message_size)
        .with_grpc_client_max_message_size(max_message_size);

    if let Some(resolver) = config.ballista_partition_sliceable_resolver() {
        scheduler_config = scheduler_config.with_partition_sliceable_resolver(resolver);
    }

    let mut scheduler_server: SchedulerServer<LogicalPlanNode, PhysicalPlanNode> =
        SchedulerServer::new(
            endpoint,
            cluster,
            codec,
            Arc::new(scheduler_config),
            metrics_collector,
        );

    scheduler_server.init().await?;
    let server = SchedulerGrpcServer::new(scheduler_server.clone())
        .max_decoding_message_size(config.ballista_grpc_client_max_message_size())
        .max_encoding_message_size(config.ballista_grpc_client_max_message_size());

    info!(
        "Ballista Scheduler v{BALLISTA_VERSION} (DataFusion v{DATAFUSION_VERSION}) listening on {addr:?}"
    );
    let grpc_server_config = GrpcServerConfig::default();
    let incoming = tcp_incoming_from_listener(listener, &grpc_server_config);
    tokio::spawn(
        create_grpc_server(&grpc_server_config)
            .add_service(server)
            // tonic ignores the builder's `tcp_nodelay` and `tcp_keepalive` on a
            // pre-bound listener, so they are set on the incoming stream.
            .serve_with_incoming(incoming),
    );

    Ok(addr)
}
