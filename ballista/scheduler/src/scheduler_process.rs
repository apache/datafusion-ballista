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

use crate::api::SchedulerErrorResponse;

#[cfg(feature = "rest-api")]
use crate::api::get_routes;
use crate::api::health_routes;
use crate::api::route_disabled;
use crate::cluster::BallistaCluster;
use crate::config::SchedulerConfig;
use crate::metrics::default_metrics_collector;
use crate::scheduler_server::SchedulerServer;
#[cfg(feature = "keda-scaler")]
use crate::scheduler_server::externalscaler::external_scaler_server::ExternalScalerServer;
#[cfg(feature = "flight-sql")]
use arrow_flight::flight_service_server::FlightServiceServer;
use axum::serve::ListenerExt;
use ballista_core::BALLISTA_VERSION;
use ballista_core::error::BallistaError;
#[cfg(feature = "flight-sql")]
use ballista_core::extension::BallistaConfigGrpcEndpoint;
use ballista_core::serde::protobuf::scheduler_grpc_server::SchedulerGrpcServer;
use ballista_core::serde::{
    BallistaCodec, BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec,
};
use ballista_core::shutdown::Shutdown;
use ballista_core::utils::{serve_until_shutdown, tcp_keepalive, wait_until_idle};
use datafusion::DATAFUSION_VERSION;
use datafusion_proto::logical_plan::AsLogicalPlan;
use datafusion_proto::physical_plan::AsExecutionPlan;
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
use http::{HeaderName, HeaderValue, StatusCode};
use log::{info, warn};
use std::future::Future;
use std::time::Duration;
use std::{net::SocketAddr, sync::Arc};
use tonic::service::RoutesBuilder;
use tower_http::set_header::SetResponseHeaderLayer;
/// Creates as initialized scheduler service
/// without exposing it as a grpc service
pub async fn create_scheduler<
    T: 'static + AsLogicalPlan,
    U: 'static + AsExecutionPlan,
>(
    cluster: BallistaCluster,
    config: Arc<SchedulerConfig>,
) -> ballista_core::error::Result<SchedulerServer<T, U>> {
    // Should only call SchedulerServer::new() once in the process
    info!(
        "Starting Scheduler grpc server with task scheduling policy of {:?}",
        config.scheduling_policy
    );

    let codec_logical = config
        .override_logical_codec
        .clone()
        .unwrap_or_else(|| Arc::new(BallistaLogicalExtensionCodec::default()));

    let codec_physical = config
        .override_physical_codec
        .clone()
        .unwrap_or_else(|| Arc::new(BallistaPhysicalExtensionCodec::default()));

    let codec = BallistaCodec::new(codec_logical, codec_physical);
    let metrics_collector = default_metrics_collector()?;

    let mut scheduler_server = SchedulerServer::new(
        config.scheduler_endpoint(),
        cluster,
        codec,
        config,
        metrics_collector,
    );

    scheduler_server.init().await?;

    Ok(scheduler_server)
}

/// Wraps a router so every response carries `Server` and `X-App-Version`
/// headers, regardless of whether it was handled by the REST or gRPC routes
/// merged into it.
fn with_version_headers(router: axum::Router) -> axum::Router {
    let server_value = HeaderValue::from_str(&format!("ballista/{BALLISTA_VERSION}"))
        .expect("BALLISTA_VERSION should be a valid header value");

    let datafusion_value =
        HeaderValue::from_str(&format!("datafusion/{DATAFUSION_VERSION}"))
            .expect("DATAFUSION_VERSION should be a valid header value");

    router
        .layer(SetResponseHeaderLayer::overriding(
            http::header::SERVER,
            server_value,
        ))
        .layer(SetResponseHeaderLayer::overriding(
            HeaderName::from_static("x-powered-by"),
            datafusion_value,
        ))
}

/// Exposes scheduler grpc service on `address`, and the REST API on its own
/// address, see [`start_grpc_service_with_listener`].
pub async fn start_grpc_service<
    T: 'static + AsLogicalPlan,
    U: 'static + AsExecutionPlan,
>(
    address: SocketAddr,
    scheduler: SchedulerServer<T, U>,
) -> ballista_core::error::Result<()> {
    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .map_err(BallistaError::from)?;

    start_grpc_service_with_listener(listener, scheduler).await
}

/// Exposes scheduler grpc service on an already-bound listener.
///
/// Use this when the caller needs the bound address before the service starts,
/// such as binding port 0 in tests, or when the listener comes from a socket
/// activation mechanism.
///
/// The REST API is served separately, on
/// [`SchedulerConfig::rest_api_bind_host`] and
/// [`SchedulerConfig::rest_api_port`], unless
/// [`SchedulerConfig::disable_rest_api`] is set or the `rest-api` feature is off.
pub async fn start_grpc_service_with_listener<
    T: 'static + AsLogicalPlan,
    U: 'static + AsExecutionPlan,
>(
    listener: tokio::net::TcpListener,
    scheduler: SchedulerServer<T, U>,
) -> ballista_core::error::Result<()> {
    #[cfg(feature = "rest-api")]
    let rest_api = bind_rest_api(&scheduler.state.config)
        .await?
        .map(|listener| (listener, get_routes(Arc::new(scheduler.clone()))));
    #[cfg(not(feature = "rest-api"))]
    let rest_api = None;

    serve(listener, rest_api, scheduler).await
}

/// Binds the REST API's own address, or returns `None` if the API is disabled.
#[cfg(feature = "rest-api")]
async fn bind_rest_api(
    config: &SchedulerConfig,
) -> ballista_core::error::Result<Option<tokio::net::TcpListener>> {
    if config.disable_rest_api {
        return Ok(None);
    }
    let (host, port) = (config.rest_api_bind_host.as_str(), config.rest_api_port);
    let bind = async {
        let listener = tokio::net::TcpListener::bind((host, port)).await?;
        let address = listener.local_addr()?;
        Ok::<_, std::io::Error>((listener, address))
    };
    let (listener, address) = bind.await.map_err(|e| {
        BallistaError::Configuration(format!(
            "Failed to serve the REST API on {host}:{port}: {e}. Change \
             --rest-api-bind-host or --rest-api-port, or pass --disable-rest-api"
        ))
    })?;

    info!("REST API listening on {address:?}");
    if !address.ip().is_loopback() && config.rest_api_layer.is_none() {
        warn!(
            "The REST API has no authentication: anyone who can reach {address:?} can \
             list and cancel jobs. Restrict network access to it, or set \
             SchedulerConfig::with_rest_api_layer."
        );
    }
    Ok(Some(listener))
}

/// Serves the gRPC services and health probes on `listener`, and `rest_api`, if
/// given, on its own listener, until the scheduler shuts down.
async fn serve<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan>(
    listener: tokio::net::TcpListener,
    rest_api: Option<(tokio::net::TcpListener, axum::Router)>,
    scheduler: SchedulerServer<T, U>,
) -> ballista_core::error::Result<()> {
    let grpc_shutdown = scheduler.subscribe_for_shutdown();
    let rest_api_shutdown = scheduler.subscribe_for_shutdown();
    let config = scheduler.state.config.clone();
    let scheduler_grpc_server = SchedulerGrpcServer::new(scheduler.clone())
        .max_encoding_message_size(config.grpc_server_max_encoding_message_size as usize)
        .max_decoding_message_size(config.grpc_server_max_decoding_message_size as usize);

    let mut tonic_builder = RoutesBuilder::default();
    tonic_builder.add_service(scheduler_grpc_server);

    let scheduler = Arc::new(scheduler);

    #[cfg(feature = "flight-sql")]
    if config.flight_sql_enabled() {
        let max_decoding = config.grpc_server_max_decoding_message_size as usize;
        let max_encoding = config.grpc_server_max_encoding_message_size as usize;

        let customize_endpoint = config
            .override_create_grpc_client_endpoint
            .clone()
            .map(|f| Arc::new(BallistaConfigGrpcEndpoint::new(f)));

        // These sizes configure the frontend's own client to the executors.
        let partitions = ballista_core::serving::ForwardingBackend::new(
            max_decoding,
            max_encoding,
            config.use_tls,
            customize_endpoint,
        );

        let mut flight_sql = ballista_flight_sql::BallistaFlightSqlService::new(
            scheduler.clone(),
            partitions,
        );

        if let Some(authenticator) = config.override_flight_sql_authenticator.clone() {
            flight_sql = flight_sql.with_authenticator(authenticator);
        }

        if flight_sql.allows_anonymous() {
            log::warn!(
                "Arrow Flight SQL is enabled with no authenticator: any client that can \
                 reach the scheduler port can run queries, and unauthenticated clients \
                 share a single session. Set \
                 SchedulerConfig::with_flight_sql_authenticator, or restrict network \
                 access, before using this outside a trusted network."
            );
        }

        info!("Adding Arrow Flight SQL service on scheduler");
        tonic_builder.add_service(
            FlightServiceServer::new(flight_sql)
                .max_decoding_message_size(max_decoding)
                .max_encoding_message_size(max_encoding),
        );
    }

    #[cfg(feature = "keda-scaler")]
    tonic_builder.add_service(ExternalScalerServer::new(scheduler.as_ref().clone()));

    let tonic = tonic_builder.routes().into_axum_router();

    // Tells clients of the REST API why it isn't here.
    let no_rest_api = if cfg!(not(feature = "rest-api")) {
        "REST API has been disabled at compile time"
    } else if rest_api.is_none() {
        "REST API has been disabled at startup"
    } else {
        "REST API is not served on this port, see the scheduler's \
         --rest-api-bind-host and --rest-api-port options"
    };

    let health = health_routes(scheduler);
    let grpc = tonic
        .merge(route_disabled(no_rest_api.to_string()))
        .merge(health.clone());

    let keepalive = tcp_keepalive(config.grpc_server_tcp_keepalive_seconds);
    let grpc = serve_routes(listener, grpc, keepalive, grpc_shutdown);
    let rest_api = async {
        match rest_api {
            // The API's OpenAPI document lists the probes, so serve them here too.
            Some((listener, routes)) => {
                let routes = routes.merge(health);
                serve_routes(listener, routes, keepalive, rest_api_shutdown).await
            }
            None => Ok(()),
        }
    };
    tokio::try_join!(grpc, rest_api).map(|_| ())
}

/// Serves `routes` on `listener` until `shutdown`, then drains the connections.
async fn serve_routes(
    listener: tokio::net::TcpListener,
    routes: axum::Router,
    keepalive: Option<Duration>,
    mut shutdown: Shutdown,
) -> ballista_core::error::Result<()> {
    // registering default handler for unmatched requests
    let routes =
        routes.fallback(|| async { SchedulerErrorResponse::new(StatusCode::NOT_FOUND) });
    let routes =
        with_version_headers(routes).into_make_service_with_connect_info::<SocketAddr>();

    let listener = listener.tap_io(move |tcp| configure_connection(tcp, keepalive));
    axum::serve(listener, routes)
        .with_graceful_shutdown(async move { shutdown.recv().await })
        .await
        .map_err(BallistaError::from)
}

/// Applies the socket options that tonic's server sets on every accepted
/// connection, which `axum::serve` does not.
///
/// - axum leaves Nagle on, which delays the later HTTP/2 frames of each poll
///   response behind the client's delayed ACK (~40 ms on Linux).
/// - Without TCP keepalive, a connection whose peer disappears without closing
///   it (a killed executor host, a dropped NAT or load-balancer entry) is never
///   reaped by the OS. Executors and the result service get keepalive from
///   [`ballista_core::utils::create_grpc_server_incoming`].
fn configure_connection(tcp: &tokio::net::TcpStream, keepalive: Option<Duration>) {
    if let Err(e) = tcp.set_nodelay(true) {
        warn!("Failed to set TCP_NODELAY on a scheduler connection: {e}");
    }
    if let Some(idle) = keepalive {
        let keepalive = socket2::TcpKeepalive::new().with_time(idle);
        if let Err(e) = socket2::SockRef::from(tcp).set_tcp_keepalive(&keepalive) {
            warn!("Failed to set TCP keepalive on a scheduler connection: {e}");
        }
    }
}

/// Creates scheduler and exposes it as grpc service
///
/// Method is a helper method which calls [create_scheduler] and [start_grpc_service].
///
/// It serves until the server fails or the future is dropped, and doesn't handle
/// signals. Use [`start_server_with_shutdown`] to stop it gracefully.
pub async fn start_server(
    cluster: BallistaCluster,
    address: SocketAddr,
    config: Arc<SchedulerConfig>,
) -> ballista_core::error::Result<()> {
    start_server_with_shutdown(cluster, address, config, std::future::pending::<()>).await
}

/// Like [`start_server`], but shuts the scheduler down gracefully when `shutdown`
/// completes, for example [`ballista_core::utils::shutdown_signal`].
///
/// The scheduler stops taking new jobs and fails `/readyz`, while it keeps
/// serving executors and clients so the jobs it has can finish. Then it stops
/// accepting connections and waits for in-flight requests and streams
/// (including Flight SQL result streams, when enabled) to drain. The whole
/// shutdown is bounded by [`SchedulerConfig::graceful_shutdown_timeout_seconds`],
/// so a stalled job or client can't hang it forever, and a second `shutdown`
/// ends it at once with an error.
///
/// # Results
///
/// Once the scheduler has no jobs left it closes its connections, including
/// those of result fetches through Flight SQL. Other schedulers behind the same
/// Service serve such fetches, because the tickets carry everything needed to
/// fetch the partition, and the result service doesn't involve the scheduler at
/// all. A job's status is kept only by the scheduler that ran it.
pub async fn start_server_with_shutdown<Signal: Future>(
    cluster: BallistaCluster,
    address: SocketAddr,
    config: Arc<SchedulerConfig>,
    shutdown: impl FnMut() -> Signal,
) -> ballista_core::error::Result<()> {
    info!(
        "Ballista Scheduler v{BALLISTA_VERSION} (DataFusion v{DATAFUSION_VERSION}) listening on {address:?}"
    );
    config.validate()?;
    let graceful_shutdown_timeout_seconds = config.graceful_shutdown_timeout_seconds;
    let scheduler =
        create_scheduler::<LogicalPlanNode, PhysicalPlanNode>(cluster, config).await?;

    serve_until_shutdown(
        start_grpc_service(address, scheduler.clone()),
        shutdown,
        || {
            // Executors and clients are still served, so the jobs it has can
            // finish; new ones are refused and `/readyz` reports not ready.
            scheduler.start_draining();
            info!(
                "Scheduler draining: waiting for {} active jobs",
                scheduler.active_job_number()
            );
            wait_until_idle(|| scheduler.active_job_number())
        },
        || scheduler.trigger_shutdown(),
        Duration::from_secs(graceful_shutdown_timeout_seconds),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use std::sync::Mutex;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::{broadcast, oneshot};
    use tower::ServiceExt;

    /// Connections accepted by the scheduler get the same TCP keepalive as
    /// executor and result-service connections, and none when it is disabled.
    /// `tcp_keepalive_time()` is not available on Windows in socket2 0.6.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn configures_nodelay_and_keepalive_on_accepted_connections() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        for (seconds, expected) in [(3600, Some(Duration::from_secs(3600))), (0, None)] {
            let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            configure_connection(&server, tcp_keepalive(seconds));

            assert!(server.nodelay().unwrap());
            let sock = socket2::SockRef::from(&server);
            assert_eq!(sock.keepalive().unwrap(), expected.is_some());
            if let Some(idle) = expected {
                assert_eq!(sock.tcp_keepalive_time().unwrap(), idle);
            }
        }
    }

    #[tokio::test]
    async fn adds_server_and_app_version_headers() {
        let router = with_version_headers(
            axum::Router::new().route("/ping", get(|| async { "pong" })),
        );

        let response = router
            .oneshot(
                http::Request::builder()
                    .uri("/ping")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.headers().get(http::header::SERVER).unwrap(),
            &format!("ballista/{BALLISTA_VERSION}")[..],
        );
        assert_eq!(
            response.headers().get("x-powered-by").unwrap(),
            &format!("datafusion/{DATAFUSION_VERSION}")[..],
        );
    }

    /// Sends one HTTP/1.1 request and returns the raw response.
    #[cfg(feature = "rest-api")]
    async fn send(address: SocketAddr, method: &str, path: &str) -> String {
        send_with_headers(address, method, path, "").await
    }

    /// Like [`send`], with extra header lines that each end in `\r\n`.
    #[cfg(feature = "rest-api")]
    async fn send_with_headers(
        address: SocketAddr,
        method: &str,
        path: &str,
        headers: &str,
    ) -> String {
        use tokio::io::AsyncReadExt;

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        response
    }

    /// Starts a scheduler serving gRPC and the REST API on ports of their own.
    /// Returns it with both addresses and the task that serves them.
    #[cfg(feature = "rest-api")]
    async fn start_with_rest_api(
        config: SchedulerConfig,
    ) -> (
        SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
        [SocketAddr; 2],
        tokio::task::JoinHandle<ballista_core::error::Result<()>>,
    ) {
        use crate::test_utils::{test_cluster_context, test_scheduler_server};

        let config = SchedulerConfig {
            rest_api_port: 0,
            ..config
        };
        let rest_api = bind_rest_api(&config).await.unwrap().unwrap();
        let grpc = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addresses = [grpc.local_addr().unwrap(), rest_api.local_addr().unwrap()];
        let scheduler = test_scheduler_server(test_cluster_context(), config)
            .await
            .unwrap();
        let routes = get_routes(Arc::new(scheduler.clone()));
        let server =
            tokio::spawn(serve(grpc, Some((rest_api, routes)), scheduler.clone()));
        (scheduler, addresses, server)
    }

    /// Executors need the gRPC port, so it is usually open to the whole cluster.
    /// The REST API has no authentication and can cancel jobs.
    #[cfg(feature = "rest-api")]
    #[tokio::test]
    async fn grpc_port_does_not_serve_the_rest_api() {
        let (_scheduler, [grpc, rest_api], _server) =
            start_with_rest_api(SchedulerConfig::default()).await;

        for (method, path) in [("GET", "/api/jobs"), ("PATCH", "/api/job/some-job")] {
            let response = send(grpc, method, path).await;
            assert!(
                response.starts_with("HTTP/1.1 404")
                    && response.contains("not served on this port"),
                "{method} {path}: {response}"
            );
        }

        let response = send(rest_api, "GET", "/api/jobs").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        // Kubernetes probes keep using the gRPC port.
        for address in [grpc, rest_api] {
            let response = send(address, "GET", "/healthz").await;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        }
    }

    /// Config whose REST API needs `Authorization: Bearer secret`.
    #[cfg(feature = "rest-api")]
    fn config_with_token() -> SchedulerConfig {
        use axum::extract::Request;
        use axum::middleware::{Next, from_fn};

        SchedulerConfig::default().with_rest_api_layer(|routes| {
            routes.layer(from_fn(async |request: Request, next: Next| match request
                .headers()
                .get(http::header::AUTHORIZATION)
            {
                Some(value) if value == "Bearer secret" => Ok(next.run(request).await),
                _ => Err(StatusCode::UNAUTHORIZED),
            }))
        })
    }

    #[cfg(feature = "rest-api")]
    #[tokio::test]
    async fn rest_api_layer_can_require_authentication() {
        let (_scheduler, [grpc, rest_api], _server) =
            start_with_rest_api(config_with_token()).await;

        for (method, path) in [
            ("GET", "/api/jobs"),
            ("GET", "/api/openapi.json"),
            ("PATCH", "/api/job/some-job"),
        ] {
            for headers in ["", "Authorization: Bearer wrong\r\n"] {
                let response = send_with_headers(rest_api, method, path, headers).await;
                assert!(
                    response.starts_with("HTTP/1.1 401"),
                    "{method} {path} {headers}: {response}"
                );
            }
        }
        let headers = "Authorization: Bearer secret\r\n";
        let response = send_with_headers(rest_api, "GET", "/api/jobs", headers).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");

        // Probes can't send credentials.
        for address in [grpc, rest_api] {
            let response = send(address, "GET", "/healthz").await;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        }
    }

    /// Browsers send the CORS preflight request without credentials, and only let a
    /// page read a response, even a rejection, that has CORS headers.
    #[cfg(feature = "rest-api")]
    #[tokio::test]
    async fn rest_api_layer_does_not_break_cors() {
        let (_scheduler, [_, rest_api], _server) =
            start_with_rest_api(config_with_token()).await;
        let origin = "Origin: http://localhost:8080\r\n";

        let preflight = format!(
            "{origin}Access-Control-Request-Method: PATCH\r\n\
             Access-Control-Request-Headers: authorization\r\n"
        );
        let response =
            send_with_headers(rest_api, "OPTIONS", "/api/job/some-job", &preflight).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        // `*` does not cover this header.
        assert!(
            response.contains("access-control-allow-headers: authorization"),
            "{response}"
        );

        let response = send_with_headers(rest_api, "GET", "/api/jobs", origin).await;
        assert!(response.starts_with("HTTP/1.1 401"), "{response}");
        assert!(
            response.contains("access-control-allow-origin: http://localhost:8080"),
            "{response}"
        );
    }

    #[cfg(feature = "rest-api")]
    #[tokio::test]
    async fn shutdown_stops_both_listeners() {
        let (scheduler, addresses, server) =
            start_with_rest_api(SchedulerConfig::default()).await;
        for address in addresses {
            send(address, "GET", "/healthz").await;
        }

        scheduler.trigger_shutdown();
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("both servers should stop")
            .unwrap()
            .unwrap();
        for address in addresses {
            // Binding again works only once the server has let go of the port.
            tokio::net::TcpListener::bind(address).await.unwrap();
        }
    }

    #[cfg(feature = "rest-api")]
    #[tokio::test]
    async fn disabled_rest_api_binds_nothing() {
        let config = SchedulerConfig {
            disable_rest_api: true,
            ..Default::default()
        };
        assert!(bind_rest_api(&config).await.unwrap().is_none());
    }

    /// Two schedulers on one machine can't share the default port, so the error
    /// has to say what to change.
    #[cfg(feature = "rest-api")]
    #[tokio::test]
    async fn rest_api_port_in_use_names_the_options_to_change() {
        let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = SchedulerConfig {
            rest_api_port: taken.local_addr().unwrap().port(),
            ..Default::default()
        };
        let error = bind_rest_api(&config).await.unwrap_err().to_string();
        assert!(error.contains("--rest-api-port"), "{error}");
        assert!(error.contains("--disable-rest-api"), "{error}");
    }

    /// A one-shot [`axum::serve::Listener`] backed by an in-memory duplex
    /// stream, so tests can drive `axum::serve` without a real OS socket.
    /// Yields its one connection, then never accepts another.
    struct OnceListener {
        conn: Option<tokio::io::DuplexStream>,
    }

    impl axum::serve::Listener for OnceListener {
        type Io = tokio::io::DuplexStream;
        type Addr = ();

        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            match self.conn.take() {
                Some(io) => (io, ()),
                None => std::future::pending().await,
            }
        }

        fn local_addr(&self) -> std::io::Result<Self::Addr> {
            Ok(())
        }
    }

    /// A request the handler never completes must not let
    /// `.with_graceful_shutdown(...)` finish on its own: this is exactly the
    /// unbounded wait that requires callers of this future (see
    /// [`start_server`]) to bound it with [`tokio::time::timeout`].
    #[tokio::test(start_paused = true)]
    async fn graceful_shutdown_waits_forever_on_a_stalled_request() {
        let (entered_tx, entered_rx) = oneshot::channel();
        let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));

        // Stands in for a client stalled mid-fetch: the handler is invoked
        // (so there is a genuine in-flight request when shutdown fires) but
        // never returns on its own.
        let router = axum::Router::new().route(
            "/stall",
            get(move || {
                if let Some(tx) = entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                std::future::pending::<&'static str>()
            }),
        );

        let (mut client, server_io) = tokio::io::duplex(4096);
        let listener = OnceListener {
            conn: Some(server_io),
        };

        let (notify_shutdown, _) = broadcast::channel::<()>(1);
        let shutdown = Shutdown::new(notify_shutdown.subscribe());

        let serve_fut = tokio::spawn(async move {
            axum::serve(listener, router.into_make_service())
                .with_graceful_shutdown(async move {
                    let mut shutdown = shutdown;
                    shutdown.recv().await
                })
                .await
        });

        client
            .write_all(b"GET /stall HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();

        // Wait for the handler to actually start before signaling shutdown,
        // so there is a real in-flight request to drain, not a race.
        entered_rx.await.unwrap();
        let _ = notify_shutdown.send(());

        let result = tokio::time::timeout(Duration::from_millis(200), serve_fut).await;
        assert!(
            result.is_err(),
            "graceful shutdown should still be waiting on the stalled request"
        );

        drop(client);
    }
}
