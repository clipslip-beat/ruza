//! A single iroh Endpoint that combines the HTTP tunnel with the explicitly authorized native Agent protocol.
mod http;
mod io;
pub mod key;

use axum::Router;
use iroh::{
    Endpoint, EndpointId,
    endpoint::{Accepting, Connection},
    protocol::{AcceptError, IncomingFilterOutcome, ProtocolHandler, Router as ProtocolRouter},
};
use std::{collections::HashSet, io as std_io, sync::Mutex, time::Duration};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub const ALPN: &[u8] = b"ruza/v1/http";

/// The Endpoint's only accept host; protocol handlers do not own the Endpoint lifecycle.
pub struct IrohTransport {
    endpoint: Endpoint,
    allowlist: HashSet<EndpointId>,
    agent: Option<ruza::network::AgentProtocol>,
    sync: Option<ruza::network::WorkspaceSyncProtocol>,
    router: Mutex<Option<ProtocolRouter>>,
}

impl IrohTransport {
    pub fn new(endpoint: Endpoint, allowlist: Vec<EndpointId>) -> std_io::Result<Self> {
        if allowlist.is_empty() {
            return Err(std_io::Error::new(
                std_io::ErrorKind::InvalidInput,
                "iroh HTTP allowlist must not be empty",
            ));
        }
        Ok(Self {
            endpoint,
            allowlist: allowlist.into_iter().collect(),
            agent: None,
            sync: None,
            router: Mutex::new(None),
        })
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// Exact versions and permissions of native agents are constrained by the SDK handler's separate authorization table.
    pub fn with_agent_handler(
        mut self,
        handler: ruza::network::AgentProtocol,
    ) -> std_io::Result<Self> {
        if handler.local_peer() != self.endpoint.id() {
            return Err(std_io::Error::new(
                std_io::ErrorKind::InvalidInput,
                "agent handler must bind to the same host Endpoint",
            ));
        }
        self.agent = Some(handler);
        Ok(self)
    }

    /// Mounts an authorized workspace bundle sync handler on the same shared Endpoint.
    pub fn with_sync_handler(
        mut self,
        handler: ruza::network::WorkspaceSyncProtocol,
    ) -> std_io::Result<Self> {
        if handler.local_peer() != self.endpoint.id() {
            return Err(std_io::Error::new(
                std_io::ErrorKind::InvalidInput,
                "sync handler must bind to the same host Endpoint",
            ));
        }
        self.sync = Some(handler);
        Ok(self)
    }

    pub(crate) async fn accept(
        &self,
        router: Router,
        shutdown: CancellationToken,
        release: CancellationToken,
        connections: TaskTracker,
        accepting: TaskTracker,
        streams: TaskTracker,
    ) {
        let filter_shutdown = shutdown.clone();
        let http = HttpProtocol {
            router,
            allowlist: self.allowlist.clone(),
            shutdown: shutdown.clone(),
            release,
            connections,
            accepting,
            streams,
        };
        let mut builder = ProtocolRouter::builder(self.endpoint.clone())
            .incoming_filter(std::sync::Arc::new(move |_| {
                if filter_shutdown.is_cancelled() {
                    IncomingFilterOutcome::Reject
                } else {
                    IncomingFilterOutcome::Accept
                }
            }))
            .accept(ALPN, http);
        if let Some(agent) = &self.agent {
            builder = agent
                .register(builder)
                .expect("initialization verified agent matches Endpoint");
        }
        if let Some(sync) = &self.sync {
            builder = sync
                .register(builder)
                .expect("initialization verified sync matches Endpoint");
        }
        let router = builder.spawn();
        *self.router.lock().expect("iroh Router lock poisoned") = Some(router);
        tokio::select! {
            _ = shutdown.cancelled() => {},
            _ = self.endpoint.closed() => {},
        }
        if let Some(agent) = &self.agent {
            agent.stop_accepting();
        }
        if let Some(sync) = &self.sync {
            sync.stop_accepting();
        }
    }

    pub(crate) fn stop_accepting(&self) {
        if let Some(agent) = &self.agent {
            agent.stop_accepting();
        }
        if let Some(sync) = &self.sync {
            sync.stop_accepting();
        }
    }

    pub(crate) async fn drain_agent(&self) -> std_io::Result<()> {
        if let Some(agent) = &self.agent {
            agent.drain().await.map_err(std_io::Error::other)?;
        }
        if let Some(sync) = &self.sync {
            sync.drain().await.map_err(std_io::Error::other)?;
        }
        Ok(())
    }

    pub(crate) async fn close(&self) -> std_io::Result<()> {
        let router = self
            .router
            .lock()
            .expect("iroh Router lock poisoned")
            .take();
        if let Some(router) = router {
            router.shutdown().await.map_err(std_io::Error::other)?;
        } else {
            self.endpoint.close().await;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct HttpProtocol {
    router: Router,
    allowlist: HashSet<EndpointId>,
    shutdown: CancellationToken,
    release: CancellationToken,
    connections: TaskTracker,
    accepting: TaskTracker,
    streams: TaskTracker,
}

impl ProtocolHandler for HttpProtocol {
    async fn on_accepting(&self, accepting: Accepting) -> Result<Connection, AcceptError> {
        let _guard = self.accepting.token();
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => Err(std_io::Error::new(std_io::ErrorKind::Interrupted, "server is shutting down").into()),
            result = tokio::time::timeout(Duration::from_secs(10), accepting) => {
                result.map_err(|_| std_io::Error::new(std_io::ErrorKind::TimedOut, "iroh handshake timed out"))?.map_err(Into::into)
            }
        }
    }

    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let _connection_guard = self.connections.token();
        let accepting_guard = self.accepting.token();
        if !self.allowlist.contains(&connection.remote_id()) {
            connection.close(0u32.into(), b"unauthorized");
            return Ok(());
        }
        let router = self
            .router
            .clone()
            .layer(axum::Extension(crate::TrustedIroh));
        loop {
            let (send, recv) = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                result = connection.accept_bi() => match result { Ok(stream) => stream, Err(_) => break },
            };
            let router = router.clone();
            let shutdown = self.shutdown.clone();
            self.streams.spawn(async move {
                if let Err(error) = http::serve_stream(recv, send, router, shutdown).await {
                    tracing::debug!(target: "ruza_server", %error, "iroh HTTP stream ended");
                }
            });
        }
        drop(accepting_guard);
        if self.shutdown.is_cancelled() {
            self.release.cancelled().await;
        }
        Ok(())
    }
}
