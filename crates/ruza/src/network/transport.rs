use std::{
    collections::{HashMap, VecDeque},
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::future::BoxFuture;
use iroh::{
    Endpoint, EndpointAddr, EndpointId,
    endpoint::{
        Accepting, ConnectError, ConnectWithOptsError, ConnectingError, Connection,
        ConnectionError, RecvStream, SendStream,
    },
    protocol::{AcceptError, ProtocolHandler, RouterBuilder},
};
use serde::Serialize;
use tokio::{sync::Semaphore, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::{
    DefinitionRef, Runtime,
    delegation::{
        AgentDescription, DelegationPermissions, DelegationRequest, DelegationResponse,
        DelegationTransport, DelegationTransportError, NodeIdentity,
    },
};

use super::{
    AGENT_ALPN, AgentGrant, AgentVerb, RequestFrame, ResponseFrame, RpcError,
    auth::Authorization,
    frame::{read_frame, write_frame_bytes},
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const INPUT_TIMEOUT: Duration = Duration::from_secs(10);
const BUSY_TIMEOUT: Duration = Duration::from_secs(1);
const SERVICE_TIMEOUT: Duration = Duration::from_secs(20);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(35);
const MAX_PEER_CACHE_ENTRIES: usize = 1024;
const BUSY_FRAME_PAYLOAD: &[u8] = br#"{"status":"error","version":1,"code":"busy"}"#;
const LIMIT_EXCEEDED_FRAME_PAYLOAD: &[u8] =
    br#"{"status":"error","version":1,"code":"limit_exceeded"}"#;

#[derive(Serialize)]
struct OutgoingRequestFrame<'a> {
    version: u8,
    request: &'a DelegationRequest,
}

#[derive(Debug)]
struct BoundedPeerCache<V> {
    entries: HashMap<EndpointId, V>,
    order: VecDeque<EndpointId>,
}

impl<V> BoundedPeerCache<V> {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&self, peer: &EndpointId) -> Option<&V> {
        self.entries.get(peer)
    }

    fn insert(&mut self, peer: EndpointId, value: V) {
        if self.entries.contains_key(&peer) {
            self.order.retain(|existing| *existing != peer);
        } else {
            while self.entries.len() >= MAX_PEER_CACHE_ENTRIES {
                let Some(evicted) = self.order.pop_front() else {
                    break;
                };
                self.entries.remove(&evicted);
            }
        }
        self.entries.insert(peer, value);
        self.order.push_back(peer);
    }

    fn remove(&mut self, peer: &EndpointId) {
        if self.entries.remove(peer).is_some() {
            self.order.retain(|existing| existing != peer);
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(&EndpointId, &mut V) -> bool) {
        self.entries.retain(|peer, value| keep(peer, value));
        self.order.retain(|peer| self.entries.contains_key(peer));
    }
}

/// Native Agent handler mounted on a shared Router; does not own the Endpoint.
#[derive(Clone)]
pub struct AgentProtocol {
    runtime: Arc<Runtime>,
    local_peer: EndpointId,
    authorization: Arc<Authorization>,
    shutdown: CancellationToken,
    global_rpc: Arc<Semaphore>,
    busy_rpc: Arc<Semaphore>,
    rpc_tasks: TaskTracker,
}

impl fmt::Debug for AgentProtocol {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentProtocol")
            .field("authorized_peers", &self.authorization.peers.len())
            .finish_non_exhaustive()
    }
}

impl AgentProtocol {
    pub async fn new(
        runtime: Arc<Runtime>,
        endpoint: &Endpoint,
        grants: Vec<AgentGrant>,
    ) -> crate::Result<Self> {
        let authorization = Arc::new(Authorization::new(grants)?);
        let local_peer = endpoint.id();
        runtime
            .bind_delegation_identity(&local_peer.to_string())
            .await?;
        Ok(Self {
            runtime,
            local_peer,
            authorization,
            shutdown: CancellationToken::new(),
            global_rpc: Arc::new(Semaphore::new(128)),
            busy_rpc: Arc::new(Semaphore::new(64)),
            rpc_tasks: TaskTracker::new(),
        })
    }

    /// Local TLS identity durably bound to the workspace.
    pub fn local_peer(&self) -> EndpointId {
        self.local_peer
    }

    /// Verifies the shared Router's Endpoint identity before registering, without modifying other protocols or Endpoint lifecycle.
    /// Registers both single-shot RPC (`AGENT_ALPN`) and native streaming observation (`AGENT_STREAM_ALPN`).
    pub fn register(&self, builder: RouterBuilder) -> crate::Result<RouterBuilder> {
        if builder.endpoint().id() != self.local_peer {
            return Err(crate::Error::Conflict(
                "agent handler and endpoint identities do not match".into(),
            ));
        }
        Ok(builder.accept(AGENT_ALPN, self.clone()).accept(
            super::AGENT_STREAM_ALPN,
            super::stream::AgentStreamProtocol(self.clone()),
        ))
    }

    pub(super) fn runtime(&self) -> Arc<Runtime> {
        self.runtime.clone()
    }

    pub(super) fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    pub(super) fn peer_quota(&self, peer: &EndpointId) -> Option<Arc<Semaphore>> {
        self.authorization.peers.get(peer).cloned()
    }

    pub(super) fn peer_connections(&self, peer: &EndpointId) -> Option<Arc<Semaphore>> {
        self.authorization.connections.get(peer).cloned()
    }

    pub(super) fn allows_peer(
        &self,
        peer: EndpointId,
        agent: &DefinitionRef,
        verb: AgentVerb,
    ) -> bool {
        self.authorization.allows(peer, agent, verb)
    }

    pub(super) fn try_acquire_global_rpc(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.global_rpc.clone().try_acquire_owned().ok()
    }

    pub(super) fn track_future<F: std::future::Future + Send + 'static>(
        &self,
        future: F,
    ) -> tokio_util::task::task_tracker::TrackedFuture<F> {
        self.rpc_tasks.track_future(future)
    }

    /// Stops accepting new RPCs; in-flight requests inside the coordinator finish with a bounded response without closing the Endpoint.
    pub fn stop_accepting(&self) {
        self.shutdown.cancel();
    }

    /// Waits for in-flight RPCs to drain before the host shuts down the Runtime.
    pub async fn drain(&self) -> crate::Result<()> {
        self.stop_accepting();
        self.rpc_tasks.close();
        timeout(Duration::from_secs(45), self.rpc_tasks.wait())
            .await
            .map_err(|_| RpcError::Unavailable.into_sdk())
    }

    async fn respond(&self, peer: EndpointId, mut send: SendStream, mut recv: RecvStream) {
        let result = match timeout(INPUT_TIMEOUT, read_frame::<_, RequestFrame>(&mut recv)).await {
            Ok(Ok(frame)) if frame.version == 1 => self.dispatch(peer, frame.request).await,
            Ok(Ok(_)) => Err(RpcError::InvalidFrame),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RpcError::Unavailable),
        };
        let response = match result {
            Ok(response) => ResponseFrame::Ok {
                version: 1,
                response: Box::new(response),
            },
            Err(code) => ResponseFrame::error(code),
        };
        // Serialize once; return a fixed error frame if serialization exceeds the limit, never leaking private error text.
        let payload = match serde_json::to_vec(&response) {
            Ok(bytes) if !bytes.is_empty() && bytes.len() <= super::MAX_FRAME_BYTES => bytes,
            _ => LIMIT_EXCEEDED_FRAME_PAYLOAD.to_vec(),
        };
        let stopped = send.stopped();
        let _ = timeout(INPUT_TIMEOUT, async {
            write_frame_bytes(&mut send, &payload).await?;
            stopped.await.map_err(|_| RpcError::Unavailable)
        })
        .await;
    }

    async fn dispatch(
        &self,
        peer: EndpointId,
        request: DelegationRequest,
    ) -> Result<DelegationResponse, RpcError> {
        if self.shutdown.is_cancelled() {
            return Err(RpcError::Unavailable);
        }
        request.validate_fields().map_err(RpcError::from_sdk)?;
        let verb = request_verb(&request);
        let agent = request.agent();
        if !self.authorization.allows(peer, agent, verb) {
            return Err(RpcError::Forbidden);
        }
        let permissions = DelegationPermissions {
            approve: self
                .authorization
                .allows(peer, agent, AgentVerb::DecideApproval),
            resolve: self
                .authorization
                .allows(peer, agent, AgentVerb::ResolveUnknown),
        };
        // Peer identity comes solely from the TLS-verified connection; call ownership is still verified against Core's durable records.
        timeout(
            SERVICE_TIMEOUT,
            self.runtime
                .handle_delegation_validated(&peer.to_string(), request, permissions),
        )
        .await
        .map_err(|_| RpcError::Unavailable)?
        .map_err(RpcError::from_sdk)
    }
}

fn request_verb(request: &DelegationRequest) -> AgentVerb {
    match request {
        DelegationRequest::Describe { .. } => AgentVerb::Describe,
        DelegationRequest::Submit { .. } => AgentVerb::Submit,
        DelegationRequest::Query { .. } => AgentVerb::Query,
        DelegationRequest::Observe { .. } => AgentVerb::Observe,
        DelegationRequest::Cancel { .. } => AgentVerb::Cancel,
        DelegationRequest::DecideApproval { .. } => AgentVerb::DecideApproval,
        DelegationRequest::ResolveUnknown { .. } => AgentVerb::ResolveUnknown,
    }
}

impl ProtocolHandler for AgentProtocol {
    async fn on_accepting(&self, accepting: Accepting) -> Result<Connection, AcceptError> {
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => Err(AcceptError::from_err(std::io::Error::new(std::io::ErrorKind::Interrupted, "agent admission stopped"))),
            connection = timeout(HANDSHAKE_TIMEOUT, accepting) => connection
            .map_err(|_| {
                AcceptError::from_err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "agent handshake timed out",
                ))
            })?
            .map_err(Into::into)
        }
    }

    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let peer = connection.remote_id();
        let Some(quota) = self.authorization.peers.get(&peer).cloned() else {
            connection.close(1u32.into(), b"forbidden");
            return Ok(());
        };
        let connections = self.authorization.connections.get(&peer).unwrap().clone();
        let Ok(_connection_slot) = connections.try_acquire_owned() else {
            connection.close(2u32.into(), b"busy");
            return Ok(());
        };
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                joined = tasks.join_next(), if !tasks.is_empty() => { let _ = joined; },
                incoming = connection.accept_bi() => {
                    let Ok((mut send, recv)) = incoming else { break; };
                    let peer_slot = quota.clone().try_acquire_owned();
                    let global_slot = self.global_rpc.clone().try_acquire_owned();
                    match (peer_slot, global_slot) {
                        (Ok(peer_slot), Ok(global_slot)) => {
                            let handler = self.clone();
                            tasks.spawn(self.rpc_tasks.track_future(async move {
                                let (_peer_slot, _global_slot) = (peer_slot, global_slot);
                                handler.respond(peer, send, recv).await;
                            }));
                        },
                        other => {
                            drop(other);
                            drop(recv);
                            if let Ok(busy_slot) = self.busy_rpc.clone().try_acquire_owned() {
                                tasks.spawn(self.rpc_tasks.track_future(async move {
                                    let _busy_slot = busy_slot;
                                    let stopped = send.stopped();
                                    let _ = timeout(BUSY_TIMEOUT, async {
                                        write_frame_bytes(&mut send, BUSY_FRAME_PAYLOAD).await?;
                                        stopped.await.map_err(|_| RpcError::Unavailable)
                                    }).await;
                                }));
                            } else {
                                drop(send);
                            }
                        },
                    }
                },
            }
        }
        // Each RPC has its own deadline; drain responses for durable mutations before the host shuts down the Runtime.
        if timeout(Duration::from_secs(45), async {
            while tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
        if self.shutdown.is_cancelled() && connection.close_reason().is_none() {
            connection.close(0u32.into(), b"shutdown");
        }
        Ok(())
    }

    async fn shutdown(&self) {
        let _ = self.drain().await;
    }
}

/// Single-shot RPC client; never retries a failed RPC—the durable coordinator reconciles using the original call ID.
#[derive(Clone, Debug)]
pub struct AgentClient {
    endpoint: Endpoint,
    routes: Arc<Mutex<BoundedPeerCache<EndpointAddr>>>,
    quotas: Arc<Mutex<HashMap<EndpointId, Arc<Semaphore>>>>,
    connections: Arc<Mutex<BoundedPeerCache<Connection>>>,
}

impl AgentClient {
    pub fn new(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            routes: Arc::new(Mutex::new(BoundedPeerCache::new())),
            quotas: Default::default(),
            connections: Arc::new(Mutex::new(BoundedPeerCache::new())),
        }
    }

    /// Returns the actual public key used for the connection handshake, which cannot be substituted by in-packet claims.
    pub fn local_peer(&self) -> String {
        self.endpoint.id().to_string()
    }

    /// Explicit routing affects dialing only and does not bypass node public-key or Core workspace identity verification.
    pub fn set_route(&self, address: EndpointAddr) -> crate::Result<()> {
        let mut routes = self
            .routes
            .lock()
            .map_err(|_| RpcError::Internal.into_sdk())?;
        routes.insert(address.id, address);
        Ok(())
    }

    pub(super) fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    pub(super) fn route_for(&self, peer: &EndpointId) -> Option<EndpointAddr> {
        self.routes
            .lock()
            .ok()
            .and_then(|routes| routes.get(peer).cloned())
    }

    pub async fn request(
        &self,
        node: &NodeIdentity,
        request: DelegationRequest,
    ) -> Result<DelegationResponse, DelegationTransportError> {
        if request
            .key()
            .is_some_and(|key| key.target != node.workspace)
        {
            return Err(integrity(RpcError::Conflict));
        }
        let peer: EndpointId = node.public_key.parse().map_err(|_| {
            DelegationTransportError::Rejected(RpcError::InvalidRequest.code().into())
        })?;
        let response = self.exchange(peer, &request).await?;
        validate_response(node, &request, &response).map_err(integrity)?;
        Ok(response)
    }

    /// Reads the public description explicitly when the host first configures a binding; does not alter frozen identities on existing nodes or sub-calls.
    pub async fn describe(
        &self,
        peer: EndpointId,
        agent: DefinitionRef,
    ) -> Result<AgentDescription, DelegationTransportError> {
        let request = DelegationRequest::Describe { agent };
        let response = self.exchange(peer, &request).await?;
        let DelegationResponse::Description { description } = response else {
            return Err(integrity(RpcError::InvalidFrame));
        };
        validate_description(request.agent(), &description).map_err(integrity)?;
        Ok(description)
    }

    fn cached_connection(
        &self,
        peer: EndpointId,
    ) -> Result<Option<Connection>, DelegationTransportError> {
        let mut connections = self
            .connections
            .lock()
            .map_err(|_| DelegationTransportError::Unreachable)?;
        if let Some(connection) = connections.get(&peer) {
            if connection.close_reason().is_none() {
                return Ok(Some(connection.clone()));
            }
            connections.remove(&peer);
        }
        Ok(None)
    }

    fn evict_connection(&self, peer: EndpointId, stable_id: usize) {
        if let Ok(mut connections) = self.connections.lock()
            && connections
                .get(&peer)
                .is_some_and(|current| current.stable_id() == stable_id)
        {
            connections.remove(&peer);
        }
    }

    fn store_connection(&self, peer: EndpointId, connection: Connection) {
        if connection.close_reason().is_none()
            && let Ok(mut connections) = self.connections.lock()
        {
            connections.retain(|_, existing| existing.close_reason().is_none());
            if connections
                .get(&peer)
                .is_none_or(|existing| existing.close_reason().is_some())
            {
                connections.insert(peer, connection);
            }
        }
    }

    async fn open_stream(
        &self,
        peer: EndpointId,
        address: EndpointAddr,
    ) -> Result<(Connection, SendStream, RecvStream), DelegationTransportError> {
        if let Some(connection) = self.cached_connection(peer)? {
            match connection.open_bi().await {
                Ok((send, recv)) => return Ok((connection, send, recv)),
                Err(_) => self.evict_connection(peer, connection.stable_id()),
            }
        }
        let connection = timeout(
            HANDSHAKE_TIMEOUT,
            self.endpoint.connect(address, AGENT_ALPN),
        )
        .await
        .map_err(|_| DelegationTransportError::Unreachable)?
        .map_err(connect_failure)?;
        let (send, recv) = connection
            .open_bi()
            .await
            .map_err(|error| connection_failure(&error))?;
        self.store_connection(peer, connection.clone());
        Ok((connection, send, recv))
    }

    fn acquire_peer_permit(
        &self,
        peer: EndpointId,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, DelegationTransportError> {
        let mut quotas = self
            .quotas
            .lock()
            .map_err(|_| DelegationTransportError::Unreachable)?;
        if quotas.len() >= MAX_PEER_CACHE_ENTRIES && !quotas.contains_key(&peer) {
            quotas.retain(|_, sem| sem.available_permits() < 32);
            if quotas.len() >= MAX_PEER_CACHE_ENTRIES {
                return Err(DelegationTransportError::Unreachable);
            }
        }
        // Acquire under the cache lock so pruning cannot replace a quota before its permit is held.
        quotas
            .entry(peer)
            .or_insert_with(|| Arc::new(Semaphore::new(32)))
            .clone()
            .try_acquire_owned()
            .map_err(|_| DelegationTransportError::Unreachable)
    }

    async fn exchange(
        &self,
        peer: EndpointId,
        request: &DelegationRequest,
    ) -> Result<DelegationResponse, DelegationTransportError> {
        request.validate_fields().map_err(|_| {
            DelegationTransportError::Rejected(RpcError::InvalidRequest.code().into())
        })?;
        let payload = serde_json::to_vec(&OutgoingRequestFrame {
            version: 1,
            request,
        })
        .map_err(|_| DelegationTransportError::Rejected(RpcError::InvalidRequest.code().into()))?;
        if payload.len().saturating_sub(24) > super::MAX_FRAME_BYTES {
            return Err(DelegationTransportError::Rejected(
                RpcError::InvalidRequest.code().into(),
            ));
        }
        if payload.is_empty() || payload.len() > super::MAX_FRAME_BYTES {
            return Err(DelegationTransportError::Rejected(
                RpcError::LimitExceeded.code().into(),
            ));
        }
        let _permit = self.acquire_peer_permit(peer)?;
        let address = self
            .routes
            .lock()
            .map_err(|_| DelegationTransportError::Unreachable)?
            .get(&peer)
            .cloned()
            .unwrap_or_else(|| EndpointAddr::new(peer));
        timeout(REQUEST_TIMEOUT, async {
            let (connection, mut send, mut recv) = self.open_stream(peer, address).await?;
            write_frame_bytes(&mut send, &payload)
                .await
                .map_err(|error| {
                    if connection.close_reason().is_some() {
                        self.evict_connection(peer, connection.stable_id());
                    }
                    if error == RpcError::Unavailable {
                        stream_failure(&connection, error)
                    } else {
                        DelegationTransportError::Rejected(error.code().into())
                    }
                })?;
            let response: ResponseFrame = read_frame(&mut recv).await.map_err(|error| {
                if connection.close_reason().is_some() {
                    self.evict_connection(peer, connection.stable_id());
                }
                stream_failure(&connection, error)
            })?;
            match response {
                ResponseFrame::Ok {
                    version: 1,
                    response,
                } => Ok(*response),
                ResponseFrame::Error {
                    version: 1,
                    code: RpcError::Unavailable | RpcError::Busy | RpcError::Internal,
                } => Err(DelegationTransportError::Unreachable),
                ResponseFrame::Error { version: 1, code } => {
                    Err(DelegationTransportError::Rejected(code.code().into()))
                }
                _ => Err(integrity(RpcError::InvalidFrame)),
            }
        })
        .await
        .map_err(|_| DelegationTransportError::Unreachable)?
    }
}

impl DelegationTransport for AgentClient {
    fn local_peer(&self) -> String {
        AgentClient::local_peer(self)
    }

    fn request<'a>(
        &'a self,
        node: &'a NodeIdentity,
        request: DelegationRequest,
    ) -> BoxFuture<'a, Result<DelegationResponse, DelegationTransportError>> {
        Box::pin(AgentClient::request(self, node, request))
    }

    fn observe_stream<'a>(
        &'a self,
        node: &'a NodeIdentity,
        key: crate::delegation::InvocationKey,
        after_cursor: u64,
        include_progress: bool,
    ) -> BoxFuture<'a, Option<Result<crate::delegation::RemoteEventStream, DelegationTransportError>>>
    {
        Box::pin(async move {
            Some(AgentClient::observe_stream(self, node, key, after_cursor, include_progress).await)
        })
    }
}

fn integrity(error: RpcError) -> DelegationTransportError {
    DelegationTransportError::Integrity(error.code().into())
}

fn connection_failure(error: &ConnectionError) -> DelegationTransportError {
    match error {
        ConnectionError::ApplicationClosed(close) if close.error_code == 1u32.into() => {
            DelegationTransportError::Rejected(RpcError::Forbidden.code().into())
        }
        ConnectionError::ApplicationClosed(close)
            if close.error_code == 0u32.into() || close.error_code == 2u32.into() =>
        {
            DelegationTransportError::Unreachable
        }
        ConnectionError::ApplicationClosed(_) | ConnectionError::VersionMismatch => {
            integrity(RpcError::InvalidFrame)
        }
        // ConnectionClosed, TransportError, TimedOut, LocallyClosed, Reset, and CidsExhausted are retryable disconnects.
        _ => DelegationTransportError::Unreachable,
    }
}

fn connect_failure(error: ConnectError) -> DelegationTransportError {
    match error {
        ConnectError::Connection { source, .. } => connection_failure(&source),
        ConnectError::Connecting { source, .. } => match source {
            ConnectingError::ConnectionError { source, .. } => connection_failure(&source),
            ConnectingError::HandshakeFailure { .. } | ConnectingError::LocallyRejected { .. } => {
                integrity(RpcError::InvalidFrame)
            }
            _ => DelegationTransportError::Unreachable,
        },
        ConnectError::Connect {
            source:
                ConnectWithOptsError::SelfConnect { .. }
                | ConnectWithOptsError::InvalidAlpn { .. }
                | ConnectWithOptsError::LocallyRejected { .. },
            ..
        } => integrity(RpcError::InvalidRequest),
        _ => DelegationTransportError::Unreachable,
    }
}

fn stream_failure(connection: &Connection, error: RpcError) -> DelegationTransportError {
    if error == RpcError::Unavailable {
        connection
            .close_reason()
            .as_ref()
            .map(connection_failure)
            .unwrap_or(DelegationTransportError::Unreachable)
    } else {
        integrity(error)
    }
}

fn validate_response(
    node: &NodeIdentity,
    request: &DelegationRequest,
    response: &DelegationResponse,
) -> Result<(), RpcError> {
    match response {
        DelegationResponse::Description { description } => {
            if !matches!(request, DelegationRequest::Describe { .. })
                || description.workspace != node.workspace
            {
                return Err(RpcError::Conflict);
            }
            validate_description(request.agent(), description)?;
        }
        DelegationResponse::NotAccepted => {
            if !matches!(
                request,
                DelegationRequest::Query { .. } | DelegationRequest::Observe { .. }
            ) {
                return Err(RpcError::InvalidFrame);
            }
        }
        DelegationResponse::HistoryLost => {
            if request.key().is_none() {
                return Err(RpcError::InvalidFrame);
            }
        }
        DelegationResponse::Snapshot { snapshot }
        | DelegationResponse::Observed { snapshot, .. } => {
            snapshot.validate().map_err(|_| RpcError::InvalidFrame)?;
            let key = request.key().ok_or(RpcError::InvalidFrame)?;
            if key.target != node.workspace
                || snapshot
                    .receipt
                    .as_ref()
                    .is_some_and(|receipt| receipt.key != *key)
            {
                return Err(RpcError::Conflict);
            }
            if let Some(receipt) = &snapshot.receipt {
                if !super::auth::valid_text(&receipt.child_run_id)
                    || !super::auth::valid_text(&receipt.child_thread_id)
                    || receipt.definition_hash.len() != 64
                    || !receipt
                        .definition_hash
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err(RpcError::InvalidFrame);
                }
                if let DelegationRequest::Submit { request } = request
                    && receipt.definition_hash != request.binding.definition_hash
                {
                    return Err(RpcError::Conflict);
                }
                if snapshot.approvals.iter().any(|approval| {
                    approval.run_id != receipt.child_run_id
                        || approval.status != crate::ApprovalStatus::Pending
                        || !super::auth::valid_text(&approval.id)
                        || !super::auth::valid_text(&approval.call_id)
                }) || snapshot
                    .unknown_call_ids
                    .iter()
                    .any(|call| !super::auth::valid_text(call))
                {
                    return Err(RpcError::InvalidFrame);
                }
            }
            if let DelegationResponse::Observed { events, .. } = response {
                let DelegationRequest::Observe { after_cursor, .. } = request else {
                    return Err(RpcError::InvalidFrame);
                };
                if snapshot.receipt.is_none()
                    || events.len() > 64
                    || snapshot.next_cursor < *after_cursor
                    || (snapshot.has_more && snapshot.next_cursor == *after_cursor)
                {
                    return Err(RpcError::InvalidFrame);
                }
                let mut cursor = *after_cursor;
                for event in events {
                    if event.seq <= cursor || event.seq > snapshot.next_cursor {
                        return Err(RpcError::InvalidFrame);
                    }
                    cursor = event.seq;
                }
            } else if snapshot.has_more {
                return Err(RpcError::InvalidFrame);
            }
        }
    }
    Ok(())
}

fn validate_description(
    agent: &DefinitionRef,
    description: &AgentDescription,
) -> Result<(), RpcError> {
    if description.agent != *agent {
        return Err(RpcError::Conflict);
    }
    if !super::auth::valid_text(&description.workspace.workspace_id)
        || !super::auth::valid_text(&description.workspace.incarnation)
        || !super::auth::valid_text(&description.agent.id)
        || !super::auth::valid_text(&description.agent.version)
        || description.max_steps == 0
        || description.definition_hash.len() != 64
        || !description
            .definition_hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(RpcError::InvalidFrame);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::frame::write_frame;
    use super::*;
    use crate::{
        AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus,
        ScriptedTurn,
        delegation::{AgentAddress, DelegateBinding, InvocationKey, SubmitRequest},
    };
    use iroh::{RelayMode, endpoint::presets, protocol::Router};

    async fn endpoint() -> Endpoint {
        Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")
            .unwrap()
            .bind()
            .await
            .unwrap()
    }

    fn agent() -> DefinitionRef {
        DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        }
    }

    #[derive(Debug)]
    enum TestReply {
        Disconnect,
        Frame(Box<ResponseFrame>),
    }

    fn identity() -> crate::delegation::WorkspaceIdentity {
        crate::delegation::WorkspaceIdentity {
            workspace_id: "remote-workspace".into(),
            incarnation: "remote-epoch".into(),
        }
    }

    fn invocation() -> InvocationKey {
        InvocationKey {
            caller: crate::delegation::WorkspaceIdentity {
                workspace_id: "caller-workspace".into(),
                incarnation: "caller-epoch".into(),
            },
            invocation_id: "stable-invocation".into(),
            target: identity(),
            agent: agent(),
        }
    }

    fn success_snapshot() -> crate::delegation::ChildSnapshot {
        crate::delegation::ChildSnapshot {
            receipt: Some(crate::delegation::AcceptanceReceipt {
                key: invocation(),
                child_run_id: "child-run".into(),
                child_thread_id: "child-thread".into(),
                definition_hash: "a".repeat(64),
                accepted_seq: 1,
            }),
            canceled_before_acceptance: false,
            status: Some(RunStatus::Success),
            output: Some(serde_json::Value::Null),
            error: None,
            approvals: vec![],
            unknown_call_ids: vec![],
            next_cursor: 1,
            has_more: false,
        }
    }

    #[test]
    fn bootstrap_description_validates_exact_agent_and_bounded_public_fields() {
        let description = AgentDescription {
            workspace: identity(),
            agent: agent(),
            definition_hash: "a".repeat(64),
            max_steps: usize::MAX,
        };
        assert!(validate_description(&agent(), &description).is_ok());
        let mut invalid = Vec::new();
        let mut changed = description.clone();
        changed.workspace.workspace_id.clear();
        invalid.push(changed);
        let mut changed = description.clone();
        changed.workspace.workspace_id = "w".repeat(257);
        invalid.push(changed);
        let mut changed = description.clone();
        changed.workspace.incarnation = "epoch\nprivate".into();
        invalid.push(changed);
        let mut changed = description.clone();
        changed.agent.version = "other".into();
        invalid.push(changed);
        let mut changed = description.clone();
        changed.definition_hash = "g".repeat(64);
        invalid.push(changed);
        let mut changed = description.clone();
        changed.definition_hash = "a".repeat(65);
        invalid.push(changed);
        let mut changed = description;
        changed.max_steps = 0;
        invalid.push(changed);
        for description in invalid {
            assert!(validate_description(&agent(), &description).is_err());
        }
    }

    #[tokio::test]
    async fn real_connections_classify_unreachable_rejection_and_integrity_without_reason_leak() {
        let mut wrong_receipt = success_snapshot();
        wrong_receipt.receipt.as_mut().unwrap().key.invocation_id = "different-invocation".into();
        let mut inconsistent = success_snapshot();
        inconsistent.output = None;
        let cases = vec![
            (TestReply::Disconnect, DelegationTransportError::Unreachable),
            (
                TestReply::Frame(Box::new(ResponseFrame::error(RpcError::Forbidden))),
                DelegationTransportError::Rejected("forbidden".into()),
            ),
            (
                TestReply::Frame(Box::new(ResponseFrame::error(RpcError::Busy))),
                DelegationTransportError::Unreachable,
            ),
            (
                TestReply::Frame(Box::new(ResponseFrame::error(RpcError::Internal))),
                DelegationTransportError::Unreachable,
            ),
            (
                TestReply::Frame(Box::new(ResponseFrame::error(RpcError::LimitExceeded))),
                DelegationTransportError::Rejected("limit_exceeded".into()),
            ),
            (
                TestReply::Frame(Box::new(ResponseFrame::Error {
                    version: 99,
                    code: RpcError::Internal,
                })),
                integrity(RpcError::InvalidFrame),
            ),
            (
                TestReply::Frame(Box::new(ResponseFrame::Ok {
                    version: 1,
                    response: Box::new(DelegationResponse::Snapshot {
                        snapshot: wrong_receipt,
                    }),
                })),
                integrity(RpcError::Conflict),
            ),
            (
                TestReply::Frame(Box::new(ResponseFrame::Ok {
                    version: 1,
                    response: Box::new(DelegationResponse::Snapshot {
                        snapshot: inconsistent,
                    }),
                })),
                integrity(RpcError::InvalidFrame),
            ),
        ];
        for (reply, expected) in cases {
            let (server, caller) = tokio::join!(endpoint(), endpoint());
            let router = Router::builder(server.clone())
                .accept(AGENT_ALPN, reply)
                .spawn();
            let client = AgentClient::new(caller.clone());
            client.set_route(server.addr()).unwrap();
            let node = NodeIdentity {
                public_key: server.id().to_string(),
                workspace: identity(),
            };
            let error = client
                .request(&node, DelegationRequest::Query { key: invocation() })
                .await
                .unwrap_err();
            assert_eq!(error, expected);
            assert!(!format!("{error:?}").contains("private"));
            router.shutdown().await.unwrap();
            caller.close().await;
        }
    }

    #[tokio::test]
    async fn successful_null_output_is_preserved_over_real_rpc() {
        let (server, caller) = tokio::join!(endpoint(), endpoint());
        let router = Router::builder(server.clone())
            .accept(
                AGENT_ALPN,
                TestReply::Frame(Box::new(ResponseFrame::Ok {
                    version: 1,
                    response: Box::new(DelegationResponse::Snapshot {
                        snapshot: success_snapshot(),
                    }),
                })),
            )
            .spawn();
        let client = AgentClient::new(caller.clone());
        client.set_route(server.addr()).unwrap();
        let node = NodeIdentity {
            public_key: server.id().to_string(),
            workspace: identity(),
        };
        let response = client
            .request(&node, DelegationRequest::Query { key: invocation() })
            .await
            .unwrap();
        let DelegationResponse::Snapshot { snapshot } = response else {
            panic!("must return a success snapshot");
        };
        assert_eq!(snapshot.output, Some(serde_json::Value::Null));
        router.shutdown().await.unwrap();
        caller.close().await;
    }

    #[tokio::test]
    async fn real_connection_and_rpc_quotas_are_retryable_and_resume_after_release() {
        let directory = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_agent(AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("unused")],
                },
            ))
            .unwrap();
        let runtime = Arc::new(
            Runtime::open(directory.path().join("quota.sqlite"), registry)
                .await
                .unwrap(),
        );
        let (server, caller) = tokio::join!(endpoint(), endpoint());
        let policy = AgentProtocol::new(
            runtime.clone(),
            &server,
            vec![AgentGrant {
                peer: caller.id(),
                agent: agent(),
                verbs: vec![AgentVerb::Describe],
            }],
        )
        .await
        .unwrap();
        let router = policy
            .register(Router::builder(server.clone()))
            .unwrap()
            .spawn();
        let client = AgentClient::new(caller.clone());
        client.set_route(server.addr()).unwrap();
        let node = NodeIdentity {
            public_key: server.id().to_string(),
            workspace: runtime.workspace_identity().await.unwrap(),
        };
        let quotas = [
            (policy.authorization.connections[&caller.id()].clone(), 32),
            (policy.authorization.peers[&caller.id()].clone(), 32),
            (policy.global_rpc.clone(), 128),
        ];
        let mut cached_id = None;
        for (quota, count) in quotas {
            let held = quota.acquire_many_owned(count).await.unwrap();
            assert_eq!(
                client
                    .request(&node, DelegationRequest::Describe { agent: agent() })
                    .await
                    .unwrap_err(),
                DelegationTransportError::Unreachable
            );
            drop(held);
            assert!(matches!(
                client
                    .request(&node, DelegationRequest::Describe { agent: agent() })
                    .await
                    .unwrap(),
                DelegationResponse::Description { .. }
            ));
            let current_id = client
                .cached_connection(server.id())
                .unwrap()
                .expect("live connection must be cached")
                .stable_id();
            if let Some(expected_id) = cached_id {
                assert_eq!(current_id, expected_id);
            } else {
                cached_id = Some(current_id);
            }
        }
        assert_eq!(
            client
                .describe(server.id(), agent())
                .await
                .unwrap()
                .workspace,
            node.workspace
        );
        // Simulate idle/remote close of the cached connection and ensure the next RPC transparently reconnects.
        client
            .cached_connection(server.id())
            .unwrap()
            .unwrap()
            .close(0u32.into(), b"idle");
        assert_eq!(
            client
                .describe(server.id(), agent())
                .await
                .unwrap()
                .workspace,
            node.workspace
        );
        assert_ne!(
            client
                .cached_connection(server.id())
                .unwrap()
                .unwrap()
                .stable_id(),
            cached_id.unwrap()
        );
        policy.drain().await.unwrap();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        router.shutdown().await.unwrap();
        caller.close().await;
    }

    impl ProtocolHandler for TestReply {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            let Self::Frame(response) = self else {
                connection.close(0u32.into(), b"private upstream detail must stay remote");
                return Ok(());
            };
            let (mut send, mut recv) = connection.accept_bi().await?;
            let _: RequestFrame = read_frame(&mut recv).await.map_err(AcceptError::from_err)?;
            let stopped = send.stopped();
            write_frame(&mut send, response)
                .await
                .map_err(AcceptError::from_err)?;
            let _ = timeout(INPUT_TIMEOUT, stopped).await;
            Ok(())
        }
    }

    #[test]
    fn sparse_event_pages_use_scan_cursor_and_reject_regression() {
        use crate::delegation::{
            AcceptanceReceipt, ChildSnapshot, DelegationEvent, WorkspaceIdentity,
        };
        let identity = WorkspaceIdentity {
            workspace_id: "child".into(),
            incarnation: "epoch".into(),
        };
        let node = NodeIdentity {
            public_key: "unused-in-pure-validation".into(),
            workspace: identity.clone(),
        };
        let key = InvocationKey {
            caller: identity.clone(),
            invocation_id: "invocation".into(),
            target: identity,
            agent: agent(),
        };
        let request = DelegationRequest::Observe {
            key: key.clone(),
            after_cursor: 2,
            wait_ms: 0,
        };
        let snapshot = ChildSnapshot {
            receipt: Some(AcceptanceReceipt {
                key,
                child_run_id: "child-run".into(),
                child_thread_id: "child-thread".into(),
                definition_hash: "a".repeat(64),
                accepted_seq: 1,
            }),
            canceled_before_acceptance: false,
            status: Some(RunStatus::Success),
            output: Some(serde_json::Value::Null),
            error: None,
            approvals: vec![],
            unknown_call_ids: vec![],
            next_cursor: 10,
            has_more: false,
        };
        let mut response = DelegationResponse::Observed {
            snapshot,
            events: vec![
                DelegationEvent {
                    seq: 3,
                    status: RunStatus::Success,
                },
                DelegationEvent {
                    seq: 9,
                    status: RunStatus::Success,
                },
            ],
        };
        assert!(validate_response(&node, &request, &response).is_ok());
        let mut missing_receipt = response.clone();
        if let DelegationResponse::Observed { snapshot, .. } = &mut missing_receipt {
            snapshot.receipt = None;
        }
        assert_eq!(
            validate_response(&node, &request, &missing_receipt),
            Err(RpcError::InvalidFrame)
        );
        if let DelegationResponse::Observed { events, .. } = &mut response {
            events.clear();
        }
        assert!(validate_response(&node, &request, &response).is_ok());
        if let DelegationResponse::Observed { snapshot, .. } = &mut response {
            snapshot.next_cursor = 1;
        }
        assert_eq!(
            validate_response(&node, &request, &response),
            Err(RpcError::InvalidFrame)
        );
    }

    #[tokio::test]
    async fn two_real_endpoints_submit_query_replay_and_reject_unauthorized_verb() {
        let directory = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_agent(AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("child result")],
                },
            ))
            .unwrap();
        let runtime = Arc::new(
            Runtime::open(directory.path().join("child.sqlite"), registry)
                .await
                .unwrap(),
        );
        let (server, caller) = tokio::join!(endpoint(), endpoint());
        let policy = AgentProtocol::new(
            runtime.clone(),
            &server,
            vec![AgentGrant {
                peer: caller.id(),
                agent: agent(),
                verbs: vec![
                    AgentVerb::Describe,
                    AgentVerb::Submit,
                    AgentVerb::Query,
                    AgentVerb::Observe,
                ],
            }],
        )
        .await
        .unwrap();
        let router = policy
            .register(Router::builder(server.clone()))
            .unwrap()
            .spawn();
        let client = AgentClient::new(caller.clone());
        client.set_route(server.addr()).unwrap();
        let description = client.describe(server.id(), agent()).await.unwrap();
        let identity = description.workspace.clone();
        let node = NodeIdentity {
            public_key: server.id().to_string(),
            workspace: identity.clone(),
        };
        let mut stale = node.clone();
        stale.workspace.incarnation = "stale-epoch".into();
        assert_eq!(
            client
                .request(&stale, DelegationRequest::Describe { agent: agent() })
                .await
                .unwrap_err(),
            integrity(RpcError::Conflict)
        );
        let key = InvocationKey {
            caller: crate::delegation::WorkspaceIdentity {
                workspace_id: "parent-workspace".into(),
                incarnation: "parent-epoch".into(),
            },
            invocation_id: "stable-child".into(),
            target: identity,
            agent: agent(),
        };
        let submission = SubmitRequest {
            key: key.clone(),
            parent_run_id: "parent-run".into(),
            parent_node_id: "delegate-node".into(),
            binding: DelegateBinding {
                alias: "child".into(),
                address: AgentAddress::Remote {
                    node: node.clone(),
                    agent: agent(),
                },
                definition_hash: description.definition_hash,
                max_steps: description.max_steps,
            },
            input: "explicit task only".into(),
        };
        let first = client
            .request(
                &node,
                DelegationRequest::Submit {
                    request: submission.clone(),
                },
            )
            .await
            .unwrap();
        let DelegationResponse::Snapshot { snapshot: first } = first else {
            panic!("must return a durable receipt");
        };
        let receipt = first.receipt.unwrap();
        let second = client
            .request(
                &node,
                DelegationRequest::Submit {
                    request: submission,
                },
            )
            .await
            .unwrap();
        let DelegationResponse::Snapshot { snapshot: second } = second else {
            panic!("must return the original receipt");
        };
        assert_eq!(second.receipt.unwrap(), receipt);
        let snapshot = timeout(Duration::from_secs(5), async {
            loop {
                let response = client
                    .request(&node, DelegationRequest::Query { key: key.clone() })
                    .await
                    .unwrap();
                let DelegationResponse::Snapshot { snapshot } = response else {
                    panic!("must return the same child call");
                };
                if snapshot.status == Some(RunStatus::Success) {
                    break snapshot;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(snapshot.receipt.unwrap(), receipt);
        let denied = client
            .request(
                &node,
                DelegationRequest::Cancel {
                    key: key.clone(),
                    command_id: "cancel-denied".into(),
                    request_hash: "a".repeat(64),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            denied,
            DelegationTransportError::Rejected("forbidden".into())
        );
        let observed = client
            .request(
                &node,
                DelegationRequest::Observe {
                    key,
                    after_cursor: 0,
                    wait_ms: 0,
                },
            )
            .await
            .unwrap();
        let DelegationResponse::Observed { snapshot, events } = observed else {
            panic!("must return an observation page");
        };
        assert!(snapshot.next_cursor > 0);
        assert!(events.len() <= 64);
        assert!(events.iter().all(|event| event.seq <= snapshot.next_cursor));
        policy.drain().await.unwrap();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        router.shutdown().await.unwrap();
        caller.close().await;
    }

    #[tokio::test]
    async fn handlers_bind_workspace_and_reject_different_router_endpoint() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = Arc::new(
            Runtime::open(directory.path().join("identity.sqlite"), Registry::new())
                .await
                .unwrap(),
        );
        let (first, second) = tokio::join!(endpoint(), endpoint());
        let handler = AgentProtocol::new(runtime.clone(), &first, vec![])
            .await
            .unwrap();
        assert_eq!(handler.local_peer(), first.id());
        assert_eq!(
            AgentClient::new(first.clone()).local_peer(),
            first.id().to_string()
        );
        assert!(handler.register(Router::builder(second.clone())).is_err());
        assert!(
            AgentProtocol::new(runtime.clone(), &second, vec![])
                .await
                .is_err()
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        tokio::join!(first.close(), second.close());
    }

    #[tokio::test]
    async fn unknown_peer_cannot_bootstrap_public_description() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = Arc::new(
            Runtime::open(directory.path().join("child.sqlite"), Registry::new())
                .await
                .unwrap(),
        );
        let (server, caller) = tokio::join!(endpoint(), endpoint());
        let policy = AgentProtocol::new(runtime.clone(), &server, vec![])
            .await
            .unwrap();
        let router = policy
            .register(Router::builder(server.clone()))
            .unwrap()
            .spawn();
        let client = AgentClient::new(caller.clone());
        client.set_route(server.addr()).unwrap();
        assert_eq!(
            client.describe(server.id(), agent()).await.unwrap_err(),
            DelegationTransportError::Rejected("forbidden".into())
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        router.shutdown().await.unwrap();
        caller.close().await;
    }

    #[tokio::test]
    async fn peer_quota_survives_cache_pressure_until_all_permits_are_released() {
        let endpoint = endpoint().await;
        let client = AgentClient::new(endpoint.clone());
        let peer = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let permits: Vec<_> = (0..32)
            .map(|_| client.acquire_peer_permit(peer).unwrap())
            .collect();
        assert!(client.acquire_peer_permit(peer).is_err());
        for index in 0..=MAX_PEER_CACHE_ENTRIES {
            let mut key = [0u8; 32];
            key[..8].copy_from_slice(&(index as u64 + 1).to_le_bytes());
            let other = iroh::SecretKey::from_bytes(&key).public();
            drop(client.acquire_peer_permit(other).unwrap());
        }
        assert!(client.acquire_peer_permit(peer).is_err());
        assert!(client.quotas.lock().unwrap().len() <= MAX_PEER_CACHE_ENTRIES);
        drop(permits);
        assert!(client.acquire_peer_permit(peer).is_ok());
        endpoint.close().await;
    }

    #[test]
    fn preencoded_error_frames_and_bounded_peer_cache_match_contract() {
        assert_eq!(
            BUSY_FRAME_PAYLOAD,
            serde_json::to_vec(&ResponseFrame::error(RpcError::Busy))
                .unwrap()
                .as_slice()
        );
        assert_eq!(
            LIMIT_EXCEEDED_FRAME_PAYLOAD,
            serde_json::to_vec(&ResponseFrame::error(RpcError::LimitExceeded))
                .unwrap()
                .as_slice()
        );
        assert_eq!(
            connection_failure(&ConnectionError::TimedOut),
            DelegationTransportError::Unreachable
        );
        assert_eq!(
            connection_failure(&ConnectionError::LocallyClosed),
            DelegationTransportError::Unreachable
        );
        assert_eq!(
            connection_failure(&ConnectionError::Reset),
            DelegationTransportError::Unreachable
        );
        assert_eq!(
            connection_failure(&ConnectionError::VersionMismatch),
            integrity(RpcError::InvalidFrame)
        );
        let mut cache = BoundedPeerCache::new();
        let mut peers = Vec::new();
        for index in 0..=MAX_PEER_CACHE_ENTRIES {
            let mut key = [0u8; 32];
            key[..8].copy_from_slice(&(index as u64 + 1).to_le_bytes());
            let peer = iroh::SecretKey::from_bytes(&key).public();
            peers.push(peer);
            cache.insert(peer, index);
        }
        assert_eq!(cache.entries.len(), MAX_PEER_CACHE_ENTRIES);
        assert!(cache.get(&peers[0]).is_none());
        assert_eq!(
            cache.get(&peers[MAX_PEER_CACHE_ENTRIES]),
            Some(&MAX_PEER_CACHE_ENTRIES)
        );
    }
}
