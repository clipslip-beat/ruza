//! Axum HTTP and WebSocket `/v1` server backed by a [`ruza::Runtime`].
//!
//! All durable state transitions, tool ledgers, memory updates, schedules, and evaluations execute
//! exclusively inside the SDK [`Runtime`]; this crate enforces loopback, Origin, and Bearer token
//! guards, single-use WebSocket connection tickets, structured error envelopes, and bounded drain.
//! A [`User`] has a token of their own and sees only their own threads.
//! [`A2aConfig`] also offers agents to other frameworks over the Agent2Agent protocol.

#![cfg_attr(docsrs, feature(doc_cfg))]
use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    Extension, Json, Router,
    extract::{
        ConnectInfo, DefaultBodyLimit, FromRequest, Path, Query, Request, State, WebSocketUpgrade,
        ws::{Message as WsMessage, WebSocket},
    },
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use ruza::{Error, ErrorCode, Resolution, Runtime, StartRun};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};
use tower_http::{cors::CorsLayer, services::ServeDir};

mod a2a;
#[cfg(feature = "iroh")]
pub mod iroh;
mod progress;
pub mod providers;
mod users;
pub use a2a::{A2aAgent, A2aConfig, A2aSkill};
#[cfg(feature = "iroh")]
pub use iroh::IrohTransport;
use users::CurrentUser;
pub use users::User;

#[derive(Clone, Default)]
pub struct ServerConfig {
    pub token: Option<String>,
    /// People with tokens of their own, who see only their own threads. Needs `token`, which is then
    /// the administrator's.
    pub users: Vec<User>,
    pub webhooks: Vec<WebhookBinding>,
    pub allowed_origin: Option<String>,
    pub assets: Option<PathBuf>,
    pub embedder: Option<Arc<dyn ruza::retrieval::Embedder>>,
    pub providers: Option<Arc<tokio::sync::Mutex<providers::ProviderStore>>>,
    /// When explicitly configured, expose authorized workflows at `/mcp`, reusing the server authentication.
    #[cfg(feature = "mcp")]
    pub mcp: Option<ruza::mcp::McpServer>,
    /// Lets agents built with other frameworks give tasks to these agents over A2A.
    pub a2a: Option<A2aConfig>,
    #[cfg(feature = "otel")]
    pub otlp_endpoint: Option<String>,
}

#[derive(Clone)]
pub struct WebhookBinding {
    name: String,
    token: String,
    thread_id: ruza::ThreadId,
    target: ruza::Target,
}

fn valid_hook_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

impl WebhookBinding {
    pub fn new(
        name: String,
        token: String,
        thread_id: ruza::ThreadId,
        target: ruza::Target,
    ) -> ruza::Result<Self> {
        if !valid_hook_id(&name)
            || token.is_empty()
            || token.trim() != token
            || !token.bytes().all(|b| b.is_ascii_graphic())
            || thread_id.trim().is_empty()
            || target.id.trim().is_empty()
            || target
                .version
                .as_deref()
                .is_none_or(|v| v.trim().is_empty())
        {
            return Err(Error::Invalid("invalid webhook binding".into()));
        }
        Ok(Self {
            name,
            token,
            thread_id,
            target,
        })
    }
}

impl ServerConfig {
    pub fn validate(&self) -> ruza::Result<()> {
        users::validate(&self.users, self.token.as_deref())?;
        let of_user = |token: &str| self.users.iter().any(|user| user.token == token);
        for (index, binding) in self.webhooks.iter().enumerate() {
            if self.token.as_deref() == Some(binding.token.as_str())
                || of_user(&binding.token)
                || self.webhooks[..index]
                    .iter()
                    .any(|other| other.name == binding.name || other.token == binding.token)
            {
                return Err(Error::Invalid(
                    "webhook names and tokens must be unique and separate from the access token"
                        .into(),
                ));
            }
        }
        if let Some(a2a) = &self.a2a {
            a2a.validate(self.token.is_some())?;
            let taken = |token: &str| {
                self.token.as_deref() == Some(token)
                    || of_user(token)
                    || self.webhooks.iter().any(|binding| binding.token == token)
            };
            if a2a.clients.iter().any(|(_, token)| taken(token)) {
                return Err(Error::Invalid(
                    "A2A clients must not share a token with the server, a user or a webhook"
                        .into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
struct AppState {
    runtime: Arc<Runtime>,
    // Fields drop in declaration order: the Runtime must be released before notifying the host owner that it has exited.
    _lifetime: TaskTrackerToken,
    token: Option<Arc<str>>,
    users: Arc<Vec<User>>,
    webhooks: Arc<Vec<WebhookBinding>>,
    origin: Option<String>,
    tickets: Arc<Mutex<TicketStore>>,
    shutdown: CancellationToken,
    sockets: TaskTracker,
    embedder: Option<Arc<dyn ruza::retrieval::Embedder>>,
    providers: Option<Arc<tokio::sync::Mutex<providers::ProviderStore>>>,
    a2a: Option<Arc<A2aConfig>>,
    #[cfg(feature = "otel")]
    otlp_endpoint: Option<String>,
}

const TICKET_TTL: Duration = Duration::from_secs(30);
const MAX_TICKETS: usize = 1024;

#[derive(Default)]
struct TicketStore {
    entries: HashMap<String, (ruza::RunId, Instant)>,
}

impl TicketStore {
    fn issue(&mut self, run_id: ruza::RunId, now: Instant) -> Result<String, Error> {
        self.entries.retain(|_, (_, expiry)| *expiry > now);
        if self.entries.len() >= MAX_TICKETS {
            return Err(Error::Conflict(
                "too many pending connection tickets, please try again later".into(),
            ));
        }
        let ticket = uuid::Uuid::new_v4().to_string();
        self.entries
            .insert(ticket.clone(), (run_id, now + TICKET_TTL));
        Ok(ticket)
    }

    fn consume(&mut self, ticket: &str, run_id: &ruza::RunId, now: Instant) -> bool {
        self.entries
            .remove(ticket)
            .is_some_and(|(bound_run, expiry)| bound_run == *run_id && expiry > now)
    }
}

enum ApiError {
    Sdk(Error),
    Unauthorized,
    EmbeddingUnavailable,
    #[cfg(feature = "otel")]
    ExportUnavailable,
    #[cfg(feature = "otel")]
    ExportFailed,
}
impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self::Sdk(error)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let ApiError::Sdk(error @ Error::ProcessorAbort { .. }) = &self {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(
                    json!({"error": error.processor_abort_body().expect("processor abort error")}),
                ),
            )
                .into_response();
        }
        let (status, code, message) = match self {
            #[cfg(feature = "otel")]
            ApiError::ExportUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::ExportUnavailable,
                "OTLP export endpoint is not configured".into(),
            ),
            #[cfg(feature = "otel")]
            ApiError::ExportFailed => (
                StatusCode::BAD_GATEWAY,
                ErrorCode::ExportFailed,
                "trace export failed".into(),
            ),
            ApiError::EmbeddingUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::EmbeddingUnavailable,
                "embedding model is not configured".into(),
            ),
            ApiError::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                ErrorCode::Unauthorized,
                "connection ticket is invalid or expired".into(),
            ),
            ApiError::Sdk(Error::NotFound(s)) => (StatusCode::NOT_FOUND, ErrorCode::NotFound, s),
            ApiError::Sdk(Error::Invalid(s)) => {
                (StatusCode::UNPROCESSABLE_ENTITY, ErrorCode::Invalid, s)
            }
            ApiError::Sdk(Error::Conflict(s)) => (StatusCode::CONFLICT, ErrorCode::Conflict, s),
            ApiError::Sdk(Error::Forbidden(s)) => (StatusCode::FORBIDDEN, ErrorCode::Forbidden, s),
            ApiError::Sdk(Error::DelegationBusy) => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::custom("delegation_busy"),
                "node admission quota is currently full, please try again later".into(),
            ),
            ApiError::Sdk(Error::Internal(s)) => {
                (StatusCode::INTERNAL_SERVER_ERROR, ErrorCode::Internal, s)
            }
            ApiError::Sdk(Error::Provider { code, message }) => {
                (StatusCode::BAD_GATEWAY, code, message.to_owned())
            }
            ApiError::Sdk(Error::KnownToolFailure { code, message, .. }) => (
                StatusCode::BAD_GATEWAY,
                code,
                if message.trim().is_empty() {
                    "tool invocation failed".into()
                } else {
                    message
                },
            ),
            ApiError::Sdk(Error::ContextBudgetExceeded) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::ContextBudgetExceeded,
                Error::ContextBudgetExceeded.to_string(),
            ),
            ApiError::Sdk(Error::ThreadBusy) => (
                StatusCode::CONFLICT,
                ErrorCode::ThreadBusy,
                Error::ThreadBusy.to_string(),
            ),
            ApiError::Sdk(Error::ShuttingDown) => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::ShuttingDown,
                Error::ShuttingDown.to_string(),
            ),
            ApiError::Sdk(Error::ProcessorAbort { .. }) => unreachable!(),
            ApiError::Sdk(other) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                other.code(),
                other.to_string(),
            ),
        };
        (
            status,
            Json(json!({"error": {"code": code, "message": message}})),
        )
            .into_response()
    }
}

type ApiResult<T> = Result<T, ApiError>;

#[cfg(feature = "iroh")]
#[derive(Clone, Copy)]
pub(crate) struct TrustedIroh;

fn trusted_provider_transport(request: &Request) -> bool {
    let local = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|info| info.0.ip().is_loopback());
    #[cfg(feature = "iroh")]
    let local = local || request.extensions().get::<TrustedIroh>().is_some();
    local
}

#[cfg(test)]
mod provider_transport_tests {
    use super::*;

    #[test]
    fn webhook_configuration_rejects_ambiguous_credentials() {
        let binding = WebhookBinding::new(
            "bot".into(),
            "secret".into(),
            "thread".into(),
            ruza::Target::new(ruza::TargetKind::Agent, "agent").with_version("1"),
        )
        .unwrap();
        assert!(
            ServerConfig {
                token: Some("secret".into()),
                webhooks: vec![binding.clone()],
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            ServerConfig {
                webhooks: vec![binding.clone(), binding],
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            WebhookBinding::new(
                "bad/name".into(),
                "secret".into(),
                "thread".into(),
                ruza::Target::new(ruza::TargetKind::Agent, "agent").with_version("1")
            )
            .is_err()
        );
        assert!(
            WebhookBinding::new(
                "bot".into(),
                "secret".into(),
                "thread".into(),
                ruza::Target::new(ruza::TargetKind::Agent, "agent")
            )
            .is_err()
        );
    }

    #[test]
    fn connection_identity_not_forwarded_headers_controls_configuration() {
        let mut request = Request::builder()
            .header("x-forwarded-for", "127.0.0.1")
            .body(axum::body::Body::empty())
            .unwrap();
        assert!(!trusted_provider_transport(&request));
        request
            .extensions_mut()
            .insert(ConnectInfo("192.0.2.1:1234".parse::<SocketAddr>().unwrap()));
        assert!(!trusted_provider_transport(&request));
        request
            .extensions_mut()
            .insert(ConnectInfo("127.0.0.1:1234".parse::<SocketAddr>().unwrap()));
        assert!(trusted_provider_transport(&request));
        #[cfg(feature = "iroh")]
        {
            request.extensions_mut().remove::<ConnectInfo<SocketAddr>>();
            request.extensions_mut().insert(TrustedIroh);
            assert!(trusted_provider_transport(&request));
        }
    }
}

pub fn router(runtime: Arc<Runtime>) -> Router {
    router_with_config(runtime, ServerConfig::default())
}

fn valid_origin(origin: &str) -> bool {
    origin.parse::<HeaderValue>().is_ok()
        && origin.split_once("://").is_some_and(|(scheme, authority)| {
            matches!(scheme, "http" | "https")
                && !authority.contains(['/', '?', '#', '@'])
                && authority.parse::<axum::http::uri::Authority>().is_ok()
        })
}

pub fn router_with_config(runtime: Arc<Runtime>, config: ServerConfig) -> Router {
    if config.validate().is_err() {
        return Router::new().fallback(|| async { StatusCode::SERVICE_UNAVAILABLE });
    }
    build_router(
        runtime,
        config,
        CancellationToken::new(),
        TaskTracker::new(),
        TaskTracker::new(),
    )
}

fn build_router(
    runtime: Arc<Runtime>,
    mut config: ServerConfig,
    shutdown: CancellationToken,
    sockets: TaskTracker,
    lifetimes: TaskTracker,
) -> Router {
    config.allowed_origin = config.allowed_origin.filter(|origin| valid_origin(origin));
    let state = AppState {
        runtime,
        _lifetime: lifetimes.token(),
        token: config.token.map(Arc::from),
        users: Arc::new(config.users),
        webhooks: Arc::new(config.webhooks),
        origin: config.allowed_origin.clone(),
        tickets: Arc::new(Mutex::new(TicketStore::default())),
        shutdown,
        sockets,
        embedder: config.embedder,
        providers: config.providers,
        a2a: config.a2a.map(Arc::new),
        #[cfg(feature = "otel")]
        otlp_endpoint: config.otlp_endpoint,
    };
    let shutdown_layer = state.shutdown.clone();
    let mut api = Router::new()
        .route("/v1/hooks/{name}", post(webhook))
        .route("/v1/catalog", get(catalog))
        .route("/v1/tasks", get(list_tasks).post(enqueue_task))
        .route("/v1/background-tasks/{id}", get(get_background_task))
        .route("/v1/runs/{id}/background-tasks", get(list_background_tasks))
        .route("/v1/tasks/{id}", get(get_task))
        .route("/v1/tasks/{id}/cancel", post(cancel_task))
        .route("/v1/tasks/{id}/retry", post(retry_task))
        .route("/v1/schedules", get(list_schedules).post(create_schedule))
        .route(
            "/v1/schedules/{id}",
            get(get_schedule).delete(delete_schedule),
        )
        .route("/v1/schedules/{id}/pause", post(pause_schedule))
        .route("/v1/schedules/{id}/resume", post(resume_schedule))
        .route("/v1/model-sources", get(model_sources))
        .route("/v1/providers", get(list_providers))
        .route("/v1/providers/{id}", axum::routing::put(put_provider))
        .route(
            "/v1/config/agents/{id}/draft",
            get(get_agent_draft).put(put_agent_draft),
        )
        .route("/v1/config/agents/{id}/publish", post(publish_agent))
        .route("/v1/config/agents/{id}/preview", post(preview_agent))
        .route(
            "/v1/definitions/{kind}/{id}/versions",
            get(list_definition_versions),
        )
        .route(
            "/v1/definitions/{kind}/{id}/versions/{version}",
            get(get_definition),
        )
        .route("/v1/datasets", get(list_datasets))
        .route("/v1/datasets/{id}/versions", post(save_dataset))
        .route("/v1/datasets/{id}/versions/{version}", get(get_dataset))
        .route(
            "/v1/experiments",
            get(list_experiments).post(start_experiment),
        )
        .route("/v1/experiments/compare", get(compare_experiments))
        .route("/v1/experiments/{id}", get(get_experiment))
        .route("/v1/experiments/{id}/cancel", post(cancel_experiment))
        .route("/v1/experiments/{id}/resume", post(resume_experiment))
        .route("/v1/ws-tickets", post(issue_ticket))
        .route("/v1/threads", get(list_threads).post(create_thread))
        .route(
            "/v1/threads/{id}",
            get(get_thread).put(update_thread).delete(delete_thread),
        )
        .route("/v1/threads/{id}/export", get(export_thread))
        .route("/v1/threads/{id}/fork", post(fork_thread))
        .route(
            "/v1/threads/import",
            post(import_thread).layer(DefaultBodyLimit::max(MAX_EXPORT_BYTES)),
        )
        .route("/v1/resources/{id}", axum::routing::delete(delete_resource))
        .route("/v1/threads/{id}/messages", get(messages))
        .route("/v1/threads/{id}/compact", post(compact_thread))
        .route(
            "/v1/threads/{id}/inbox",
            get(list_thread_inbox)
                .post(enqueue_thread_inbox)
                .layer(DefaultBodyLimit::max(MAX_RUN_BODY_BYTES)),
        )
        .route(
            "/v1/threads/{id}/inbox/{inbox_id}/cancel",
            post(cancel_thread_inbox),
        )
        .route(
            "/v1/threads/{id}/working-memory",
            get(get_thread_memory).put(put_thread_memory),
        )
        .route(
            "/v1/resources/{id}/working-memory",
            get(get_resource_memory).put(put_resource_memory),
        )
        .route(
            "/v1/threads/{id}/observations",
            get(list_thread_observations).post(add_thread_observation),
        )
        .route(
            "/v1/threads/{id}/observations/prune",
            post(prune_thread_observations),
        )
        .route(
            "/v1/resources/{id}/observations",
            get(list_resource_observations).post(add_resource_observation),
        )
        .route(
            "/v1/resources/{id}/observations/prune",
            post(prune_resource_observations),
        )
        .route(
            "/v1/threads/{id}/documents",
            get(list_thread_documents).post(ingest_thread_document),
        )
        .route(
            "/v1/resources/{id}/documents",
            get(list_resource_documents).post(ingest_resource_document),
        )
        .route(
            "/v1/threads/{id}/documents/{source_id}",
            axum::routing::delete(delete_thread_document),
        )
        .route(
            "/v1/resources/{id}/documents/{source_id}",
            axum::routing::delete(delete_resource_document),
        )
        .route("/v1/threads/{id}/retrieval/search", post(search_thread))
        .route("/v1/resources/{id}/retrieval/search", post(search_resource))
        .route(
            "/v1/runs",
            get(list_runs)
                .post(start)
                .layer(DefaultBodyLimit::max(MAX_RUN_BODY_BYTES)),
        )
        .route("/v1/runs/suspended", get(list_suspended_runs))
        .route("/v1/runs/{id}", get(get_run))
        .route("/v1/runs/{id}/resume", post(resume_run))
        .route("/v1/runs/{id}/trace", get(trace))
        .route("/v1/runs/{id}/usage", get(run_usage))
        .route("/v1/runs/{id}/approvals", get(list_approvals))
        .route("/v1/runs/{id}/nodes", get(list_nodes))
        .route("/v1/runs/{id}/code-mode-calls", get(list_code_mode_calls))
        .route("/v1/runs/{id}/children", get(list_children))
        .route("/v1/runs/{id}/children/{child_id}", get(get_child))
        .route(
            "/v1/runs/{id}/children/{child_id}/cancel",
            post(cancel_child),
        )
        .route(
            "/v1/runs/{id}/children/{child_id}/approvals/{approval_id}",
            post(decide_child_approval),
        )
        .route(
            "/v1/runs/{id}/children/{child_id}/resolve",
            post(resolve_child),
        )
        .route("/v1/runs/{id}/waits", get(list_waits))
        .route(
            "/v1/runs/{id}/ruza-signals",
            get(list_signals).post(submit_signal),
        )
        .route("/v1/runs/{id}/events", get(events))
        .route("/v1/runs/{id}/events/ws", get(events_ws))
        .route("/v1/runs/{id}/progress/ws", get(progress::progress_ws))
        .route("/v1/runs/{id}/cancel", post(cancel))
        .route("/v1/runs/{id}/scores", get(list_run_scores).post(score_run))
        .route("/v1/runs/{id}/scores/exact", post(score_exact))
        .route("/v1/runs/{id}/calls/{call_id}/resolve", post(resolve))
        .route(
            "/v1/runs/{id}/tool-calls/{call_id}/approve",
            post(approve_tool_call),
        )
        .route(
            "/v1/runs/{id}/tool-calls/{call_id}/decline",
            post(decline_tool_call),
        );
    #[cfg(feature = "otel")]
    {
        api = api.route("/v1/runs/{id}/trace/export", post(export_trace));
    }
    if state.a2a.is_some() {
        let rpc = post(a2a::rpc).layer(DefaultBodyLimit::max(MAX_RUN_BODY_BYTES));
        api = api
            .route("/.well-known/agent-card.json", get(a2a::first_card))
            .route(
                "/a2a/{agent}/.well-known/agent-card.json",
                get(a2a::agent_card),
            )
            .route("/a2a/{agent}", rpc.clone())
            // Some HTTP clients append a slash to the URL of the card.
            .route("/a2a/{agent}/", rpc);
    }
    #[cfg(feature = "mcp")]
    if let Some(mcp) = config.mcp {
        // Host and Origin are already validated by the outer layer; MCP sessions end together with shutdown.
        let mut mcp_config = ruza::mcp::McpHttpConfig::default().disable_allowed_hosts();
        mcp_config.cancellation_token = shutdown_layer.clone();
        api = api.nest_service("/mcp", mcp.into_http_service_with_config(mcp_config));
    }
    if let Some(assets) = config.assets {
        api = api.fallback_service(ServeDir::new(assets).append_index_html_on_directories(true));
    }
    let mut api: Router = api
        .layer(middleware::from_fn_with_state(state.clone(), authenticate))
        .with_state(state);
    if let Some(origin) = config
        .allowed_origin
        .and_then(|v| v.parse::<HeaderValue>().ok())
    {
        api = api.layer(
            CorsLayer::new()
                .allow_origin(origin)
                .allow_methods([
                    axum::http::Method::GET,
                    axum::http::Method::POST,
                    axum::http::Method::PUT,
                    axum::http::Method::DELETE,
                ])
                .allow_headers([
                    header::AUTHORIZATION,
                    header::CONTENT_TYPE,
                    header::HeaderName::from_static("mcp-session-id"),
                    header::HeaderName::from_static("mcp-protocol-version"),
                    header::HeaderName::from_static("last-event-id"),
                    header::HeaderName::from_static("a2a-version"),
                ])
                .expose_headers([header::HeaderName::from_static("mcp-session-id")]),
        );
    }
    api.layer(middleware::from_fn(normalize_rejections))
        .layer(middleware::from_fn_with_state(
            shutdown_layer,
            cancel_request,
        ))
}

struct SharedRequestBody(Arc<Mutex<axum::body::Body>>);

impl http_body::Body for SharedRequestBody {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut *self.0.lock().expect("request body lock poisoned")).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0
            .lock()
            .expect("request body lock poisoned")
            .is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0
            .lock()
            .expect("request body lock poisoned")
            .size_hint()
    }
}

async fn cancel_request(
    State(shutdown): State<CancellationToken>,
    request: Request,
    next: Next,
) -> Response {
    use http_body::Body as _;

    let (parts, body) = request.into_parts();
    let body = Arc::new(Mutex::new(body));
    let request = Request::from_parts(
        parts,
        axum::body::Body::new(SharedRequestBody(body.clone())),
    );
    let response = {
        let handler = next.run(request);
        tokio::pin!(handler);
        tokio::select! {
            _ = shutdown.cancelled() => None,
            response = &mut handler => Some(response),
        }
    };
    if let Some(response) = response {
        return response;
    }
    // Drop the handler first, then drain the remaining request body within a bound so unread TCP data cannot reset the response.
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        let mut bytes = 0usize;
        loop {
            let frame = std::future::poll_fn(|cx| {
                Pin::new(&mut *body.lock().expect("request body lock poisoned")).poll_frame(cx)
            })
            .await;
            match frame {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        bytes = bytes.saturating_add(data.len());
                        if bytes > 1024 * 1024 {
                            break;
                        }
                    }
                }
                _ => break,
            }
        }
    })
    .await;
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::CONNECTION, "close")],
        Json(json!({"error":{"code":ErrorCode::ShuttingDown,"message":"server is stopping"}})),
    )
        .into_response()
}

pub async fn serve(
    listener: TcpListener,
    runtime: Arc<Runtime>,
    config: ServerConfig,
) -> std::io::Result<()> {
    serve_with_shutdown(listener, runtime, config, shutdown_signal()).await
}

pub async fn serve_with_shutdown<F>(
    listener: TcpListener,
    runtime: Arc<Runtime>,
    config: ServerConfig,
    signal: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_inner(
        listener,
        runtime,
        config,
        signal,
        #[cfg(feature = "iroh")]
        None,
    )
    .await
}

#[cfg(feature = "iroh")]
pub async fn serve_with_iroh(
    listener: TcpListener,
    runtime: Arc<Runtime>,
    config: ServerConfig,
    transport: IrohTransport,
) -> std::io::Result<()> {
    serve_with_iroh_shutdown(listener, runtime, config, transport, shutdown_signal()).await
}

#[cfg(feature = "iroh")]
pub async fn serve_with_iroh_shutdown<F>(
    listener: TcpListener,
    runtime: Arc<Runtime>,
    config: ServerConfig,
    transport: IrohTransport,
    signal: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_inner(listener, runtime, config, signal, Some(transport)).await
}

async fn serve_inner<F>(
    listener: TcpListener,
    runtime: Arc<Runtime>,
    config: ServerConfig,
    signal: F,
    #[cfg(feature = "iroh")] transport: Option<IrohTransport>,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    config.validate().map_err(|error| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, error.to_string())
    })?;
    if config
        .allowed_origin
        .as_deref()
        .is_some_and(|origin| !valid_origin(origin))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "allowed origins must be explicit Origins",
        ));
    }
    if config.token.as_deref() == Some("") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "access token must not be empty",
        ));
    }
    #[cfg(feature = "iroh")]
    if transport.is_some() && config.token.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "iroh must be configured with an access token",
        ));
    }
    if !listener.local_addr()?.ip().is_loopback() && config.token.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "non-local listening must be configured with a token",
        ));
    }
    let shutdown = CancellationToken::new();
    let sockets = TaskTracker::new();
    let lifetimes = TaskTracker::new();
    // axum signals connection completion before the connection future is dropped, so also wait for the Router state to be released.
    let result: std::io::Result<()> = async {
        let router = build_router(
            runtime.clone(),
            config,
            shutdown.clone(),
            sockets.clone(),
            lifetimes.clone(),
        );
        #[cfg(feature = "iroh")]
        let iroh_connections = TaskTracker::new();
        #[cfg(feature = "iroh")]
        let iroh_accepting = TaskTracker::new();
        #[cfg(feature = "iroh")]
        let iroh_streams = TaskTracker::new();
        #[cfg(feature = "iroh")]
        let iroh_release = CancellationToken::new();
        #[cfg(feature = "iroh")]
        let iroh_accept = async {
            match &transport {
                Some(transport) => {
                    transport
                        .accept(
                            router.clone(),
                            shutdown.clone(),
                            iroh_release.clone(),
                            iroh_connections.clone(),
                            iroh_accepting.clone(),
                            iroh_streams.clone(),
                        )
                        .await
                }
                None => std::future::pending::<()>().await,
            }
        };
        #[cfg(feature = "iroh")]
        tokio::pin!(iroh_accept);
        let http = axum::serve(
            listener,
            router
                .clone()
                .into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown.clone().cancelled_owned());
        let http = std::future::IntoFuture::into_future(http);
        tokio::pin!(http);
        tokio::pin!(signal);
        #[cfg(feature = "iroh")]
        let mut iroh_stopped = false;
        #[cfg(feature = "iroh")]
        let early_result = tokio::select! {
            result = &mut http => Some(result),
            _ = &mut signal => None,
            _ = &mut iroh_accept => {
                iroh_stopped = true;
                None
            },
        };
        #[cfg(not(feature = "iroh"))]
        let early_result = tokio::select! {
            result = &mut http => Some(result),
            _ = &mut signal => None,
        };
        shutdown.cancel();
        #[cfg(feature = "iroh")]
        if let Some(transport) = &transport {
            transport.stop_accepting();
        }
        tracing::info!("server is waiting for runs to exit safely");
        let drain = async {
            match early_result {
                Some(result) => result,
                None => tokio::time::timeout(Duration::from_secs(10), &mut http)
                    .await
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "HTTP connection drain timed out",
                        )
                    })?,
            }
        };
        let drain_runtime = async {
            // Native RPC completes durable admission and its response first, then closes the single execution source.
            #[cfg(feature = "iroh")]
            let agent_result = match &transport {
                Some(transport) => transport.drain_agent().await,
                None => Ok(()),
            };
            let runtime_result = runtime
                .shutdown(Duration::from_secs(10))
                .await
                .map_err(std::io::Error::other);
            #[cfg(feature = "iroh")]
            agent_result?;
            runtime_result
        };
        let (http_result, runtime_result) = tokio::join!(drain, drain_runtime);
        #[cfg(feature = "iroh")]
        if transport.is_some() && !iroh_stopped {
            (&mut iroh_accept).await;
        }
        #[cfg(feature = "iroh")]
        let accepting_result = {
            iroh_accepting.close();
            tokio::time::timeout(Duration::from_secs(10), iroh_accepting.wait())
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "iroh admission drain timed out",
                    )
                })
        };
        #[cfg(feature = "iroh")]
        let stream_result = {
            iroh_streams.close();
            tokio::time::timeout(Duration::from_secs(10), iroh_streams.wait())
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "iroh HTTP stream drain timed out",
                    )
                })
        };
        sockets.close();
        let sockets_result = tokio::time::timeout(Duration::from_secs(1), sockets.wait())
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "WebSocket connection exit timed out",
                )
            });
        #[cfg(feature = "iroh")]
        let iroh_result = {
            iroh_release.cancel();
            iroh_connections.close();
            tokio::time::timeout(Duration::from_secs(10), iroh_connections.wait())
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "iroh connection drain timed out",
                    )
                })
        };
        #[cfg(feature = "iroh")]
        let endpoint_result = match &transport {
            Some(transport) => transport.close().await,
            None => Ok(()),
        };
        runtime_result?;
        http_result?;
        sockets_result?;
        #[cfg(feature = "iroh")]
        iroh_result?;
        #[cfg(feature = "iroh")]
        stream_result?;
        #[cfg(feature = "iroh")]
        accepting_result?;
        #[cfg(feature = "iroh")]
        endpoint_result?;
        #[cfg(feature = "iroh")]
        if iroh_stopped {
            return Err(std::io::Error::other("iroh accept loop ended unexpectedly"));
        }
        Ok(())
    }
    .await;
    lifetimes.close();
    let lifetime_result = tokio::time::timeout(Duration::from_secs(1), lifetimes.wait())
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "HTTP state holder release timed out",
            )
        });
    result?;
    lifetime_result
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = terminate.recv() => {},
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let byte_a = a.get(i).copied().unwrap_or(0);
        let byte_b = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(byte_a ^ byte_b);
    }
    std::hint::black_box(diff) == 0
}

async fn authenticate(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    if state.token.is_none() {
        let safe_host = request
            .headers()
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.parse::<axum::http::uri::Authority>().ok())
            .is_some_and(|authority| {
                let host = authority
                    .host()
                    .trim_start_matches('[')
                    .trim_end_matches(']');
                host.eq_ignore_ascii_case("localhost")
                    || host
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            });
        if !safe_host {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({"error":{"code":ErrorCode::Forbidden,"message":"local server only accepts loopback addresses"}})),
            )
                .into_response();
        }
    }
    if let Some(origin) = request.headers().get(header::ORIGIN) {
        let origin = origin.to_str().unwrap_or("");
        let same_host = valid_origin(origin)
            && origin
                .parse::<axum::http::Uri>()
                .ok()
                .and_then(|u| u.authority().map(|a| a.to_string()))
                .zip(
                    request
                        .headers()
                        .get(header::HOST)
                        .and_then(|h| h.to_str().ok()),
                )
                .is_some_and(|(authority, host)| authority.eq_ignore_ascii_case(host));
        if !same_host && state.origin.as_deref() != Some(origin) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({"error":{"code":ErrorCode::Forbidden,"message":"origin not allowed"}})),
            )
                .into_response();
        }
    }
    let segments: Vec<_> = request.uri().path().split('/').collect();
    if request.method() == axum::http::Method::POST
        && let ["", "v1", "hooks", name] = segments.as_slice()
        && let Some(binding) = state.webhooks.iter().find(|binding| binding.name == *name)
    {
        let valid = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .is_some_and(|v| constant_time_eq(v.as_bytes(), binding.token.as_bytes()));
        if valid {
            return next.run(request).await;
        }
        return (StatusCode::UNAUTHORIZED, Json(json!({"error":{"code":ErrorCode::Unauthorized,"message":"valid webhook token required"}}))).into_response();
    }
    if let Some(a2a) = &state.a2a {
        match segments.as_slice() {
            // Clients read the card to learn how to authenticate.
            ["", ".well-known", "agent-card.json"]
            | ["", "a2a", _, ".well-known", "agent-card.json"] => return next.run(request).await,
            ["", "a2a", _] | ["", "a2a", _, ""] => {
                let Some(client) = a2a.client(request.headers()) else {
                    return (
                        StatusCode::UNAUTHORIZED,
                        [(header::WWW_AUTHENTICATE, "Bearer")],
                        Json(json!({"error":{"code":ErrorCode::Unauthorized,"message":"valid A2A client token required"}})),
                    )
                        .into_response();
                };
                request.extensions_mut().insert(client);
                return next.run(request).await;
            }
            _ => {}
        }
    }
    if let Some(token) = &state.token {
        if matches!(
            segments.as_slice(),
            ["", "v1", "runs", id, "events" | "progress", "ws"] if !id.is_empty()
        ) {
            return next.run(request).await;
        }
        let valid = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .is_some_and(|v| !token.is_empty() && constant_time_eq(v.as_bytes(), token.as_bytes()));
        if !valid {
            let Some(user) = users::find(&state.users, request.headers()) else {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error":{"code":ErrorCode::Unauthorized,"message":"valid access token required"}})),
                )
                    .into_response();
            };
            if let Err(error) = user
                .check(&state, request.method(), request.uri().path())
                .await
            {
                return ApiError::from(error).into_response();
            }
            request.extensions_mut().insert(user);
        }
    }
    next.run(request).await
}

async fn normalize_rejections(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    let is_api = path == "/v1" || path.starts_with("/v1/");
    let response = next.run(request).await;
    if is_api
        && (response.status().is_client_error() || response.status().is_server_error())
        && !response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v.as_bytes().starts_with(b"application/json"))
    {
        let (status, code, message) = match response.status() {
            StatusCode::BAD_REQUEST
            | StatusCode::UNSUPPORTED_MEDIA_TYPE
            | StatusCode::UNPROCESSABLE_ENTITY => (
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::Invalid,
                "invalid request parameters or JSON format",
            ),
            StatusCode::NOT_FOUND => (
                StatusCode::NOT_FOUND,
                ErrorCode::NotFound,
                "resource not found",
            ),
            StatusCode::METHOD_NOT_ALLOWED => (
                StatusCode::METHOD_NOT_ALLOWED,
                ErrorCode::MethodNotAllowed,
                "method not allowed",
            ),
            StatusCode::PAYLOAD_TOO_LARGE => (
                StatusCode::PAYLOAD_TOO_LARGE,
                ErrorCode::PayloadTooLarge,
                "request body too large",
            ),
            status if status.is_server_error() => {
                (status, ErrorCode::Internal, "internal server error")
            }
            status => (status, ErrorCode::Invalid, "invalid request"),
        };
        let (mut parts, _) = response.into_parts();
        parts.status = status;
        parts.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        parts.headers.remove(header::CONTENT_LENGTH);
        parts.headers.remove(header::CONTENT_ENCODING);
        let body =
            axum::body::Body::from(json!({"error":{"code":code,"message":message}}).to_string());
        return Response::from_parts(parts, body);
    }
    response
}

async fn enqueue_task(
    State(s): State<AppState>,
    Json(spec): Json<ruza::harness::TaskSpec>,
) -> ApiResult<impl IntoResponse> {
    Ok((
        StatusCode::ACCEPTED,
        Json(s.runtime.enqueue_task(spec).await?),
    ))
}
async fn list_tasks(State(s): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(json!({"tasks":s.runtime.list_tasks().await?})))
}
async fn get_task(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<ruza::harness::TaskRecord>> {
    Ok(Json(s.runtime.get_task(&id).await?))
}
#[derive(serde::Serialize)]
struct PublicBackgroundTaskSpec {
    request_id: String,
    target: ruza::DefinitionRef,
    due_at: chrono::DateTime<chrono::Utc>,
}

#[derive(serde::Serialize)]
struct PublicBackgroundTaskSummary {
    id: String,
    spec: PublicBackgroundTaskSpec,
    run_id: Option<ruza::RunId>,
    enqueue_state: Option<ruza::harness::EnqueueState>,
    created_at: String,
}

#[derive(serde::Serialize)]
struct PublicBackgroundTask {
    task: PublicBackgroundTaskSummary,
    parent_run_id: ruza::RunId,
    parent_call_id: ruza::CallId,
    parent_thread_id: ruza::ThreadId,
    child_status: Option<ruza::RunStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_child: Option<ruza::harness::background::BackgroundRemoteChildRecord>,
    inbox_id: Option<String>,
    continuation_run_id: Option<ruza::RunId>,
    continuation_status: Option<ruza::RunStatus>,
    inbox_status: Option<ruza::harness::ThreadInboxStatus>,
    cancel_requested: bool,
    created_at: String,
}

fn public_background_task(
    record: ruza::harness::background::BackgroundTaskRecord,
) -> PublicBackgroundTask {
    PublicBackgroundTask {
        task: PublicBackgroundTaskSummary {
            id: record.task.id,
            spec: PublicBackgroundTaskSpec {
                request_id: record.task.spec.request_id,
                target: record.task.spec.target,
                due_at: record.task.spec.due_at,
            },
            run_id: record.task.run_id,
            enqueue_state: record.task.enqueue_state,
            created_at: record.task.created_at,
        },
        parent_run_id: record.parent_run_id,
        parent_call_id: record.parent_call_id,
        parent_thread_id: record.parent_thread_id,
        child_status: record.child_status,
        remote_child: record.remote_child,
        inbox_id: record.inbox_id,
        continuation_run_id: record.continuation_run_id,
        continuation_status: record.continuation_status,
        inbox_status: record.inbox_status,
        cancel_requested: record.cancel_requested,
        created_at: record.created_at,
    }
}

async fn get_background_task(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<PublicBackgroundTask>> {
    Ok(Json(public_background_task(
        s.runtime.get_background_task(&id).await?,
    )))
}

async fn list_background_tasks(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<serde_json::Value>> {
    s.runtime.get_run(&id).await?;
    let tasks = s.runtime.list_background_tasks(Some(&id)).await?;
    Ok(Json(
        json!({"tasks": tasks.into_iter().map(public_background_task).collect::<Vec<_>>()}),
    ))
}

async fn cancel_task(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<ruza::harness::TaskRecord>> {
    Ok(Json(s.runtime.cancel_task(&id).await?))
}
async fn retry_task(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<ruza::harness::TaskRecord>> {
    Ok(Json(s.runtime.retry_task(&id).await?))
}
#[derive(Deserialize)]
struct ScheduleInput {
    #[serde(default)]
    id: Option<String>,
    target: ruza::DefinitionRef,
    #[serde(default)]
    input: serde_json::Value,
    trigger: ruza::harness::ScheduleTrigger,
    #[serde(default)]
    overlap_policy: ruza::harness::OverlapPolicy,
    #[serde(default)]
    missed_policy: ruza::harness::MissedPolicy,
}
fn schedule_json(record: ruza::harness::ScheduleRecord) -> serde_json::Value {
    let paused = record.status == ruza::harness::ScheduleStatus::Paused;
    json!({
        "id": record.id,
        "revision": record.revision,
        "status": record.status,
        "paused": paused,
        "target": record.spec.target,
        "input": record.spec.input,
        "trigger": record.spec.trigger,
        "spec": record.spec,
        "next_fire_at": record.next_fire_at,
        "next_run_at": record.next_fire_at,
        "last_fired_at": record.last_fired_at,
        "last_run_at": record.last_fired_at,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
    })
}
async fn list_schedules(State(s): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let schedules: Vec<serde_json::Value> = s
        .runtime
        .list_schedules()
        .await?
        .into_iter()
        .map(schedule_json)
        .collect();
    Ok(Json(json!({"schedules": schedules})))
}
async fn create_schedule(
    State(s): State<AppState>,
    Json(input): Json<ScheduleInput>,
) -> ApiResult<impl IntoResponse> {
    let id = input
        .id
        .unwrap_or_else(|| format!("sch_{}", uuid::Uuid::new_v4().simple()));
    let spec = ruza::harness::ScheduleSpec {
        id,
        target: input.target,
        input: input.input,
        trigger: input.trigger,
        overlap_policy: input.overlap_policy,
        missed_policy: input.missed_policy,
    };
    let record = s.runtime.create_schedule(spec).await?;
    Ok((StatusCode::CREATED, Json(schedule_json(record))))
}
async fn get_schedule(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(schedule_json(s.runtime.get_schedule(&id).await?)))
}
async fn pause_schedule(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(schedule_json(s.runtime.pause_schedule(&id).await?)))
}
async fn resume_schedule(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(schedule_json(s.runtime.resume_schedule(&id).await?)))
}
async fn delete_schedule(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    s.runtime.delete_schedule(&id).await?;
    Ok(Json(json!({"deleted": true})))
}
async fn catalog(State(s): State<AppState>) -> ApiResult<Json<ruza::Catalog>> {
    Ok(Json(s.runtime.catalog().await?))
}
async fn model_sources(State(s): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({"models":s.runtime.model_sources()}))
}
async fn list_providers(
    State(s): State<AppState>,
    request: Request,
) -> ApiResult<Json<serde_json::Value>> {
    let can_configure = s.providers.is_some() && trusted_provider_transport(&request);
    let providers = match &s.providers {
        Some(store) => store.lock().await.status(&s.runtime).await?,
        None => Vec::new(),
    };
    Ok(Json(
        json!({"providers":providers,"demo_mode":providers::ProviderStore::demo_mode(&s.runtime),"can_configure":can_configure}),
    ))
}

async fn put_provider(
    State(s): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    if !trusted_provider_transport(&request) {
        return provider_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "current connection cannot modify model configuration",
        );
    }
    let Some(store) = &s.providers else {
        return provider_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "provider_unavailable",
            "model configuration is unavailable",
        );
    };
    let Some(provider) = providers::ProviderId::parse(&id) else {
        return provider_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "model provider not found",
        );
    };
    let Json(input) = match Json::<providers::ProviderUpdate>::from_request(request, &s).await {
        Ok(input) => input,
        Err(_) => {
            return provider_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid model configuration request",
            );
        }
    };
    match store
        .lock()
        .await
        .save_and_activate(&s.runtime, provider, input)
        .await
    {
        Ok(status) => Json(status).into_response(),
        Err(Error::Invalid(_)) => provider_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
            "invalid model configuration",
        ),
        Err(Error::Conflict(_)) => provider_error(
            StatusCode::CONFLICT,
            "conflict",
            "model configuration conflicts with existing definition",
        ),
        Err(_) => provider_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "model configuration failed to complete; please check server status and retry",
        ),
    }
}

fn provider_error(status: StatusCode, code: &'static str, message: &'static str) -> Response {
    (
        status,
        Json(json!({"error":{"code":code,"message":message}})),
    )
        .into_response()
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DraftInput {
    expected_revision: u64,
    config: ruza::config::AgentConfig,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishInput {
    expected_revision: u64,
}
async fn get_agent_draft(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(json!({"draft":s.runtime.get_agent_draft(&id).await?})))
}
async fn put_agent_draft(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<DraftInput>,
) -> ApiResult<Json<ruza::config::AgentDraft>> {
    Ok(Json(
        s.runtime
            .save_agent_draft(&id, input.expected_revision, input.config)
            .await?,
    ))
}
async fn publish_agent(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<PublishInput>,
) -> ApiResult<Json<ruza::DefinitionRef>> {
    Ok(Json(
        s.runtime
            .publish_agent_config(&id, input.expected_revision)
            .await?,
    ))
}
async fn preview_agent(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<ruza::AgentPreviewRequest>,
) -> ApiResult<Json<ruza::Run>> {
    Ok(Json(s.runtime.preview_agent(&id, input).await?.run))
}
async fn list_definition_versions(
    State(s): State<AppState>,
    Path((kind, id)): Path<(ruza::DefinitionKind, String)>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"definitions":s.runtime.list_definition_versions(kind, &id).await?}),
    ))
}
async fn get_definition(
    State(s): State<AppState>,
    Path((kind, id, version)): Path<(ruza::DefinitionKind, String, String)>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(json!(
        s.runtime
            .get_definition(&ruza::DefinitionRef { kind, id, version })
            .await?
    )))
}
#[derive(Deserialize, Default)]
struct ThreadInput {
    title: Option<String>,
    resource_id: Option<String>,
}
async fn create_thread(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Json(mut input): Json<ThreadInput>,
) -> ApiResult<impl IntoResponse> {
    if let Some(Extension(user)) = user {
        let own = user.resource_id.to_string();
        if input.resource_id.is_some_and(|asked| asked != own) {
            return Err(Error::Forbidden("threads of a user belong to that user".into()).into());
        }
        input.resource_id = Some(own);
    }
    Ok((
        StatusCode::CREATED,
        Json(
            s.runtime
                .create_thread(input.title, input.resource_id)
                .await?,
        ),
    ))
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum ArchivedFilter {
    #[default]
    #[serde(rename = "false")]
    Active,
    #[serde(rename = "true")]
    Archived,
    All,
}
#[derive(Deserialize, Default)]
struct ThreadQuery {
    #[serde(default)]
    archived: ArchivedFilter,
}
async fn list_threads(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Query(query): Query<ThreadQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let archived = match query.archived {
        ArchivedFilter::Active => Some(false),
        ArchivedFilter::Archived => Some(true),
        ArchivedFilter::All => None,
    };
    let threads = match user {
        Some(Extension(user)) => {
            s.runtime
                .list_threads_of(&user.resource_id, archived)
                .await?
        }
        None => s.runtime.list_threads_filtered(archived).await?,
    };
    Ok(Json(json!({"threads": threads})))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadUpdate {
    title: Option<String>,
    archived: Option<bool>,
}
async fn get_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<ruza::Thread>> {
    Ok(Json(s.runtime.get_thread(&id).await?))
}
async fn export_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<ruza::ThreadExport>> {
    Ok(Json(s.runtime.export_thread(&id).await?))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkInput {
    /// The last run that the copy has.
    #[serde(default)]
    through_run_id: Option<ruza::RunId>,
}
async fn fork_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<ForkInput>,
) -> ApiResult<impl IntoResponse> {
    let thread = s.runtime.fork_thread(&id, input.through_run_id.as_ref());
    Ok((StatusCode::CREATED, Json(thread.await?)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportQuery {
    resource_id: Option<String>,
}
/// Users import for themselves, whoever the thread belonged to where it came from.
async fn import_thread(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Query(query): Query<ImportQuery>,
    Json(export): Json<ruza::ThreadExport>,
) -> ApiResult<Json<ruza::Thread>> {
    let resource = match (&user, query.resource_id) {
        (Some(user), Some(resource)) if resource != *user.resource_id => {
            return Err(Error::Forbidden("users import only for themselves".into()).into());
        }
        (Some(user), _) => Some(user.resource_id.to_string()),
        (None, resource) => resource,
    };
    let thread = s.runtime.import_thread(export, resource.as_deref());
    Ok(Json(thread.await?))
}
async fn delete_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<serde_json::Value>> {
    s.runtime.delete_thread(&id).await?;
    Ok(Json(json!({"deleted": true})))
}
/// Deletes everything about a resource, often a user: its threads, notes and documents.
async fn delete_resource(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let threads = s.runtime.delete_resource(&id).await?;
    Ok(Json(json!({"deleted_threads": threads})))
}
/// Summarizes the older part of a thread now and waits for the summary.
async fn compact_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<serde_json::Value>> {
    let outcome = s.runtime.compact_thread(&id).await?;
    Ok(Json(match outcome {
        Some(ruza::memory::CompactionOutcome::Summarized(message)) => {
            serde_json::json!({"status": "summarized", "message": message})
        }
        Some(ruza::memory::CompactionOutcome::Superseded) => {
            serde_json::json!({"status": "superseded", "message": null})
        }
        Some(_) => serde_json::json!({"status": "unknown", "message": null}),
        None => serde_json::json!({"status": "nothing_to_compact", "message": null}),
    }))
}
async fn update_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<ThreadUpdate>,
) -> ApiResult<Json<ruza::Thread>> {
    Ok(Json(
        s.runtime
            .update_thread(&id, input.title, input.archived)
            .await?,
    ))
}
#[derive(Deserialize)]
struct MessageQuery {
    #[serde(default = "default_message_limit")]
    limit: u32,
    before: Option<String>,
    after: Option<String>,
}
fn default_message_limit() -> u32 {
    50
}
async fn messages(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Query(q): Query<MessageQuery>,
) -> ApiResult<Json<ruza::MessagePage>> {
    Ok(Json(
        s.runtime
            .message_page(&id, q.limit, q.before.as_deref(), q.after.as_deref())
            .await?,
    ))
}
#[derive(Deserialize)]
struct MemoryInput {
    expected_revision: u64,
    content: String,
}
async fn thread_scope(
    runtime: &Runtime,
    thread_id: ruza::ThreadId,
) -> ApiResult<ruza::memory::MemoryScope> {
    let thread = runtime.get_thread(&thread_id).await?;
    Ok(ruza::memory::MemoryScope {
        resource_id: thread.resource_id,
        thread_id: Some(thread_id),
    })
}
async fn get_thread_memory(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = thread_scope(&s.runtime, id).await?;
    Ok(Json(
        json!({"memory": s.runtime.get_working_memory(&scope).await?}),
    ))
}
async fn put_thread_memory(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<MemoryInput>,
) -> ApiResult<Json<ruza::memory::WorkingMemory>> {
    let scope = thread_scope(&s.runtime, id).await?;
    Ok(Json(
        s.runtime
            .update_working_memory(&scope, input.expected_revision, &input.content)
            .await?,
    ))
}
async fn get_resource_memory(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = ruza::memory::MemoryScope {
        resource_id: id,
        thread_id: None,
    };
    Ok(Json(
        json!({"memory": s.runtime.get_working_memory(&scope).await?}),
    ))
}
async fn put_resource_memory(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<MemoryInput>,
) -> ApiResult<Json<ruza::memory::WorkingMemory>> {
    let scope = ruza::memory::MemoryScope {
        resource_id: id,
        thread_id: None,
    };
    Ok(Json(
        s.runtime
            .update_working_memory(&scope, input.expected_revision, &input.content)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WebhookInput {
    event_id: String,
    input: serde_json::Value,
}

async fn webhook(
    State(s): State<AppState>,
    Path(name): Path<String>,
    headers: axum::http::HeaderMap,
    Json(input): Json<WebhookInput>,
) -> ApiResult<impl IntoResponse> {
    let binding = s
        .webhooks
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| Error::NotFound("webhook does not exist".into()))?;
    let authorized = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|v| constant_time_eq(v.as_bytes(), binding.token.as_bytes()));
    if !authorized {
        return Err(ApiError::Unauthorized);
    }
    if !valid_hook_id(&input.event_id) {
        return Err(Error::Invalid("invalid webhook event id".into()).into());
    }
    let item = s
        .runtime
        .enqueue_thread_message(StartRun {
            request_id: format!("webhook:{}:{}:{}", name.len(), name, input.event_id),
            thread_id: binding.thread_id.clone(),
            target: binding.target.clone(),
            input: input.input,
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({}),
        })
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id": item.id, "seq": item.seq, "status": item.status, "run_id": item.run_id})),
    ))
}

/// Body limit of the routes that take agent input. JSON escapes can double the size of a text, so
/// input within the runtime's own limit always gets through; other routes keep the 2 MiB default.
const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;
const MAX_RUN_BODY_BYTES: usize = 2 * ruza::MAX_AGENT_INPUT_BYTES + 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadInboxInput {
    request_id: String,
    #[serde(default)]
    thread_id: Option<ruza::ThreadId>,
    target: ruza::Target,
    input: serde_json::Value,
    #[serde(default)]
    retrieval_refs: Vec<ruza::retrieval::RetrievalRef>,
    #[serde(default)]
    context_window: Option<ruza::memory::ContextWindow>,
    #[serde(default)]
    request_context: Option<serde_json::Value>,
}
async fn list_thread_inbox(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"items": s.runtime.list_thread_inbox(&id).await?}),
    ))
}
async fn enqueue_thread_inbox(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    user: Option<Extension<CurrentUser>>,
    Json(input): Json<ThreadInboxInput>,
) -> ApiResult<impl IntoResponse> {
    if let (Some(Extension(user)), Some(context)) = (user, &input.request_context) {
        user.may_send(context)?;
    }
    if let Some(body_thread_id) = &input.thread_id
        && body_thread_id != &id
    {
        return Err(Error::Invalid("thread_id in body does not match path".into()).into());
    }
    let start = StartRun {
        request_id: input.request_id,
        thread_id: id,
        target: input.target,
        input: input.input,
        retrieval_refs: input.retrieval_refs,
        context_window: input.context_window.unwrap_or_default(),
        request_context: input.request_context.unwrap_or_else(|| json!({})),
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(s.runtime.enqueue_thread_message(start).await?),
    ))
}
async fn cancel_thread_inbox(
    State(s): State<AppState>,
    Path((id, inbox_id)): Path<(ruza::ThreadId, String)>,
) -> ApiResult<Json<ruza::harness::ThreadInboxItem>> {
    let owned = s
        .runtime
        .list_thread_inbox(&id)
        .await?
        .into_iter()
        .any(|item| item.id == inbox_id);
    if !owned {
        return Err(Error::NotFound("inbox item does not exist".into()).into());
    }
    Ok(Json(s.runtime.cancel_thread_inbox(&inbox_id).await?))
}

fn default_observation_category() -> String {
    "general".into()
}
fn default_observation_importance() -> u8 {
    50
}
fn default_observation_limit() -> usize {
    100
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum ObservationStatusFilter {
    #[default]
    Active,
    Superseded,
    Pruned,
    All,
}
#[derive(Deserialize)]
struct ListObservationsQuery {
    #[serde(default)]
    status: ObservationStatusFilter,
    #[serde(default)]
    category: Option<String>,
    #[serde(default = "default_observation_limit")]
    limit: usize,
}
#[derive(Deserialize)]
struct CreateObservationInput {
    #[serde(default = "default_observation_category")]
    category: String,
    #[serde(default = "default_observation_importance")]
    importance: u8,
    content: String,
    #[serde(default)]
    source_run_id: Option<ruza::RunId>,
    #[serde(default)]
    supersede_id: Option<String>,
}
#[derive(Deserialize)]
struct PruneObservationsInput {
    max_keep: usize,
}
fn observation_json(obs: ruza::memory::Observation) -> serde_json::Value {
    let resource_id = obs.scope.resource_id.clone();
    let thread_id = obs.scope.thread_id.clone();
    let mut value = serde_json::to_value(&obs).unwrap_or_else(|_| json!({}));
    if let Some(map) = value.as_object_mut() {
        map.insert("resource_id".into(), json!(resource_id));
        if let Some(tid) = thread_id {
            map.insert("thread_id".into(), json!(tid));
        }
    }
    value
}
async fn list_observations_in_scope(
    s: &AppState,
    scope: ruza::memory::MemoryScope,
    q: ListObservationsQuery,
) -> ApiResult<Json<serde_json::Value>> {
    if !(1..=1000).contains(&q.limit) {
        return Err(Error::Invalid("limit must be between 1 and 1000".into()).into());
    }
    let status = match q.status {
        ObservationStatusFilter::Active => Some(ruza::memory::ObservationStatus::Active),
        ObservationStatusFilter::Superseded => Some(ruza::memory::ObservationStatus::Superseded),
        ObservationStatusFilter::Pruned => Some(ruza::memory::ObservationStatus::Pruned),
        ObservationStatusFilter::All => None,
    };
    let query = ruza::memory::ObservationQuery {
        scope,
        status,
        category: q.category,
        limit: q.limit,
    };
    let observations: Vec<serde_json::Value> = s
        .runtime
        .list_observations(&query)
        .await?
        .into_iter()
        .map(observation_json)
        .collect();
    Ok(Json(json!({"observations": observations})))
}
async fn add_observation_in_scope(
    s: &AppState,
    scope: ruza::memory::MemoryScope,
    input: CreateObservationInput,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let new_obs = ruza::memory::NewObservation {
        scope,
        category: input.category,
        importance: input.importance,
        content: input.content,
        source_run_id: input.source_run_id,
    };
    let created = match input.supersede_id {
        Some(old_id) => s.runtime.supersede_observation(&old_id, new_obs).await?,
        None => s.runtime.add_observation(new_obs).await?,
    };
    Ok((StatusCode::CREATED, Json(observation_json(created))))
}
async fn prune_observations_in_scope(
    s: &AppState,
    scope: ruza::memory::MemoryScope,
    input: PruneObservationsInput,
) -> ApiResult<Json<serde_json::Value>> {
    let pruned = s.runtime.prune_observations(&scope, input.max_keep).await?;
    let remaining = if input.max_keep == 0 {
        0
    } else {
        s.runtime
            .list_observations(
                &ruza::memory::ObservationQuery::new(scope).with_limit(input.max_keep.min(10_000)),
            )
            .await?
            .len()
    };
    Ok(Json(json!({"pruned": pruned, "remaining": remaining})))
}
async fn list_thread_observations(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Query(q): Query<ListObservationsQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = thread_scope(&s.runtime, id).await?;
    list_observations_in_scope(&s, scope, q).await
}
async fn add_thread_observation(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<CreateObservationInput>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let scope = thread_scope(&s.runtime, id).await?;
    add_observation_in_scope(&s, scope, input).await
}
async fn prune_thread_observations(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<PruneObservationsInput>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = thread_scope(&s.runtime, id).await?;
    prune_observations_in_scope(&s, scope, input).await
}
async fn list_resource_observations(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<ListObservationsQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    list_observations_in_scope(&s, resource_scope(id), q).await
}
async fn add_resource_observation(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<CreateObservationInput>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    add_observation_in_scope(&s, resource_scope(id), input).await
}
async fn prune_resource_observations(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<PruneObservationsInput>,
) -> ApiResult<Json<serde_json::Value>> {
    prune_observations_in_scope(&s, resource_scope(id), input).await
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum RetrievalMode {
    Keyword,
    Vector,
    Hybrid,
}
#[derive(Deserialize)]
struct DocumentInput {
    mode: RetrievalMode,
    source_id: String,
    text: String,
    #[serde(default = "default_chunk_size")]
    chunk_size: usize,
    #[serde(default)]
    metadata: ruza::retrieval::DocumentMetadata,
    #[serde(default)]
    format: Option<ruza::retrieval::DocumentFormat>,
    #[serde(default)]
    chunk_strategy: Option<ruza::retrieval::ChunkStrategy>,
    #[serde(default)]
    chunk_overlap: Option<usize>,
}
fn default_chunk_size() -> usize {
    512
}
#[derive(Deserialize)]
struct SearchInput {
    mode: RetrievalMode,
    query: String,
    #[serde(default = "default_search_limit", alias = "top_k")]
    limit: usize,
    #[serde(default)]
    metadata_filter: ruza::retrieval::DocumentMetadata,
    #[serde(default)]
    fusion: ruza::retrieval::HybridFusion,
    #[serde(default)]
    rerank: bool,
    #[serde(default)]
    candidate_pool: Option<usize>,
}
fn default_search_limit() -> usize {
    5
}
fn resource_scope(id: String) -> ruza::memory::MemoryScope {
    ruza::memory::MemoryScope {
        resource_id: id,
        thread_id: None,
    }
}
async fn ingest_document(
    s: &AppState,
    scope: &ruza::memory::MemoryScope,
    input: DocumentInput,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    if !(1..=4096).contains(&input.chunk_size) {
        return Err(Error::Invalid("chunk_size must be between 1 and 4096".into()).into());
    }
    let use_rich =
        input.format.is_some() || input.chunk_strategy.is_some() || input.chunk_overlap.is_some();
    let version = if use_rich {
        let document = ruza::retrieval::Document {
            source_id: input.source_id.clone(),
            format: input
                .format
                .unwrap_or(ruza::retrieval::DocumentFormat::Text),
            content: input.text,
            metadata: input.metadata,
        };
        let options = ruza::retrieval::ChunkOptions {
            max_size: input.chunk_size,
            overlap: input.chunk_overlap.unwrap_or(0),
            strategy: input.chunk_strategy.unwrap_or_default(),
        };
        match input.mode {
            RetrievalMode::Keyword => {
                s.runtime
                    .ingest_keyword_document(scope, &document, options)
                    .await?
            }
            RetrievalMode::Vector | RetrievalMode::Hybrid => {
                let embedder = s.embedder.as_ref().ok_or(ApiError::EmbeddingUnavailable)?;
                s.runtime
                    .ingest_document(scope, &document, options, embedder.as_ref())
                    .await?
            }
        }
    } else {
        match input.mode {
            RetrievalMode::Keyword => {
                s.runtime
                    .ingest_keyword_text_with_metadata(
                        scope,
                        &input.source_id,
                        &input.text,
                        input.chunk_size,
                        &input.metadata,
                    )
                    .await?
            }
            RetrievalMode::Vector | RetrievalMode::Hybrid => {
                let embedder = s.embedder.as_ref().ok_or(ApiError::EmbeddingUnavailable)?;
                s.runtime
                    .ingest_text_with_metadata(
                        scope,
                        &input.source_id,
                        &input.text,
                        input.chunk_size,
                        &input.metadata,
                        embedder.as_ref(),
                    )
                    .await?
            }
        }
    };
    Ok((
        StatusCode::CREATED,
        Json(json!({"source_id": input.source_id, "version": version})),
    ))
}
async fn ingest_thread_document(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<DocumentInput>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let scope = thread_scope(&s.runtime, id).await?;
    ingest_document(&s, &scope, input).await
}
async fn ingest_resource_document(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<DocumentInput>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    ingest_document(&s, &resource_scope(id), input).await
}
async fn search_scope(
    s: &AppState,
    scope: &ruza::memory::MemoryScope,
    input: SearchInput,
) -> ApiResult<Json<serde_json::Value>> {
    if !(1..=100).contains(&input.limit) {
        return Err(Error::Invalid("limit must be between 1 and 100".into()).into());
    }
    let hits = match input.mode {
        RetrievalMode::Keyword => {
            s.runtime
                .search_keywords_filtered(scope, &input.query, input.limit, &input.metadata_filter)
                .await?
        }
        RetrievalMode::Vector => {
            let embedder = s.embedder.as_ref().ok_or(ApiError::EmbeddingUnavailable)?;
            s.runtime
                .search_filtered(
                    scope,
                    &input.query,
                    input.limit,
                    embedder.as_ref(),
                    &input.metadata_filter,
                )
                .await?
        }
        RetrievalMode::Hybrid => {
            let embedder = s.embedder.as_ref().ok_or(ApiError::EmbeddingUnavailable)?;
            let hybrid_query =
                ruza::retrieval::HybridSearchQuery::new(scope.clone(), input.query, input.limit)
                    .with_fusion(input.fusion)
                    .with_filter(input.metadata_filter);
            if input.rerank {
                let reranker = ruza::retrieval::LexicalReranker::new();
                let pool = input
                    .candidate_pool
                    .unwrap_or_else(|| input.limit.saturating_mul(4).clamp(20, 100));
                s.runtime
                    .search_hybrid_reranked(embedder.as_ref(), &reranker, &hybrid_query, pool)
                    .await?
            } else {
                s.runtime
                    .search_hybrid(embedder.as_ref(), &hybrid_query)
                    .await?
            }
        }
    };
    Ok(Json(json!({"hits": hits})))
}
async fn search_thread(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
    Json(input): Json<SearchInput>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = thread_scope(&s.runtime, id).await?;
    search_scope(&s, &scope, input).await
}
async fn search_resource(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<SearchInput>,
) -> ApiResult<Json<serde_json::Value>> {
    search_scope(&s, &resource_scope(id), input).await
}
async fn delete_thread_document(
    State(s): State<AppState>,
    Path((id, source)): Path<(ruza::ThreadId, String)>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = thread_scope(&s.runtime, id).await?;
    Ok(Json(
        json!({"deleted":s.runtime.delete_document(&scope, &source).await?}),
    ))
}
async fn delete_resource_document(
    State(s): State<AppState>,
    Path((id, source)): Path<(String, String)>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"deleted":s.runtime.delete_document(&resource_scope(id), &source).await?}),
    ))
}
async fn list_thread_documents(
    State(s): State<AppState>,
    Path(id): Path<ruza::ThreadId>,
) -> ApiResult<Json<serde_json::Value>> {
    let scope = thread_scope(&s.runtime, id).await?;
    Ok(Json(
        json!({"documents":s.runtime.list_documents(&scope).await?}),
    ))
}
async fn list_resource_documents(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"documents":s.runtime.list_documents(&resource_scope(id)).await?}),
    ))
}

#[derive(Deserialize)]
struct DatasetInput {
    #[serde(alias = "cases")]
    items: Vec<ruza::eval::DatasetItem>,
}
async fn list_datasets(State(s): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"datasets":s.runtime.list_dataset_versions().await?}),
    ))
}
async fn save_dataset(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<DatasetInput>,
) -> ApiResult<impl IntoResponse> {
    Ok((
        StatusCode::CREATED,
        Json(s.runtime.save_dataset_version(&id, input.items).await?),
    ))
}
async fn get_dataset(
    State(s): State<AppState>,
    Path((id, version)): Path<(String, i64)>,
) -> ApiResult<Json<ruza::eval::DatasetVersion>> {
    Ok(Json(
        s.runtime
            .get_dataset_version(&ruza::eval::DatasetRef { id, version })
            .await?,
    ))
}
async fn start_experiment(
    State(s): State<AppState>,
    Json(input): Json<ruza::eval::ExperimentSpec>,
) -> ApiResult<impl IntoResponse> {
    Ok((
        StatusCode::ACCEPTED,
        Json(s.runtime.start_experiment(input).await?),
    ))
}
async fn list_experiments(State(s): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"experiments":s.runtime.list_experiments().await?}),
    ))
}
async fn get_experiment(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<ruza::eval::Experiment>> {
    Ok(Json(s.runtime.get_experiment(&id).await?))
}
async fn cancel_experiment(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<ruza::eval::Experiment>> {
    Ok(Json(s.runtime.cancel_experiment(&id).await?))
}
async fn resume_experiment(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<ruza::eval::Experiment>> {
    Ok(Json(s.runtime.resume_experiment(&id).await?))
}
#[derive(Deserialize)]
struct CompareQuery {
    baseline: String,
    candidate: String,
}
async fn compare_experiments(
    State(s): State<AppState>,
    Query(q): Query<CompareQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"cases":s.runtime.compare_experiments(&q.baseline, &q.candidate).await?}),
    ))
}
#[derive(Deserialize)]
struct RunQuery {
    thread_id: Option<ruza::ThreadId>,
}
async fn list_runs(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Query(q): Query<RunQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let runs = match (user, &q.thread_id) {
        (Some(Extension(user)), None) => s.runtime.list_runs_of(&user.resource_id).await?,
        (user, thread_id) => {
            if let (Some(Extension(user)), Some(id)) = (user, thread_id) {
                user.owns_thread(&s, id).await?;
            }
            s.runtime.list_runs(thread_id.as_ref()).await?
        }
    };
    Ok(Json(json!({"runs": runs})))
}
async fn start(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Json(input): Json<StartRunInput>,
) -> ApiResult<impl IntoResponse> {
    if let Some(Extension(user)) = user {
        user.owns_thread(&s, &input.run.thread_id).await?;
        user.may_send(&input.run.request_context)?;
    }
    let run = match input.budget {
        Some(budget) => s.runtime.start_with_budget(input.run, budget).await?,
        None => s.runtime.start(input.run).await?,
    };
    Ok((StatusCode::ACCEPTED, Json(run)))
}

#[derive(Deserialize)]
struct StartRunInput {
    #[serde(flatten)]
    run: StartRun,
    budget: Option<ruza::BudgetSpec>,
}
async fn get_run(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<ruza::Run>> {
    Ok(Json(s.runtime.get_run(&id).await?))
}
async fn run_usage(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<ruza::RunUsage>> {
    Ok(Json(s.runtime.get_run_usage(&id).await?))
}
async fn trace(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<ruza::observability::TraceProjection>> {
    Ok(Json(s.runtime.trace(&id).await?))
}
#[cfg(feature = "otel")]
async fn export_trace(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<serde_json::Value>> {
    let trace = s.runtime.trace(&id).await?;
    let endpoint = s
        .otlp_endpoint
        .as_deref()
        .ok_or(ApiError::ExportUnavailable)?;
    let report = trace
        .export_otlp(endpoint)
        .await
        .map_err(|_| ApiError::ExportFailed)?;
    Ok(Json(json!(report)))
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum WaitFilter {
    Pending,
}
#[derive(Deserialize)]
struct WaitQuery {
    status: Option<WaitFilter>,
}
async fn list_waits(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(query): Query<WaitQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"waits":s.runtime.waits(&id, query.status.is_some()).await?}),
    ))
}
#[derive(Deserialize)]
struct SuspendedQuery {
    thread_id: Option<ruza::ThreadId>,
    resource_id: Option<String>,
}
async fn list_suspended_runs(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Query(mut query): Query<SuspendedQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    if let Some(Extension(user)) = user {
        query.resource_id = Some(user.resource_id.to_string());
    }
    Ok(Json(
        json!({"runs":s.runtime.list_suspended_runs(query.thread_id.as_ref(), query.resource_id.as_deref()).await?}),
    ))
}
async fn resume_run(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Json(input): Json<ruza::ResumeRequest>,
) -> ApiResult<Json<ruza::Run>> {
    Ok(Json(s.runtime.resume(&id, input).await?))
}
/// A new admission returns 202; an idempotent replay of the same original with the same `signal_id` returns 200.
async fn submit_signal(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Json(input): Json<ruza::harness::signal::SignalRequest>,
) -> ApiResult<impl IntoResponse> {
    let ack = s.runtime.ruza_submit_signal(&id, input).await?;
    let status = if ack.created {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(ack.record)))
}
async fn list_signals(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(json!({"signals": s.runtime.ruza_signals(&id).await?})))
}
#[derive(Deserialize)]
struct CodeModeCallsQuery {
    outer_call_id: Option<ruza::CallId>,
}

async fn list_code_mode_calls(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(query): Query<CodeModeCallsQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let calls = s
        .runtime
        .list_code_mode_calls(&id, query.outer_call_id.as_ref())
        .await?;
    let calls: Vec<_> = calls.into_iter().map(code_mode_call_json).collect();
    Ok(Json(json!({"calls": calls})))
}

fn code_mode_call_json(call: ruza::code_mode::CodeModeCallRecord) -> serde_json::Value {
    let mut value = json!({
        "id": call.id, "run_id": call.run_id, "outer_call_id": call.outer_call_id,
        "ordinal": call.ordinal, "tool_id": call.tool_id, "version": call.version,
        "input": call.input, "status": call.status,
        "created_at": call.created_at, "updated_at": call.updated_at,
    });
    if let Some(output) = call.output {
        value["output"] = output;
    }
    if let Some(time) = call.reconciled_at {
        value["reconciled_at"] = json!(time);
    }
    value
}

async fn list_nodes(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(json!({"nodes": s.runtime.nodes(&id).await?})))
}
#[derive(Deserialize)]
struct ChildrenQuery {
    #[serde(default = "default_children_limit")]
    limit: u32,
    after_cursor: Option<String>,
    #[serde(default)]
    pending_only: bool,
}

fn default_children_limit() -> u32 {
    50
}

async fn list_children(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(q): Query<ChildrenQuery>,
) -> ApiResult<Json<ruza::delegation::ChildInvocationPage>> {
    if !(1..=100).contains(&q.limit) {
        return Err(Error::Invalid("limit must be between 1 and 100".into()).into());
    }
    Ok(Json(
        s.runtime
            .list_child_invocations(&id, q.limit, q.after_cursor.as_deref(), q.pending_only)
            .await?,
    ))
}

async fn owned_child(
    runtime: &Runtime,
    run_id: &str,
    child_id: &str,
) -> ApiResult<ruza::delegation::ChildInvocation> {
    let child = runtime.child_invocation(child_id).await?;
    if child.parent_run_id != run_id {
        return Err(Error::NotFound("delegation not found".into()).into());
    }
    Ok(child)
}

async fn get_child(
    State(s): State<AppState>,
    Path((id, child_id)): Path<(ruza::RunId, String)>,
) -> ApiResult<Json<ruza::delegation::ChildInvocation>> {
    Ok(Json(owned_child(&s.runtime, &id, &child_id).await?))
}

async fn cancel_child(
    State(s): State<AppState>,
    Path((id, child_id)): Path<(ruza::RunId, String)>,
) -> ApiResult<Json<ruza::delegation::ChildInvocation>> {
    owned_child(&s.runtime, &id, &child_id).await?;
    Ok(Json(s.runtime.cancel_child(&child_id).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildApprovalInput {
    command_id: String,
    approved: bool,
    reason: Option<String>,
}

async fn decide_child_approval(
    State(s): State<AppState>,
    Path((id, child_id, approval_id)): Path<(ruza::RunId, String, String)>,
    input: Result<Json<ChildApprovalInput>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Json<ruza::delegation::ChildInvocation>> {
    owned_child(&s.runtime, &id, &child_id).await?;
    let Json(input) = input.map_err(|_| Error::Invalid("invalid approval request".into()))?;
    Ok(Json(
        s.runtime
            .decide_child_approval(
                &child_id,
                input.command_id,
                approval_id,
                input.approved,
                input.reason,
            )
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildResolveInput {
    command_id: String,
    call_id: ruza::CallId,
    resolution: Resolution,
}

async fn resolve_child(
    State(s): State<AppState>,
    Path((id, child_id)): Path<(ruza::RunId, String)>,
    input: Result<Json<ChildResolveInput>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Json<ruza::delegation::ChildInvocation>> {
    owned_child(&s.runtime, &id, &child_id).await?;
    let Json(input) = input.map_err(|_| Error::Invalid("invalid reconcile request".into()))?;
    Ok(Json(
        s.runtime
            .resolve_child_unknown(&child_id, input.command_id, input.call_id, input.resolution)
            .await?,
    ))
}

#[derive(Deserialize)]
struct ApprovalQuery {
    status: Option<ruza::ApprovalStatus>,
}
async fn list_approvals(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(q): Query<ApprovalQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(
        json!({"approvals":s.runtime.list_approvals(&id, q.status).await?}),
    ))
}
#[derive(Deserialize)]
struct EventQuery {
    #[serde(default)]
    after: u64,
    #[serde(default = "default_limit")]
    limit: u32,
}
fn default_limit() -> u32 {
    200
}
async fn events(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(q): Query<EventQuery>,
) -> ApiResult<Json<ruza::EventPage>> {
    if !(1..=1000).contains(&q.limit) {
        return Err(Error::Invalid("limit must be between 1 and 1000".into()).into());
    }
    Ok(Json(s.runtime.events(&id, q.after, q.limit).await?))
}
#[derive(Deserialize)]
struct WsQuery {
    #[serde(default)]
    after: u64,
    ticket: Option<String>,
}
#[derive(Deserialize)]
struct TicketInput {
    run_id: ruza::RunId,
}
async fn issue_ticket(
    State(s): State<AppState>,
    user: Option<Extension<CurrentUser>>,
    Json(input): Json<TicketInput>,
) -> ApiResult<Json<serde_json::Value>> {
    if let Some(Extension(user)) = user {
        user.owns_run(&s, &input.run_id).await?;
    }
    s.runtime.get_run(&input.run_id).await?;
    let ticket = s
        .tickets
        .lock()
        .map_err(|_| Error::Internal("ticket lock unavailable".into()))?
        .issue(input.run_id, Instant::now())?;
    Ok(Json(
        json!({"ticket":ticket,"expires_at":(chrono::Utc::now() + chrono::Duration::seconds(30)).to_rfc3339()}),
    ))
}
async fn events_ws(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Query(q): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    if s.token.is_some() {
        let valid = q.ticket.as_ref().is_some_and(|ticket| {
            s.tickets
                .lock()
                .ok()
                .is_some_and(|mut tickets| tickets.consume(ticket, &id, Instant::now()))
        });
        if !valid {
            return Err(ApiError::Unauthorized);
        }
    }
    s.runtime.events(&id, q.after, 1).await?;
    if s.shutdown.is_cancelled() {
        return Err(Error::Conflict("server is stopping".into()).into());
    }
    let guard = s.sockets.token();
    Ok(ws.on_upgrade(move |socket| async move {
        let _guard = guard;
        stream_events(socket, s, id, q.after).await;
    }))
}
async fn stream_events(mut socket: WebSocket, state: AppState, id: ruza::RunId, mut cursor: u64) {
    let runtime = &state.runtime;
    let shutdown = &state.shutdown;
    // Subscribe to this run only: commits from other runs no longer wake this connection or trigger queries.
    let mut notify = runtime.watch_run(&id);
    loop {
        let page = match runtime.events(&id, cursor, 200).await {
            Ok(page) => page,
            Err(_) => break,
        };
        for event in page.events {
            let Ok(payload) = serde_json::to_string(&event) else {
                return;
            };
            tokio::select! {
                _ = shutdown.cancelled() => return,
                result = socket.send(WsMessage::Text(payload.into())) => if result.is_err() { return; },
            }
            cursor = event.seq;
        }
        if page.has_more {
            continue;
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            open = notify.changed() => if !open { return; },
            // Fallback poll: notifications only wake the loop, and a lost one self-heals within 15s at most.
            _ = tokio::time::sleep(Duration::from_secs(15)) => {},
            message = socket.recv() => match message { None | Some(Err(_)) | Some(Ok(WsMessage::Close(_))) => return, _ => {} },
        }
    }
}
#[derive(Deserialize)]
struct DeclineInput {
    reason: Option<String>,
}
async fn approve_tool_call(
    State(s): State<AppState>,
    Path((id, call_id)): Path<(ruza::RunId, ruza::CallId)>,
) -> ApiResult<Json<ruza::Approval>> {
    Ok(Json(s.runtime.approve_tool_call(&id, &call_id).await?))
}
async fn decline_tool_call(
    State(s): State<AppState>,
    Path((id, call_id)): Path<(ruza::RunId, ruza::CallId)>,
    Json(input): Json<DeclineInput>,
) -> ApiResult<Json<ruza::Approval>> {
    Ok(Json(
        s.runtime
            .decline_tool_call(&id, &call_id, input.reason)
            .await?,
    ))
}
fn live_score_json(record: ruza::eval::LiveScoreRecord) -> serde_json::Value {
    let value = record.score.as_ref().map(|s| s.value);
    let reason = record
        .score
        .as_ref()
        .and_then(|s| s.reason.clone())
        .or_else(|| record.not_scorable_reason.clone());
    let mut obj = serde_json::to_value(&record).unwrap_or_else(|_| json!({}));
    if let Some(map) = obj.as_object_mut() {
        if let Some(v) = value {
            map.insert("value".into(), json!(v));
        }
        if let Some(r) = reason {
            map.insert("reason".into(), json!(r));
        }
    }
    obj
}
fn parse_score_run_scorers(body: serde_json::Value) -> Result<Vec<ruza::eval::Scorer>, Error> {
    if let serde_json::Value::Array(_) = &body {
        return serde_json::from_value(body)
            .map_err(|_| Error::Invalid("invalid scorer list".into()));
    }
    let serde_json::Value::Object(mut map) = body else {
        return Err(Error::Invalid(
            "score request body must be a JSON object".into(),
        ));
    };
    if let Some(scorers_val) = map.remove("scorers") {
        return serde_json::from_value(scorers_val)
            .map_err(|_| Error::Invalid("invalid scorers array".into()));
    }
    if let Some(scorer_val) = map.remove("scorer") {
        let scorer: ruza::eval::Scorer = serde_json::from_value(scorer_val)
            .map_err(|_| Error::Invalid("invalid scorer definition".into()))?;
        return Ok(vec![scorer]);
    }
    if map.contains_key("id") {
        let scorer: ruza::eval::Scorer = serde_json::from_value(serde_json::Value::Object(map))
            .map_err(|_| Error::Invalid("invalid scorer definition".into()))?;
        return Ok(vec![scorer]);
    }
    if let Some(scorer_id_val) = map.remove("scorer_id") {
        let id = scorer_id_val
            .as_str()
            .ok_or_else(|| Error::Invalid("scorer_id must be a string".into()))?
            .to_owned();
        let version = match map
            .remove("scorer_version")
            .or_else(|| map.remove("version"))
        {
            Some(serde_json::Value::Null) | None => "1".into(),
            Some(v) => v
                .as_str()
                .ok_or_else(|| Error::Invalid("scorer_version must be a string".into()))?
                .to_owned(),
        };
        let kind = if let Some(kind_val) = map.remove("kind") {
            serde_json::from_value(kind_val)
                .map_err(|_| Error::Invalid("invalid scorer kind".into()))?
        } else {
            let config = map.remove("config").unwrap_or_else(|| json!({}));
            ruza::eval::ScorerKind::Custom { config }
        };
        return Ok(vec![ruza::eval::Scorer { id, version, kind }]);
    }
    Err(Error::Invalid(
        "score request must specify scorers or scorer_id".into(),
    ))
}
async fn list_run_scores(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<serde_json::Value>> {
    let scores: Vec<serde_json::Value> = s
        .runtime
        .run_scores(&id)
        .await?
        .into_iter()
        .map(live_score_json)
        .collect();
    Ok(Json(json!({"scores": scores})))
}
async fn score_run(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<impl IntoResponse> {
    let scorers = parse_score_run_scorers(body)?;
    let records = s.runtime.score_run_async(&id, scorers).await?;
    let projected: Vec<serde_json::Value> = records.into_iter().map(live_score_json).collect();
    let mut response = projected.first().cloned().unwrap_or_else(|| json!({}));
    if let Some(map) = response.as_object_mut() {
        map.insert("scores".into(), serde_json::Value::Array(projected));
    }
    Ok((StatusCode::ACCEPTED, Json(response)))
}
#[derive(Deserialize)]
struct ScoreInput {
    scorer_id: String,
    expected: serde_json::Value,
}
async fn score_exact(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
    Json(input): Json<ScoreInput>,
) -> ApiResult<Json<ruza::Score>> {
    Ok(Json(
        s.runtime
            .score_exact(&id, &input.scorer_id, input.expected)
            .await?,
    ))
}
async fn cancel(
    State(s): State<AppState>,
    Path(id): Path<ruza::RunId>,
) -> ApiResult<Json<ruza::Run>> {
    Ok(Json(s.runtime.cancel(&id).await?))
}
async fn resolve(
    State(s): State<AppState>,
    Path((id, call_id)): Path<(ruza::RunId, ruza::CallId)>,
    Json(input): Json<Resolution>,
) -> ApiResult<Json<ruza::Run>> {
    Ok(Json(s.runtime.resolve(&id, &call_id, input).await?))
}

pub fn default_bind() -> SocketAddr {
    "127.0.0.1:4111".parse().expect("static address is valid")
}

#[cfg(test)]
mod tests {

    #[test]
    fn code_mode_call_output_preserves_null_presence() {
        use ruza::code_mode::{CodeModeCallRecord, CodeModeCallStatus};
        let mut call = CodeModeCallRecord {
            id: "id".into(),
            run_id: "run".into(),
            outer_call_id: "outer".into(),
            ordinal: 0,
            tool_id: "tool".into(),
            version: None,
            input: serde_json::Value::Null,
            status: CodeModeCallStatus::Completed,
            output: None,
            error: None,
            reconciled_at: None,
            created_at: "".into(),
            updated_at: "".into(),
        };
        let automatic = super::code_mode_call_json(call.clone());
        assert!(automatic.get("output").is_none());
        assert!(automatic.get("reconciled_at").is_none());
        call.reconciled_at = Some("2026-11-21T00:00:00Z".into());
        call.output = Some(serde_json::Value::Null);
        let reconciled = super::code_mode_call_json(call);
        assert_eq!(reconciled["reconciled_at"], "2026-11-21T00:00:00Z");
        assert_eq!(reconciled.get("output"), Some(&serde_json::Value::Null));
    }
    use super::*;

    #[test]
    fn background_projection_excludes_input_and_error() {
        let record: ruza::harness::background::BackgroundTaskRecord = serde_json::from_value(json!({
            "task": {"id":"task", "spec":{"request_id":"request", "target":{"kind":"workflow","id":"work","version":"1"}, "input":{"secret":"private"}, "due_at":"2026-01-01T00:00:00Z"}, "run_id":"child", "enqueue_state":null, "error":"private error", "created_at":"now"},
            "parent_run_id":"parent", "parent_call_id":"call", "parent_thread_id":"thread", "child_status":"success", "inbox_id":"inbox", "continuation_run_id":"continuation", "cancel_requested":false, "created_at":"now"
        })).unwrap();
        let value = serde_json::to_value(public_background_task(record)).unwrap();
        assert!(value["task"]["spec"].get("input").is_none());
        assert!(value["task"].get("error").is_none());
        assert_eq!(value["continuation_run_id"], "continuation");
    }

    #[tokio::test]
    async fn delegation_busy_is_temporary_unavailable() {
        let response = ApiError::Sdk(Error::DelegationBusy).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["error"]["code"], "delegation_busy");
        assert_eq!(
            value["error"]["message"],
            "node admission quota is currently full, please try again later"
        );
    }

    #[tokio::test]
    async fn custom_provider_code_keeps_wire_value_and_gateway_status() {
        let response = ApiError::Sdk(Error::Provider {
            code: ErrorCode::custom(" Custom/故障 "),
            message: "model error",
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["error"]["code"], " Custom/故障 ");
        assert_eq!(value["error"]["message"], "model error");
    }

    #[tokio::test]
    async fn known_tool_failure_preserves_code_and_message_in_error_body() {
        let response = ApiError::Sdk(Error::KnownToolFailure {
            code: ErrorCode::custom("tool_rate_limited"),
            message: "external API rate limit reached".into(),
            retryable: true,
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["error"]["code"], "tool_rate_limited");
        assert_eq!(value["error"]["message"], "external API rate limit reached");
    }

    #[test]
    fn constant_time_token_comparison_handles_lengths_and_null_bytes() {
        assert!(constant_time_eq(b"", b""));
        assert!(constant_time_eq(b"secret-token", b"secret-token"));
        assert!(!constant_time_eq(b"secret-token", b"secret-tokem"));
        assert!(!constant_time_eq(b"secret", b"secret\0"));
        assert!(!constant_time_eq(b"secret\0", b"secret"));
        assert!(!constant_time_eq(b"short", b"longer-secret"));
    }

    #[test]
    fn tickets_expire_are_bound_and_have_bounded_storage() {
        let mut tickets = TicketStore::default();
        let now = Instant::now();
        let wrong_run = tickets.issue("first".into(), now).unwrap();
        assert!(!tickets.consume(&wrong_run, &"second".into(), now));
        assert!(!tickets.consume(&wrong_run, &"first".into(), now));
        let expired = tickets.issue("first".into(), now).unwrap();
        assert!(!tickets.consume(&expired, &"first".into(), now + TICKET_TTL));
        for _ in 0..MAX_TICKETS {
            tickets.issue("first".into(), now).unwrap();
        }
        assert!(tickets.issue("first".into(), now).is_err());
        assert!(tickets.issue("first".into(), now + TICKET_TTL).is_ok());
        assert_eq!(tickets.entries.len(), 1);
    }
}
