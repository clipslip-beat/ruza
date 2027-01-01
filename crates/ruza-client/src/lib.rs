//! Typed client for the Ruza `/v1` HTTP and WebSocket protocol.
//!
//! The client never stores credentials on disk, never touches the server database and never retries
//! writes on its own: every mutating call carries a caller-supplied idempotency key and is sent once.
//! Event streams resume from a durable cursor, so reconnecting never re-executes a model or tool.
//! All async methods must run on a Tokio runtime; callers own cancellation and stale-response isolation.

use std::{fmt, net::IpAddr, time::Duration};

use futures_util::{SinkExt, StreamExt};
use reqwest::{
    Method, Url,
    header::{AUTHORIZATION, HeaderValue},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message as SocketMessage,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};

pub type ApiResult<T> = Result<T, ApiError>;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// What a server accepts as the export of a thread.
const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 4 * 1024;
const MAX_ERROR_CODE_CHARS: usize = 64;
const MAX_ERROR_MESSAGE_CHARS: usize = 256;

/// The token lives only in memory and is explicitly excluded when connection settings are serialized.
#[derive(Clone, Serialize, Deserialize)]
pub struct ConnectionConfig {
    pub base_url: String,
    #[serde(skip)]
    pub token: String,
}
impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            base_url: "http://127.0.0.1:4111".into(),
            token: String::new(),
        }
    }
}
impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConnectionConfig { credentials: <redacted> }")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApiError {
    InvalidConnection,
    UnsafeCredentialTransport,
    InvalidRequest(&'static str),
    Http {
        status: u16,
        code: Option<String>,
        message: Option<String>,
    },
    Network,
    InvalidResponse,
    ResponseTooLarge,
    WebSocket,
    Provider {
        status: Option<u16>,
        operation: &'static str,
    },
}
impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConnection => f.write_str("invalid server address"),
            Self::UnsafeCredentialTransport => {
                f.write_str("credentials may only be sent over HTTPS or to a loopback address")
            }
            Self::InvalidRequest(message) => f.write_str(message),
            Self::Http {
                status,
                code: Some(c),
                message: Some(m),
            } => write!(f, "server request failed (HTTP {status}, {c}): {m}"),
            Self::Http {
                status,
                code: Some(c),
                message: None,
            } => write!(f, "server request failed (HTTP {status}, {c})"),
            Self::Http {
                status,
                code: None,
                message: Some(m),
            } => write!(f, "server request failed (HTTP {status}): {m}"),
            Self::Http {
                status,
                code: None,
                message: None,
            } => write!(f, "server request failed (HTTP {status})"),
            Self::Network => f.write_str("cannot reach the server; check the connection settings"),
            Self::InvalidResponse => f.write_str("the server returned invalid data"),
            Self::ResponseTooLarge => f.write_str("the server response exceeds the size limit"),
            Self::WebSocket => f.write_str("the event connection was interrupted"),
            Self::Provider { operation, .. } => f.write_str(operation),
        }
    }
}
impl std::error::Error for ApiError {}

#[derive(Clone)]
pub struct ApiClient {
    base: Url,
    http: reqwest::Client,
    /// The value of the `authorization` header. Event streams use a ticket instead.
    credentials: Option<HeaderValue>,
}
impl ApiClient {
    pub fn new(config: ConnectionConfig) -> ApiResult<Self> {
        let base = Url::parse(config.base_url.trim()).map_err(|_| ApiError::InvalidConnection)?;
        if !matches!(base.scheme(), "http" | "https")
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || !matches!(base.path(), "" | "/")
        {
            return Err(ApiError::InvalidConnection);
        }
        let mut credentials = None;
        if !config.token.is_empty() {
            if !safe_credentials(&base) {
                return Err(ApiError::UnsafeCredentialTransport);
            }
            let mut value = HeaderValue::from_str(&format!("Bearer {}", config.token))
                .map_err(|_| ApiError::InvalidConnection)?;
            value.set_sensitive(true);
            credentials = Some(value);
        }
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            // Only HTTP/1.1 can turn a request into a WebSocket.
            .http1_only()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| ApiError::Network)?;
        Ok(Self {
            base,
            http,
            credentials,
        })
    }
    fn url(&self, path: &[&str]) -> ApiResult<Url> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| ApiError::InvalidConnection)?
            .clear()
            .extend(path);
        Ok(url)
    }
    async fn request_bytes(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> ApiResult<Vec<u8>> {
        let limit = MAX_RESPONSE_BYTES;
        self.request_bytes_within(limit, method, path, query, body)
            .await
    }
    async fn request_bytes_within(
        &self,
        limit: usize,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> ApiResult<Vec<u8>> {
        let mut url = self.url(path)?;
        if !query.is_empty() {
            url.query_pairs_mut()
                .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())));
        }
        let mut request = self.http.request(method, url);
        if let Some(credentials) = &self.credentials {
            request = request.header(AUTHORIZATION, credentials);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let mut response = request.send().await.map_err(|_| ApiError::Network)?;
        if !response.status().is_success() {
            return Err(read_http_error(response).await);
        }
        if response.content_length().is_some_and(|n| n > limit as u64) {
            return Err(ApiError::ResponseTooLarge);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| ApiError::Network)? {
            if bytes.len().saturating_add(chunk.len()) > limit {
                return Err(ApiError::ResponseTooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
    async fn request<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> ApiResult<T> {
        let bytes = self.request_bytes(method, path, query, body).await?;
        serde_json::from_slice(&bytes).map_err(|_| ApiError::InvalidResponse)
    }
    async fn get<T: DeserializeOwned>(&self, path: &[&str]) -> ApiResult<T> {
        self.request(Method::GET, path, &[], None).await
    }
    async fn get_query<T: DeserializeOwned>(
        &self,
        path: &[&str],
        query: &[(&str, String)],
    ) -> ApiResult<T> {
        self.request(Method::GET, path, query, None).await
    }
    async fn post<T: DeserializeOwned>(&self, path: &[&str], body: Value) -> ApiResult<T> {
        self.request(Method::POST, path, &[], Some(body)).await
    }
    async fn put<T: DeserializeOwned>(&self, path: &[&str], body: Value) -> ApiResult<T> {
        self.request(Method::PUT, path, &[], Some(body)).await
    }
    async fn delete_bool(&self, path: &[&str]) -> ApiResult<bool> {
        let bytes = self.request_bytes(Method::DELETE, path, &[], None).await?;
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok(true);
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| ApiError::InvalidResponse)?;
        if let Some(deleted) = value.get("deleted").and_then(Value::as_bool) {
            return Ok(deleted);
        }
        if value.is_object() {
            return Ok(true);
        }
        Err(ApiError::InvalidResponse)
    }
    pub async fn catalog(&self) -> ApiResult<Catalog> {
        self.get(&["v1", "catalog"]).await
    }
    pub async fn providers(&self) -> ApiResult<ProviderList> {
        self.get(&["v1", "providers"])
            .await
            .map_err(|e| provider_error(e, "cannot read model configuration"))
    }
    pub async fn save_provider(
        &self,
        provider: ProviderId,
        update: ProviderUpdate,
    ) -> ApiResult<ProviderStatus> {
        if provider == ProviderId::Unknown {
            return Err(ApiError::InvalidRequest("unknown model provider"));
        }
        if update.api_key.is_some() && !safe_credentials(&self.base) {
            return Err(ApiError::UnsafeCredentialTransport);
        }
        let body = serde_json::to_value(update).map_err(|_| {
            provider_error(ApiError::InvalidResponse, "cannot save model configuration")
        })?;
        self.put(&["v1", "providers", provider.as_str()], body)
            .await
            .map_err(|e| provider_error(e, "cannot save model configuration"))
    }
    pub async fn model_sources(&self) -> ApiResult<Vec<ModelSource>> {
        #[derive(Deserialize)]
        struct Reply {
            models: Vec<ModelSource>,
        }
        Ok(self.get::<Reply>(&["v1", "model-sources"]).await?.models)
    }
    /// `true` includes archived threads; `false` returns active threads only.
    pub async fn threads(&self, include_archived: bool) -> ApiResult<Vec<Thread>> {
        let archived = if include_archived { None } else { Some(false) };
        self.threads_filtered(archived).await
    }
    /// `Some(false)` returns active threads, `Some(true)` archived threads, `None` all threads.
    pub async fn threads_filtered(&self, archived: Option<bool>) -> ApiResult<Vec<Thread>> {
        #[derive(Deserialize)]
        struct Reply {
            threads: Vec<Thread>,
        }
        let filter = match archived {
            Some(false) => "false",
            Some(true) => "true",
            None => "all",
        };
        let reply: Reply = self
            .request(
                Method::GET,
                &["v1", "threads"],
                &[("archived", filter.into())],
                None,
            )
            .await?;
        Ok(reply.threads)
    }
    pub async fn thread(&self, id: &str) -> ApiResult<Thread> {
        self.get(&["v1", "threads", id]).await
    }
    /// Queues a durable request once; the caller keeps the idempotency key for replay.
    pub async fn enqueue_thread_message(
        &self,
        request: StartRequest,
    ) -> ApiResult<ThreadInboxItem> {
        if request.request_id.is_empty() || request.request_id.len() > 256 {
            return Err(ApiError::InvalidRequest(
                "inbox request is missing an idempotency key",
            ));
        }
        self.post(
            &["v1", "threads", &request.thread_id, "inbox"],
            json!(request),
        )
        .await
    }
    pub async fn list_thread_inbox(&self, thread_id: &str) -> ApiResult<Vec<ThreadInboxItem>> {
        #[derive(Deserialize)]
        struct Reply {
            items: Vec<ThreadInboxItem>,
        }
        Ok(self
            .get::<Reply>(&["v1", "threads", thread_id, "inbox"])
            .await?
            .items)
    }
    pub async fn cancel_thread_inbox(
        &self,
        thread_id: &str,
        inbox_id: &str,
    ) -> ApiResult<ThreadInboxItem> {
        self.post(
            &["v1", "threads", thread_id, "inbox", inbox_id, "cancel"],
            json!({}),
        )
        .await
    }
    pub async fn create_thread(&self, title: &str) -> ApiResult<Thread> {
        self.post(&["v1", "threads"], json!({ "title": title }))
            .await
    }
    pub async fn create_thread_in_resource(
        &self,
        title: Option<&str>,
        resource_id: Option<&str>,
    ) -> ApiResult<Thread> {
        let mut body = Map::new();
        if let Some(title) = title {
            body.insert("title".into(), Value::String(title.to_owned()));
        }
        if let Some(resource_id) = resource_id {
            body.insert("resource_id".into(), Value::String(resource_id.to_owned()));
        }
        self.post(&["v1", "threads"], Value::Object(body)).await
    }
    pub async fn update_thread(&self, id: &str, patch: ThreadPatch) -> ApiResult<Thread> {
        self.request(Method::PUT, &["v1", "threads", id], &[], Some(json!(patch)))
            .await
    }
    /// Copies a thread, up to and including the run `through` if it is given.
    pub async fn fork_thread(&self, id: &str, through: Option<&str>) -> ApiResult<Thread> {
        let path = ["v1", "threads", id, "fork"];
        let body = json!({"through_run_id": through});
        self.request(Method::POST, &path, &[], Some(body)).await
    }
    /// Reads a thread as a document that another server can import, such as to go on with it there.
    pub async fn export_thread(&self, id: &str) -> ApiResult<Value> {
        let path = ["v1", "threads", id, "export"];
        let bytes = self
            .request_bytes_within(MAX_EXPORT_BYTES, Method::GET, &path, &[], None)
            .await?;
        serde_json::from_slice(&bytes).map_err(|_| ApiError::InvalidResponse)
    }
    /// Stores an exported thread, or extends the one that is there. Without `resource_id` it stays
    /// with the resource it had.
    pub async fn import_thread(
        &self,
        export: Value,
        resource_id: Option<&str>,
    ) -> ApiResult<Thread> {
        let query: Vec<_> = resource_id
            .map(|id| ("resource_id", id.to_owned()))
            .into_iter()
            .collect();
        let path = ["v1", "threads", "import"];
        self.request(Method::POST, &path, &query, Some(export))
            .await
    }
    /// Deletes a thread for good, with its messages and runs; `update_thread` can archive it instead.
    pub async fn delete_thread(&self, id: &str) -> ApiResult<bool> {
        self.delete_bool(&["v1", "threads", id]).await
    }
    /// Deletes everything about a resource, often a user: its threads, notes and documents.
    pub async fn delete_resource(&self, id: &str) -> ApiResult<bool> {
        self.delete_bool(&["v1", "resources", id]).await
    }
    /// Summarizes the older part of a thread now; the server must have compaction configured.
    pub async fn compact_thread(&self, id: &str) -> ApiResult<CompactResult> {
        self.post(&["v1", "threads", id, "compact"], json!({}))
            .await
    }
    pub async fn messages(&self, id: &str, before: Option<&str>) -> ApiResult<MessagePage> {
        self.message_page(id, before.map(MessageCursor::Before))
            .await
    }
    pub async fn message_page(
        &self,
        id: &str,
        cursor: Option<MessageCursor<'_>>,
    ) -> ApiResult<MessagePage> {
        let mut query = vec![("limit", "50".into())];
        match cursor {
            Some(MessageCursor::Before(id)) => query.push(("before", id.into())),
            Some(MessageCursor::After(id)) => query.push(("after", id.into())),
            None => {}
        }
        self.request(
            Method::GET,
            &["v1", "threads", id, "messages"],
            &query,
            None,
        )
        .await
    }
    pub async fn runs(&self, thread: Option<&str>) -> ApiResult<Vec<Run>> {
        #[derive(Deserialize)]
        struct Reply {
            runs: Vec<Run>,
        }
        let query = thread
            .map(|id| vec![("thread_id", id.into())])
            .unwrap_or_default();
        Ok(self
            .request::<Reply>(Method::GET, &["v1", "runs"], &query, None)
            .await?
            .runs)
    }
    pub async fn run(&self, id: &str) -> ApiResult<Run> {
        self.get(&["v1", "runs", id]).await
    }
    /// The caller always generates and keeps `request_id`; this method sends the request exactly once.
    pub async fn start(&self, request: StartRequest) -> ApiResult<Run> {
        self.start_run(request, None).await
    }
    /// Starts a run with limits enforced from admission, including for local child runs.
    pub async fn start_with_budget(
        &self,
        request: StartRequest,
        budget: BudgetSpec,
    ) -> ApiResult<Run> {
        self.start_run(request, Some(budget)).await
    }
    async fn start_run(&self, request: StartRequest, budget: Option<BudgetSpec>) -> ApiResult<Run> {
        if request.request_id.is_empty() || request.request_id.len() > 256 {
            return Err(ApiError::InvalidRequest(
                "run request is missing an idempotency key",
            ));
        }
        let mut body = json!(request);
        if let Some(budget) = budget {
            body["budget"] = json!(budget);
        }
        self.post(&["v1", "runs"], body).await
    }
    pub async fn rerun(&self, run: &Run, new_request_id: String) -> ApiResult<Run> {
        if !run.can_rerun() {
            return Err(ApiError::InvalidRequest("this run cannot be rerun"));
        }
        self.start(StartRequest {
            request_id: new_request_id,
            thread_id: run.thread_id.clone(),
            target: run.target.clone(),
            input: run.input.clone(),
            retrieval_refs: Vec::new(),
            context_window: None,
            request_context: None,
        })
        .await
    }
    pub async fn cancel(&self, id: &str) -> ApiResult<Run> {
        self.post(&["v1", "runs", id, "cancel"], json!({})).await
    }
    pub async fn approve(&self, id: &str, call_id: &str) -> ApiResult<Approval> {
        self.post(
            &["v1", "runs", id, "tool-calls", call_id, "approve"],
            json!({}),
        )
        .await
    }
    pub async fn decline(
        &self,
        id: &str,
        call_id: &str,
        reason: Option<&str>,
    ) -> ApiResult<Approval> {
        self.post(
            &["v1", "runs", id, "tool-calls", call_id, "decline"],
            json!({ "reason": reason }),
        )
        .await
    }
    pub async fn waits(&self, id: &str) -> ApiResult<Vec<WaitRecord>> {
        #[derive(Deserialize)]
        struct Reply {
            waits: Vec<WaitRecord>,
        }
        Ok(self
            .request::<Reply>(
                Method::GET,
                &["v1", "runs", id, "waits"],
                &[("status", "pending".into())],
                None,
            )
            .await?
            .waits)
    }
    pub async fn resume(&self, id: &str, request: ResumeRequest) -> ApiResult<Run> {
        if request.request_id.is_empty() || request.request_id.len() > 256 {
            return Err(ApiError::InvalidRequest(
                "resume request is missing a valid idempotency key",
            ));
        }
        self.post(&["v1", "runs", id, "resume"], json!(request))
            .await
    }
    pub async fn resolve(&self, id: &str, call_id: &str, resolution: Resolution) -> ApiResult<Run> {
        self.post(
            &["v1", "runs", id, "calls", call_id, "resolve"],
            json!(resolution),
        )
        .await
    }
    pub async fn children(
        &self,
        run: &str,
        cursor: Option<&str>,
        pending: bool,
    ) -> ApiResult<ChildPage> {
        let mut query = vec![
            ("limit", "50".into()),
            ("pending_only", pending.to_string()),
        ];
        if let Some(cursor) = cursor {
            query.push(("after_cursor", cursor.into()));
        }
        let page: ChildPage = self
            .request(Method::GET, &["v1", "runs", run, "children"], &query, None)
            .await?;
        if page.children.iter().any(|child| child.parent_run_id != run) {
            return Err(ApiError::InvalidResponse);
        }
        Ok(page)
    }
    pub async fn child(&self, run: &str, id: &str) -> ApiResult<ChildInvocation> {
        let child: ChildInvocation = self.get(&["v1", "runs", run, "children", id]).await?;
        child.validate(run, id)?;
        Ok(child)
    }
    pub async fn child_cancel(&self, run: &str, id: &str) -> ApiResult<ChildInvocation> {
        let child: ChildInvocation = self
            .post(&["v1", "runs", run, "children", id, "cancel"], json!({}))
            .await?;
        child.validate(run, id)?;
        Ok(child)
    }
    pub async fn child_approve(
        &self,
        run: &str,
        id: &str,
        approval: &str,
        command: &str,
        approved: bool,
    ) -> ApiResult<ChildInvocation> {
        self.child_approve_with_reason(run, id, approval, command, approved, None)
            .await
    }
    pub async fn child_approve_with_reason(
        &self,
        run: &str,
        id: &str,
        approval: &str,
        command: &str,
        approved: bool,
        reason: Option<&str>,
    ) -> ApiResult<ChildInvocation> {
        let mut body = json!({"command_id":command,"approved":approved});
        if let Some(reason) = reason {
            body["reason"] = Value::String(reason.to_owned());
        }
        let child: ChildInvocation = self
            .post(
                &["v1", "runs", run, "children", id, "approvals", approval],
                body,
            )
            .await?;
        child.validate(run, id)?;
        Ok(child)
    }
    pub async fn child_resolve(
        &self,
        run: &str,
        id: &str,
        call: &str,
        command: &str,
        resolution: Resolution,
    ) -> ApiResult<ChildInvocation> {
        let child: ChildInvocation = self
            .post(
                &["v1", "runs", run, "children", id, "resolve"],
                json!({"command_id":command,"call_id":call,"resolution":resolution}),
            )
            .await?;
        child.validate(run, id)?;
        Ok(child)
    }
    pub async fn background_task(&self, id: &str) -> ApiResult<BackgroundTaskRecord> {
        let task: BackgroundTaskRecord = self.get(&["v1", "background-tasks", id]).await?;
        if task.task.id != id {
            return Err(ApiError::InvalidResponse);
        }
        Ok(task)
    }
    pub async fn background_tasks(&self, run: &str) -> ApiResult<Vec<BackgroundTaskRecord>> {
        let value: Value = self.get(&["v1", "runs", run, "background-tasks"]).await?;
        let tasks: Vec<BackgroundTaskRecord> = unwrap_list(value, "tasks")?;
        if tasks.iter().any(|task| task.parent_run_id != run) {
            return Err(ApiError::InvalidResponse);
        }
        Ok(tasks)
    }
    pub async fn tasks(&self) -> ApiResult<Vec<TaskRecord>> {
        let value: Value = self.get(&["v1", "tasks"]).await?;
        unwrap_list(value, "tasks")
    }
    pub async fn enqueue_task(&self, spec: TaskSpec) -> ApiResult<TaskRecord> {
        validate_idempotency_key(
            &spec.request_id,
            "task request is missing a valid idempotency key",
        )?;
        self.post(&["v1", "tasks"], json!(spec)).await
    }
    pub async fn task(&self, id: &str) -> ApiResult<TaskRecord> {
        self.get(&["v1", "tasks", id]).await
    }
    pub async fn cancel_task(&self, id: &str) -> ApiResult<TaskRecord> {
        self.post(&["v1", "tasks", id, "cancel"], json!({})).await
    }
    pub async fn retry_task(&self, id: &str) -> ApiResult<TaskRecord> {
        self.post(&["v1", "tasks", id, "retry"], json!({})).await
    }
    pub async fn schedules(&self) -> ApiResult<Vec<ScheduleRecord>> {
        let value: Value = self.get(&["v1", "schedules"]).await?;
        unwrap_list(value, "schedules")
    }
    pub async fn create_schedule<S: Serialize>(&self, spec: S) -> ApiResult<ScheduleRecord> {
        let body = serialize_body(spec)?;
        self.post(&["v1", "schedules"], body).await
    }
    pub async fn schedule(&self, id: &str) -> ApiResult<ScheduleRecord> {
        self.get(&["v1", "schedules", id]).await
    }
    pub async fn pause_schedule(&self, id: &str) -> ApiResult<ScheduleRecord> {
        self.post(&["v1", "schedules", id, "pause"], json!({}))
            .await
    }
    pub async fn resume_schedule(&self, id: &str) -> ApiResult<ScheduleRecord> {
        self.post(&["v1", "schedules", id, "resume"], json!({}))
            .await
    }
    pub async fn delete_schedule(&self, id: &str) -> ApiResult<bool> {
        self.delete_bool(&["v1", "schedules", id]).await
    }
    pub async fn thread_working_memory(&self, id: &str) -> ApiResult<Option<WorkingMemory>> {
        #[derive(Deserialize)]
        struct Reply {
            memory: Option<WorkingMemory>,
        }
        let reply: Reply = self.get(&["v1", "threads", id, "working-memory"]).await?;
        Ok(reply.memory)
    }
    pub async fn update_thread_working_memory(
        &self,
        id: &str,
        expected_revision: u64,
        content: &str,
    ) -> ApiResult<WorkingMemory> {
        self.put(
            &["v1", "threads", id, "working-memory"],
            json!({ "expected_revision": expected_revision, "content": content }),
        )
        .await
    }
    pub async fn resource_working_memory(&self, id: &str) -> ApiResult<Option<WorkingMemory>> {
        #[derive(Deserialize)]
        struct Reply {
            memory: Option<WorkingMemory>,
        }
        let reply: Reply = self.get(&["v1", "resources", id, "working-memory"]).await?;
        Ok(reply.memory)
    }
    pub async fn update_resource_working_memory(
        &self,
        id: &str,
        expected_revision: u64,
        content: &str,
    ) -> ApiResult<WorkingMemory> {
        self.put(
            &["v1", "resources", id, "working-memory"],
            json!({ "expected_revision": expected_revision, "content": content }),
        )
        .await
    }
    pub async fn thread_observations(&self, id: &str) -> ApiResult<Vec<Observation>> {
        let value: Value = self.get(&["v1", "threads", id, "observations"]).await?;
        unwrap_list(value, "observations")
    }
    pub async fn add_thread_observation<B: Serialize>(
        &self,
        id: &str,
        body: B,
    ) -> ApiResult<Observation> {
        let payload = serialize_body(body)?;
        self.post(&["v1", "threads", id, "observations"], payload)
            .await
    }
    pub async fn prune_thread_observations(
        &self,
        id: &str,
        max_keep: usize,
    ) -> ApiResult<ObservationPruneResult> {
        self.post(
            &["v1", "threads", id, "observations", "prune"],
            json!({ "max_keep": max_keep }),
        )
        .await
    }
    pub async fn list_thread_documents(&self, id: &str) -> ApiResult<Vec<DocumentSummary>> {
        let value: Value = self.get(&["v1", "threads", id, "documents"]).await?;
        unwrap_list(value, "documents")
    }
    pub async fn ingest_thread_document(
        &self,
        id: &str,
        doc: DocumentIngestRequest,
    ) -> ApiResult<DocumentReceipt> {
        self.post(&["v1", "threads", id, "documents"], json!(doc))
            .await
    }
    pub async fn delete_thread_document(&self, id: &str, source_id: &str) -> ApiResult<bool> {
        self.delete_bool(&["v1", "threads", id, "documents", source_id])
            .await
    }
    pub async fn search_thread_documents(
        &self,
        id: &str,
        query: DocumentSearchRequest,
    ) -> ApiResult<Vec<RetrievalHit>> {
        let body = json!(query);
        let value: Value = self
            .post(&["v1", "threads", id, "retrieval", "search"], body)
            .await?;
        unwrap_list(value, "hits")
    }
    pub async fn list_resource_documents(&self, id: &str) -> ApiResult<Vec<DocumentSummary>> {
        let value: Value = self.get(&["v1", "resources", id, "documents"]).await?;
        unwrap_list(value, "documents")
    }
    pub async fn ingest_resource_document(
        &self,
        id: &str,
        doc: DocumentIngestRequest,
    ) -> ApiResult<DocumentReceipt> {
        self.post(&["v1", "resources", id, "documents"], json!(doc))
            .await
    }
    pub async fn delete_resource_document(&self, id: &str, source_id: &str) -> ApiResult<bool> {
        self.delete_bool(&["v1", "resources", id, "documents", source_id])
            .await
    }
    pub async fn search_resource_documents(
        &self,
        id: &str,
        query: DocumentSearchRequest,
    ) -> ApiResult<Vec<RetrievalHit>> {
        let body = json!(query);
        let value: Value = self
            .post(&["v1", "resources", id, "retrieval", "search"], body)
            .await?;
        unwrap_list(value, "hits")
    }
    pub async fn suspended_runs(&self) -> ApiResult<Vec<Run>> {
        self.suspended_runs_filtered(None, None).await
    }
    pub async fn suspended_runs_filtered(
        &self,
        thread_id: Option<&str>,
        resource_id: Option<&str>,
    ) -> ApiResult<Vec<Run>> {
        let mut query = Vec::new();
        if let Some(thread_id) = thread_id {
            query.push(("thread_id", thread_id.to_owned()));
        }
        if let Some(resource_id) = resource_id {
            query.push(("resource_id", resource_id.to_owned()));
        }
        let value: Value = self.get_query(&["v1", "runs", "suspended"], &query).await?;
        unwrap_list(value, "runs")
    }
    pub async fn code_mode_calls(
        &self,
        run_id: &str,
        outer_call_id: Option<&str>,
    ) -> ApiResult<Vec<CodeModeCall>> {
        let mut query = Vec::new();
        if let Some(id) = outer_call_id {
            query.push(("outer_call_id", id.to_owned()));
        }
        let value: Value = self
            .get_query(&["v1", "runs", run_id, "code-mode-calls"], &query)
            .await?;
        unwrap_list(value, "calls")
    }
    pub async fn run_approvals(&self, run_id: &str) -> ApiResult<Vec<Approval>> {
        self.run_approvals_filtered(run_id, None).await
    }
    pub async fn run_approvals_filtered(
        &self,
        run_id: &str,
        status: Option<&str>,
    ) -> ApiResult<Vec<Approval>> {
        let mut query = Vec::new();
        if let Some(status) = status {
            query.push(("status", status.to_owned()));
        }
        let value: Value = self
            .get_query(&["v1", "runs", run_id, "approvals"], &query)
            .await?;
        unwrap_list(value, "approvals")
    }
    pub async fn submit_signal(
        &self,
        run_id: &str,
        body: SignalRequest,
    ) -> ApiResult<SignalRecord> {
        validate_idempotency_key(
            &body.signal_id,
            "signal request is missing a valid signal identifier",
        )?;
        if body.name.is_empty() {
            return Err(ApiError::InvalidRequest("signal name must not be empty"));
        }
        self.post(&["v1", "runs", run_id, "ruza-signals"], json!(body))
            .await
    }
    pub async fn signals(&self, run_id: &str) -> ApiResult<Vec<SignalRecord>> {
        let value: Value = self.get(&["v1", "runs", run_id, "ruza-signals"]).await?;
        unwrap_list(value, "signals")
    }
    pub async fn datasets(&self) -> ApiResult<Vec<DatasetVersion>> {
        let value: Value = self.get(&["v1", "datasets"]).await?;
        unwrap_list(value, "datasets")
    }
    pub async fn save_dataset_version(
        &self,
        id: &str,
        items: Vec<DatasetItem>,
    ) -> ApiResult<DatasetVersion> {
        let body = json!({ "items": items });
        self.post(&["v1", "datasets", id, "versions"], body).await
    }
    pub async fn dataset_version(&self, id: &str, version: i64) -> ApiResult<DatasetVersion> {
        let ver = version.to_string();
        self.get(&["v1", "datasets", id, "versions", &ver]).await
    }
    pub async fn experiments(&self) -> ApiResult<Vec<Experiment>> {
        let value: Value = self.get(&["v1", "experiments"]).await?;
        unwrap_list(value, "experiments")
    }
    pub async fn start_experiment(&self, spec: ExperimentSpec) -> ApiResult<Experiment> {
        validate_idempotency_key(
            &spec.request_id,
            "experiment request is missing a valid idempotency key",
        )?;
        self.post(&["v1", "experiments"], json!(spec)).await
    }
    pub async fn experiment(&self, id: &str) -> ApiResult<Experiment> {
        self.get(&["v1", "experiments", id]).await
    }
    pub async fn cancel_experiment(&self, id: &str) -> ApiResult<Experiment> {
        self.post(&["v1", "experiments", id, "cancel"], json!({}))
            .await
    }
    pub async fn resume_experiment(&self, id: &str) -> ApiResult<Experiment> {
        self.post(&["v1", "experiments", id, "resume"], json!({}))
            .await
    }
    pub async fn compare_experiments(
        &self,
        baseline: &str,
        candidate: &str,
    ) -> ApiResult<Vec<CaseComparison>> {
        let query = [
            ("baseline", baseline.to_owned()),
            ("candidate", candidate.to_owned()),
        ];
        let value: Value = self
            .get_query(&["v1", "experiments", "compare"], &query)
            .await?;
        unwrap_list(value, "cases")
    }
    pub async fn run_scores(&self, run_id: &str) -> ApiResult<Vec<RunScore>> {
        let value: Value = self.get(&["v1", "runs", run_id, "scores"]).await?;
        unwrap_list(value, "scores")
    }
    pub async fn score_run<B: Serialize>(&self, run_id: &str, body: B) -> ApiResult<RunScore> {
        let payload = serialize_body(body)?;
        self.post(&["v1", "runs", run_id, "scores"], payload).await
    }
    pub async fn score_exact(&self, run_id: &str, expected: Value) -> ApiResult<Score> {
        self.score_exact_with_id(run_id, "exact", expected).await
    }
    pub async fn score_exact_with_id(
        &self,
        run_id: &str,
        scorer_id: &str,
        expected: Value,
    ) -> ApiResult<Score> {
        if scorer_id.is_empty() {
            return Err(ApiError::InvalidRequest("scorer_id must not be empty"));
        }
        self.post(
            &["v1", "runs", run_id, "scores", "exact"],
            json!({ "scorer_id": scorer_id, "expected": expected }),
        )
        .await
    }
    pub async fn nodes(&self, run_id: &str) -> ApiResult<Vec<NodeInstance>> {
        let value: Value = self.get(&["v1", "runs", run_id, "nodes"]).await?;
        unwrap_list(value, "nodes")
    }
    pub async fn trace(&self, run_id: &str) -> ApiResult<TraceProjection> {
        self.get(&["v1", "runs", run_id, "trace"]).await
    }
    /// Tokens and cost of a run and of the runs it started on the server's machine.
    pub async fn run_usage(&self, run_id: &str) -> ApiResult<RunUsage> {
        self.get(&["v1", "runs", run_id, "usage"]).await
    }
    pub async fn export_trace(
        &self,
        run_id: &str,
        endpoint: Option<&str>,
    ) -> ApiResult<ExportReport> {
        let body = match endpoint {
            Some(endpoint) => json!({ "endpoint": endpoint }),
            None => json!({}),
        };
        self.post(&["v1", "runs", run_id, "trace", "export"], body)
            .await
    }
    pub async fn agent_draft(&self, id: &str) -> ApiResult<Option<AgentDraft>> {
        #[derive(Deserialize)]
        struct Reply {
            draft: Option<AgentDraft>,
        }
        let reply: Reply = self.get(&["v1", "config", "agents", id, "draft"]).await?;
        Ok(reply.draft)
    }
    pub async fn save_agent_draft(
        &self,
        id: &str,
        expected_revision: u64,
        config: AgentConfig,
    ) -> ApiResult<AgentDraft> {
        self.put(
            &["v1", "config", "agents", id, "draft"],
            json!({ "expected_revision": expected_revision, "config": config }),
        )
        .await
    }
    pub async fn publish_agent_config(
        &self,
        id: &str,
        expected_revision: u64,
    ) -> ApiResult<DefinitionRef> {
        self.post(
            &["v1", "config", "agents", id, "publish"],
            json!({ "expected_revision": expected_revision }),
        )
        .await
    }
    pub async fn preview_agent(&self, id: &str, body: AgentPreviewRequest) -> ApiResult<Run> {
        validate_idempotency_key(
            &body.request_id,
            "preview request is missing a valid idempotency key",
        )?;
        self.post(&["v1", "config", "agents", id, "preview"], json!(body))
            .await
    }
    pub async fn events(&self, id: &str, after: u64) -> ApiResult<EventPage> {
        self.request(
            Method::GET,
            &["v1", "runs", id, "events"],
            &[("after", after.to_string()), ("limit", "200".into())],
            None,
        )
        .await
    }
    /// Each connection claims exactly one fresh ticket; never reconnect implicitly, let alone resend a model action.
    pub async fn socket(&self, id: &str, after: u64) -> ApiResult<EventSocket> {
        let socket = self
            .open_socket(id, "events", &[("after", after.to_string())])
            .await?;
        Ok(EventSocket {
            socket,
            run_id: id.to_owned(),
            cursor: after,
        })
    }
    /// Live tool output of a run. Best-effort: nothing is replayed, and lines sent while no
    /// socket is open are lost. Use `tool-result` events for the durable result.
    pub async fn progress_socket(&self, id: &str) -> ApiResult<ProgressSocket> {
        let socket = self.open_socket(id, "progress", &[]).await?;
        Ok(ProgressSocket {
            socket,
            run_id: id.to_owned(),
        })
    }
    async fn open_socket(
        &self,
        id: &str,
        stream: &str,
        query: &[(&str, String)],
    ) -> ApiResult<WebSocketStream<reqwest::Upgraded>> {
        let ticket = if self.credentials.is_some() {
            #[derive(Deserialize)]
            struct Ticket {
                ticket: String,
            }
            Some(
                self.post::<Ticket>(&["v1", "ws-tickets"], json!({ "run_id": id }))
                    .await?
                    .ticket,
            )
        } else {
            None
        };
        let mut url = self.url(&["v1", "runs", id, stream, "ws"])?;
        for (key, value) in query {
            url.query_pairs_mut().append_pair(key, value);
        }
        if let Some(ticket) = ticket {
            url.query_pairs_mut().append_pair("ticket", &ticket);
        }
        let stream = tokio::time::timeout(Duration::from_secs(10), self.upgrade(url))
            .await
            .map_err(|_| ApiError::WebSocket)??;
        let limits = WebSocketConfig::default()
            .max_message_size(Some(MAX_RESPONSE_BYTES))
            .max_frame_size(Some(MAX_RESPONSE_BYTES));
        Ok(WebSocketStream::from_raw_socket(stream, Role::Client, Some(limits)).await)
    }

    /// Opens a WebSocket with the HTTP client, so that both check certificates in the same way. A
    /// second TLS setup would also have to choose between the cryptography libraries of a program that
    /// links more than one.
    async fn upgrade(&self, url: Url) -> ApiResult<reqwest::Upgraded> {
        let key = generate_key();
        let response = self
            .http
            .get(url)
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", &key)
            .send()
            .await
            .map_err(|_| ApiError::WebSocket)?;
        let accepted = response.headers().get("sec-websocket-accept");
        if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS
            || accepted.is_none_or(|it| it != derive_accept_key(key.as_bytes()).as_str())
        {
            return Err(ApiError::WebSocket);
        }
        response.upgrade().await.map_err(|_| ApiError::WebSocket)
    }
}
/// One chunk of live output from a running tool call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolProgress {
    pub run_id: String,
    pub call_id: String,
    pub text: String,
}
pub struct ProgressSocket {
    socket: WebSocketStream<reqwest::Upgraded>,
    run_id: String,
}
impl ProgressSocket {
    /// Next chunk for this run; `None` when the server closes the stream.
    pub async fn next(&mut self) -> ApiResult<Option<ToolProgress>> {
        while let Some(frame) = self.socket.next().await {
            match frame.map_err(|_| ApiError::WebSocket)? {
                SocketMessage::Text(text) => {
                    let item: ToolProgress =
                        serde_json::from_str(&text).map_err(|_| ApiError::InvalidResponse)?;
                    if item.run_id == self.run_id {
                        return Ok(Some(item));
                    }
                }
                SocketMessage::Close(_) => return Ok(None),
                SocketMessage::Ping(payload) => {
                    self.socket
                        .send(SocketMessage::Pong(payload))
                        .await
                        .map_err(|_| ApiError::WebSocket)?;
                }
                _ => {}
            }
        }
        Ok(None)
    }
    pub async fn close(&mut self) -> ApiResult<()> {
        self.socket
            .close(None)
            .await
            .map_err(|_| ApiError::WebSocket)
    }
}
fn safe_credentials(url: &Url) -> bool {
    url.scheme() == "https"
        || url.scheme() == "http"
            && url.host_str().is_some_and(|host| {
                host.eq_ignore_ascii_case("localhost")
                    || host
                        .trim_matches(['[', ']'])
                        .parse::<IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            })
}
fn provider_error(error: ApiError, operation: &'static str) -> ApiError {
    let status = match error {
        ApiError::Http { status, .. } => Some(status),
        _ => None,
    };
    ApiError::Provider { status, operation }
}
fn validate_idempotency_key(key: &str, message: &'static str) -> ApiResult<()> {
    if key.is_empty() || key.len() > 256 {
        return Err(ApiError::InvalidRequest(message));
    }
    Ok(())
}
fn serialize_body<B: Serialize>(body: B) -> ApiResult<Value> {
    let value =
        serde_json::to_value(body).map_err(|_| ApiError::InvalidRequest("invalid request body"))?;
    if !value.is_object() {
        return Err(ApiError::InvalidRequest("request body must be an object"));
    }
    Ok(value)
}
fn unwrap_list<T: DeserializeOwned>(value: Value, key: &str) -> ApiResult<Vec<T>> {
    match value {
        Value::Array(_) => serde_json::from_value(value).map_err(|_| ApiError::InvalidResponse),
        Value::Object(mut map) => match map.remove(key) {
            Some(items) => serde_json::from_value(items).map_err(|_| ApiError::InvalidResponse),
            None => Err(ApiError::InvalidResponse),
        },
        _ => Err(ApiError::InvalidResponse),
    }
}
fn sanitize_error_field(raw: &str, max_chars: usize) -> String {
    let cleaned: String = raw.chars().filter(|ch| !ch.is_control()).collect();
    cleaned.trim().chars().take(max_chars).collect()
}
fn parse_error_bytes(bytes: &[u8]) -> (Option<String>, Option<String>) {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        error: WireError,
    }
    #[derive(Deserialize)]
    struct WireError {
        code: String,
        message: String,
    }
    let Ok(envelope) = serde_json::from_slice::<Envelope>(bytes) else {
        return (None, None);
    };
    let code = sanitize_error_field(&envelope.error.code, MAX_ERROR_CODE_CHARS);
    let message = sanitize_error_field(&envelope.error.message, MAX_ERROR_MESSAGE_CHARS);
    if code.is_empty() || message.is_empty() {
        return (None, None);
    }
    (Some(code), Some(message))
}
async fn read_http_error(mut response: reqwest::Response) -> ApiError {
    let status = response.status().as_u16();
    if response
        .content_length()
        .is_some_and(|n| n == 0 || n > MAX_ERROR_BYTES as u64)
    {
        return ApiError::Http {
            status,
            code: None,
            message: None,
        };
    }
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if bytes.len().saturating_add(chunk.len()) > MAX_ERROR_BYTES {
                    return ApiError::Http {
                        status,
                        code: None,
                        message: None,
                    };
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => {
                return ApiError::Http {
                    status,
                    code: None,
                    message: None,
                };
            }
        }
    }
    let (code, message) = parse_error_bytes(&bytes);
    ApiError::Http {
        status,
        code,
        message,
    }
}

pub struct EventSocket {
    socket: WebSocketStream<reqwest::Upgraded>,
    run_id: String,
    cursor: u64,
}
impl EventSocket {
    pub fn cursor(&self) -> u64 {
        self.cursor
    }
    pub async fn close(&mut self) -> ApiResult<()> {
        self.socket
            .close(None)
            .await
            .map_err(|_| ApiError::WebSocket)
    }
    /// Returns a single committed event. Duplicates and stale seqs are dropped; events from another run or a sequence gap
    /// are reported as errors without advancing the cursor. On error the caller must drop the connection and page or
    /// reconnect from the last contiguous cursor; it must never resend a model action.
    pub async fn next_event(&mut self) -> ApiResult<Option<RunEvent>> {
        while let Some(frame) = self.socket.next().await {
            let frame = frame.map_err(|_| ApiError::WebSocket)?;
            let event: RunEvent = match frame {
                SocketMessage::Text(text) => {
                    serde_json::from_str(&text).map_err(|_| ApiError::InvalidResponse)?
                }
                SocketMessage::Close(_) => return Ok(None),
                SocketMessage::Ping(payload) => {
                    self.socket
                        .send(SocketMessage::Pong(payload))
                        .await
                        .map_err(|_| ApiError::WebSocket)?;
                    continue;
                }
                SocketMessage::Pong(_) => continue,
                _ => return Err(ApiError::InvalidResponse),
            };
            if event.run_id != self.run_id {
                return Err(ApiError::InvalidResponse);
            }
            if event.seq <= self.cursor {
                continue;
            }
            if self.cursor.checked_add(1) != Some(event.seq) {
                return Err(ApiError::InvalidResponse);
            }
            self.cursor = event.seq;
            return Ok(Some(event));
        }
        Ok(None)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub kind: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefinitionRef {
    pub kind: String,
    pub id: String,
    pub version: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRef {
    pub id: String,
    pub version: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelSource {
    pub reference: ModelRef,
    pub name: String,
    pub provider: String,
    pub model: String,
    pub available: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Thread {
    pub id: String,
    pub title: String,
    pub resource_id: String,
    #[serde(default)]
    pub archived: bool,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ThreadPatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    pub id: String,
    pub thread_id: String,
    pub run_id: String,
    pub role: String,
    pub content: Value,
    pub created_at: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MessagePage {
    pub messages: Vec<Message>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}
/// Result of `POST /v1/threads/{id}/compact`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompactResult {
    /// `summarized`, `superseded` (another summary landed first) or `nothing_to_compact`.
    pub status: String,
    /// The new summary message when `status` is `summarized`.
    pub message: Option<Message>,
}
pub enum MessageCursor<'a> {
    Before(&'a str),
    After(&'a str),
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Catalog {
    pub agents: Vec<Definition>,
    pub workflows: Vec<Definition>,
    pub tools: Vec<Definition>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Definition {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub input_schema: Option<Value>,
    #[serde(default)]
    pub output_schema: Option<Value>,
    #[serde(default)]
    pub request_context_schema: Option<Value>,
    #[serde(default)]
    pub require_approval: Option<bool>,
    #[serde(default)]
    pub unavailable_reason: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CodeModeCall {
    pub id: String,
    pub run_id: String,
    pub outer_call_id: String,
    pub ordinal: u64,
    pub tool_id: String,
    pub version: Option<String>,
    pub input: Value,
    pub status: CodeModeCallStatus,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    pub output: Option<Value>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_at: Option<String>,
}

fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodeModeCallStatus {
    Pending,
    Approved,
    Denied,
    Started,
    Completed,
    Failed,
    OutcomeUnknown,
    Rejected,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Approval {
    pub id: String,
    pub run_id: String,
    pub call_id: String,
    pub tool_id: String,
    pub input: Value,
    pub definition_version: String,
    pub status: String,
    pub reason: Option<String>,
    #[serde(default)]
    pub node_instance_id: Option<String>,
}
#[derive(Clone, Debug, Deserialize)]
pub struct ChildPage {
    pub children: Vec<ChildSummary>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}
#[derive(Clone, Debug, Deserialize)]
pub struct ChildSummary {
    pub id: String,
    pub parent_run_id: String,
    pub parent_node_id: String,
    pub origin: Value,
    pub alias: String,
    pub agent: Target,
    pub node: Option<Value>,
    pub status: Option<String>,
    pub observable: bool,
    pub history_lost: bool,
    pub cancel_requested: bool,
    pub applied: bool,
    pub last_error: Option<Value>,
    pub approval_count: usize,
    pub unknown_call_count: usize,
}
#[derive(Clone, Debug, Deserialize)]
pub struct ChildInvocation {
    pub id: String,
    pub parent_run_id: String,
    pub parent_node_id: String,
    pub origin: Value,
    pub request: Value,
    pub snapshot: Option<ChildSnapshot>,
    pub observable: bool,
    pub history_lost: bool,
    pub cancel_requested: bool,
    #[serde(default)]
    pub cancel_acknowledged: bool,
    pub applied: bool,
    pub last_error: Option<String>,
}
impl ChildInvocation {
    fn validate(&self, run: &str, id: &str) -> ApiResult<()> {
        if self.id != id
            || self.parent_run_id != run
            || self.request["parent_run_id"] != run
            || self.request["parent_node_id"] != self.parent_node_id
        {
            return Err(ApiError::InvalidResponse);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Deserialize)]
pub struct AcceptanceReceipt {
    pub child_run_id: String,
    pub child_thread_id: String,
    pub definition_hash: String,
    pub accepted_seq: u64,
}
#[derive(Clone, Debug, Deserialize)]
pub struct ChildSnapshot {
    #[serde(default)]
    pub receipt: Option<AcceptanceReceipt>,
    pub status: Option<String>,
    pub output: Option<Value>,
    pub approvals: Vec<Approval>,
    pub unknown_call_ids: Vec<String>,
    pub has_more: bool,
}
fn default_call_kind() -> String {
    "tool".into()
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnknownToolCall {
    pub call_id: String,
    pub tool_id: String,
    pub definition_version: String,
    pub input: Value,
    #[serde(default = "default_call_kind")]
    pub kind: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Run {
    pub id: String,
    pub thread_id: String,
    pub target: Target,
    pub status: String,
    pub last_seq: u64,
    pub input: Value,
    pub output: Value,
    pub error: Option<ErrorBody>,
    #[serde(default)]
    pub pending_approvals: Vec<Approval>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unknown_calls: Vec<UnknownToolCall>,
    pub finish_reason: Option<String>,
    #[serde(default)]
    pub suspended: Vec<Vec<String>>,
    #[serde(default)]
    pub suspend_payload: Option<SuspendPayload>,
}
impl Run {
    pub fn can_rerun(&self) -> bool {
        matches!(
            self.status.as_str(),
            "success" | "completed" | "failed" | "canceled" | "cancelled" | "tripwire"
        ) && !self.target.id.starts_with("preview-")
            && !self
                .target
                .version
                .as_deref()
                .is_some_and(|v| v.starts_with("preview-"))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SuspendPayload {
    pub suspensions: Vec<Suspension>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Suspension {
    pub node_instance_id: String,
    pub node_path: Vec<String>,
    pub iteration_path: Vec<usize>,
    #[serde(flatten)]
    pub kind: SuspensionKind,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SuspensionKind {
    Approval {
        approval: Approval,
    },
    Input {
        wait_id: String,
        prompt: String,
        resume_schema: Value,
    },
    Signal {
        wait_id: String,
        prompt: String,
        resume_schema: Value,
        name: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunEvent {
    pub id: String,
    pub run_id: String,
    pub seq: u64,
    pub created_at: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub from: String,
    pub payload: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventPage {
    pub events: Vec<RunEvent>,
    pub next_seq: u64,
    pub has_more: bool,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderId {
    Openai,
    Anthropic,
    Minimax,
    MinimaxCn,
    Gemini,
    Deepseek,
    Openrouter,
    Ollama,
    Groq,
    Mistral,
    Xai,
    OpenaiCompatible,
    #[serde(other)]
    Unknown,
}
impl ProviderId {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Openai => "openai",
            Self::Anthropic => "anthropic",
            Self::Minimax => "minimax",
            Self::MinimaxCn => "minimax-cn",
            Self::Gemini => "gemini",
            Self::Deepseek => "deepseek",
            Self::Openrouter => "openrouter",
            Self::Ollama => "ollama",
            Self::Groq => "groq",
            Self::Mistral => "mistral",
            Self::Xai => "xai",
            Self::OpenaiCompatible => "openai-compatible",
            Self::Unknown => "unknown",
        }
    }
}
/// Intentionally not `Debug`, so credentials cannot leak by printing a settings draft; there is no disk persistence.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct ProviderUpdate {
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderStatus {
    pub provider: ProviderId,
    pub model_id: Option<String>,
    pub model_ref: Option<ModelRef>,
    pub agent_ref: Option<DefinitionRef>,
    pub credential_configured: bool,
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub active: bool,
    pub restart_required: bool,
    pub health: String,
    #[serde(default)]
    pub host_managed: bool,
}
pub type ProviderSummary = ProviderStatus;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderList {
    pub providers: Vec<ProviderStatus>,
    pub demo_mode: bool,
    pub can_configure: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextWindow {
    pub last_messages: usize,
    pub max_chars: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetrievalRef {
    pub scope: RetrievalScope,
    pub source_id: String,
    pub version: u64,
    pub chunk_index: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetrievalScope {
    pub resource_id: String,
    pub thread_id: Option<String>,
}
pub type MemoryScope = RetrievalScope;
/// Limits shared by a run and its local delegated children.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_model_dispatches: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tool_attempts: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_child_runs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_tokens: Option<u64>,
    /// Spending limit in millionths of a US dollar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost_micro_usd: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRequest {
    pub request_id: String,
    pub thread_id: String,
    pub target: Target,
    pub input: Value,
    #[serde(default)]
    pub retrieval_refs: Vec<RetrievalRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<ContextWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_context: Option<Value>,
}
/// Lifecycle of a durable message waiting for its thread to become idle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadInboxStatus {
    Queued,
    Dispatched,
    #[serde(alias = "canceled")]
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadInboxItem {
    pub id: String,
    pub thread_id: String,
    pub seq: u64,
    pub request_id: String,
    pub status: ThreadInboxStatus,
    pub run_id: Option<String>,
    pub request: StartRequest,
    pub created_at: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResumeRequest {
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<Vec<String>>,
    pub resume_data: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ruza_node_instance_id: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaitRecord {
    pub id: String,
    pub run_id: String,
    pub node_instance_id: String,
    pub definition_ref: DefinitionRef,
    pub condition: WaitCondition,
    pub prompt: String,
    pub status: String,
    pub payload: Value,
    pub created_at: String,
    pub resumed_at: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WaitCondition {
    Input { schema: Value },
    Signal { name: String, schema: Value },
    Timer { wake_at: String },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "resolution", rename_all = "snake_case")]
pub enum Resolution {
    Completed { output: Value },
    Failed { error: ErrorBody },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkingMemory {
    pub scope: MemoryScope,
    pub revision: u64,
    pub content: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    #[serde(default)]
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ObservationInput {
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ObservationPruneResult {
    #[serde(default, alias = "deleted", skip_serializing_if = "Option::is_none")]
    pub pruned: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<usize>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetrievalMode {
    Keyword,
    Vector,
    Hybrid,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DocumentIngestRequest {
    pub mode: RetrievalMode,
    pub source_id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}
impl DocumentIngestRequest {
    pub fn new(mode: RetrievalMode, source_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            mode,
            source_id: source_id.into(),
            text: text.into(),
            chunk_size: None,
            metadata: Map::new(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentReceipt {
    pub source_id: String,
    pub version: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DocumentSearchRequest {
    pub mode: RetrievalMode,
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata_filter: Map<String, Value>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
impl DocumentSearchRequest {
    pub fn new(mode: RetrievalMode, query: impl Into<String>) -> Self {
        Self {
            mode,
            query: query.into(),
            limit: None,
            metadata_filter: Map::new(),
            extra: Map::new(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentSummary {
    pub source_id: String,
    pub version: u64,
    #[serde(default)]
    pub model_id: Option<String>,
    #[serde(default)]
    pub dimensions: Option<usize>,
    pub mode: String,
    pub chunk_count: usize,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RetrievalHit {
    pub source_id: String,
    pub version: u64,
    pub chunk_index: usize,
    pub text: String,
    pub score: f64,
    pub score_kind: String,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub request_id: String,
    pub target: DefinitionRef,
    pub input: Value,
    pub due_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub spec: TaskSpec,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub enqueue_state: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    pub created_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BackgroundTaskSpec {
    pub request_id: String,
    pub target: DefinitionRef,
    pub due_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BackgroundTaskSummary {
    pub id: String,
    pub spec: BackgroundTaskSpec,
    pub run_id: Option<String>,
    pub enqueue_state: Option<String>,
    pub created_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BackgroundRemoteChildRecord {
    pub invocation_id: String,
    pub run_id: Option<String>,
    pub status: Option<String>,
    pub history_lost: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BackgroundTaskRecord {
    pub task: BackgroundTaskSummary,
    pub parent_run_id: String,
    pub parent_call_id: String,
    pub parent_thread_id: String,
    pub child_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_child: Option<BackgroundRemoteChildRecord>,
    pub inbox_id: Option<String>,
    #[serde(default)]
    pub continuation_run_id: Option<String>,
    #[serde(default)]
    pub continuation_status: Option<String>,
    #[serde(default)]
    pub inbox_status: Option<String>,
    pub cancel_requested: bool,
    pub created_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub target: DefinitionRef,
    pub input: Value,
    pub trigger: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<DefinitionRef>,
    #[serde(default)]
    pub input: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default)]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignalRequest {
    pub signal_id: String,
    pub name: String,
    pub payload: Value,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignalRecord {
    pub seq: u64,
    pub run_id: String,
    pub signal_id: String,
    pub name: String,
    pub payload: Value,
    pub status: String,
    #[serde(default)]
    pub wait_id: Option<String>,
    pub created_at: String,
    #[serde(default)]
    pub error: Option<ErrorBody>,
    #[serde(default)]
    pub consumed_at: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DatasetItem {
    pub id: String,
    pub input: Value,
    pub expected: Value,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetRef {
    pub id: String,
    pub version: i64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DatasetVersion {
    pub reference: DatasetRef,
    #[serde(alias = "cases")]
    pub items: Vec<DatasetItem>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScorerKind {
    Exact,
    Contains,
    Schema {
        schema: Value,
    },
    Custom {
        config: Value,
    },
    Judge {
        agent: DefinitionRef,
        rubric: String,
    },
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Scorer {
    pub id: String,
    pub version: String,
    pub kind: ScorerKind,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EvalScore {
    pub scorer_id: String,
    pub scorer_version: String,
    pub value: f64,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub judge_run_id: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScorerError {
    pub scorer_id: String,
    pub scorer_version: String,
    pub error: ErrorBody,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NotScorable {
    pub scorer_id: String,
    pub scorer_version: String,
    pub reason: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JudgeRun {
    pub scorer_index: usize,
    pub scorer_id: String,
    pub scorer_version: String,
    pub agent: DefinitionRef,
    pub thread_id: String,
    pub request_id: String,
    #[serde(default)]
    pub run_id: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExperimentSpec {
    pub request_id: String,
    pub dataset: DatasetRef,
    pub target: DefinitionRef,
    pub scorers: Vec<Scorer>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExperimentCase {
    pub case_id: String,
    pub thread_id: String,
    #[serde(default)]
    pub run_id: Option<String>,
    pub input: Value,
    pub expected: Value,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub error: Option<ErrorBody>,
    pub status: String,
    #[serde(default)]
    pub scores: Vec<EvalScore>,
    #[serde(default)]
    pub scorer_errors: Vec<ScorerError>,
    #[serde(default)]
    pub not_scorable: Vec<NotScorable>,
    #[serde(default)]
    pub judge_runs: Vec<JudgeRun>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Experiment {
    pub id: String,
    pub spec: ExperimentSpec,
    pub status: String,
    #[serde(default)]
    pub error: Option<ErrorBody>,
    #[serde(default)]
    pub cases: Vec<ExperimentCase>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CaseComparison {
    pub case_id: String,
    #[serde(default)]
    pub baseline: Option<ExperimentCase>,
    #[serde(default)]
    pub candidate: Option<ExperimentCase>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Score {
    pub scorer_id: String,
    pub value: f64,
    pub reason: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScoreRunRequest {
    pub scorer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scorer_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunScore {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub scorer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scorer_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeKey {
    pub run_id: String,
    pub node_path: Vec<String>,
    pub iteration_path: Vec<u32>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeInstance {
    pub id: String,
    pub key: NodeKey,
    pub kind: String,
    pub status: String,
    pub revision: u64,
    pub input: Value,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub error: Option<ErrorBody>,
    pub created_at: String,
    pub updated_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SpanRecord {
    pub trace_id: String,
    pub span_id: String,
    #[serde(default)]
    pub parent_span_id: Option<String>,
    pub run_id: String,
    #[serde(default)]
    pub node_instance_id: Option<String>,
    #[serde(default)]
    pub call_id: Option<String>,
    #[serde(default)]
    pub attempt_id: Option<String>,
    pub kind: String,
    pub start: String,
    #[serde(default)]
    pub end: Option<String>,
    pub status: String,
    #[serde(default)]
    pub usage: Option<Value>,
}
/// Summed tokens and cost; lower bounds when a call is unreported or unpriced.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageTotals {
    pub calls: u64,
    /// Replies reused from the response cache; not part of `calls`.
    #[serde(default)]
    pub cached_calls: u64,
    pub unreported_calls: u64,
    /// All input tokens, cached ones included.
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_tokens: u64,
    /// All output tokens, reasoning included.
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    /// Estimate in US dollars, or `None` when no call has a known price.
    #[serde(default)]
    pub cost_usd: Option<f64>,
    pub unpriced_calls: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelUsage {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(flatten)]
    pub totals: UsageTotals,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunUsageEntry {
    pub run_id: String,
    #[serde(default)]
    pub parent_run_id: Option<String>,
    #[serde(flatten)]
    pub totals: UsageTotals,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunUsage {
    pub run_id: String,
    pub total: UsageTotals,
    pub models: Vec<ModelUsage>,
    pub runs: Vec<RunUsageEntry>,
    /// Delegations to other machines, whose usage is not included.
    pub remote_children: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TraceProjection {
    pub run_id: String,
    pub through_seq: u64,
    pub spans: Vec<SpanRecord>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportReport {
    pub exported: usize,
    pub skipped_open: usize,
}
fn default_max_steps() -> usize {
    3
}
fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelTimeoutSettings {
    pub step_ms: u64,
}
impl Default for ModelTimeoutSettings {
    fn default() -> Self {
        Self { step_ms: 120_000 }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSettings {
    pub max_output_tokens: u64,
    pub timeout: ModelTimeoutSettings,
}
impl Default for ModelSettings {
    fn default() -> Self {
        Self {
            max_output_tokens: 1024,
            timeout: ModelTimeoutSettings::default(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StructuredOutput {
    pub schema: Value,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProcessorRef {
    pub id: String,
    pub version: String,
    pub config: Value,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentConfig {
    pub model_ref: ModelRef,
    pub instructions: String,
    #[serde(default)]
    pub tool_refs: Vec<DefinitionRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegates: Vec<Value>,
    #[serde(default = "default_max_steps")]
    pub max_steps: usize,
    #[serde(default)]
    pub model_settings: ModelSettings,
    #[serde(default)]
    pub structured_output: Option<StructuredOutput>,
    #[serde(default)]
    pub ruza_max_output_retries: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub max_processor_retries: usize,
    #[serde(default)]
    pub input_processors: Vec<ProcessorRef>,
    #[serde(default)]
    pub output_processors: Vec<ProcessorRef>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentDraft {
    pub id: String,
    pub revision: u64,
    pub config: AgentConfig,
    pub updated_at: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentPreviewRequest {
    pub request_id: String,
    pub expected_revision: u64,
    pub input: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_context: Option<Value>,
}

#[cfg(test)]
mod tests {

    #[test]
    fn code_mode_approval_states_match_wire_values() {
        for (wire, expected) in [
            ("pending", super::CodeModeCallStatus::Pending),
            ("approved", super::CodeModeCallStatus::Approved),
            ("denied", super::CodeModeCallStatus::Denied),
        ] {
            let encoded = serde_json::json!(wire);
            let decoded: super::CodeModeCallStatus =
                serde_json::from_value(encoded.clone()).unwrap();
            assert_eq!(decoded, expected);
            assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
        }
    }

    #[test]
    fn code_mode_call_output_preserves_null_presence() {
        let base = serde_json::json!({
            "id": "id", "run_id": "run", "outer_call_id": "outer", "ordinal": 0,
            "tool_id": "tool", "version": null, "input": null, "status": "completed",
            "created_at": "", "updated_at": ""
        });
        let absent: super::CodeModeCall = serde_json::from_value(base.clone()).unwrap();
        assert_eq!(absent.output, None);
        assert_eq!(absent.reconciled_at, None);
        assert!(
            serde_json::to_value(absent)
                .unwrap()
                .get("output")
                .is_none()
        );
        let mut explicit = base;
        explicit["output"] = serde_json::Value::Null;
        explicit["reconciled_at"] = serde_json::json!("2026-11-21T00:00:00Z");
        let present: super::CodeModeCall = serde_json::from_value(explicit).unwrap();
        assert_eq!(present.output, Some(serde_json::Value::Null));
        assert_eq!(
            present.reconciled_at.as_deref(),
            Some("2026-11-21T00:00:00Z")
        );
        assert_eq!(
            serde_json::to_value(present).unwrap().get("output"),
            Some(&serde_json::Value::Null)
        );
    }
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
    };

    struct Captured {
        path: String,
        headers: String,
        body: Value,
    }
    #[tokio::test]
    async fn children_validate_identity_and_preserve_command_id() {
        let child = json!({"id":"chi-1","parent_run_id":"run-1","parent_node_id":"node-1","origin":{"kind":"agent_tool","call_id":"call-1"},"request":{"parent_run_id":"run-1","parent_node_id":"node-1"},"snapshot":null,"observable":true,"history_lost":false,"cancel_requested":false,"applied":false,"last_error":null});
        let page = json!({"children":[{"id":"chi-1","parent_run_id":"run-1","parent_node_id":"node-1","origin":{"kind":"agent_tool","call_id":"call-1"},"alias":"research","agent":{"kind":"agent","id":"child","version":"v1"},"node":null,"status":null,"observable":true,"history_lost":false,"cancel_requested":false,"applied":false,"last_error":null,"approval_count":0,"unknown_call_count":0}],"next_cursor":null,"has_more":false});
        let (client, server) = fake(
            vec![
                (200, page),
                (200, child.clone()),
                (200, child.clone()),
                (200, child),
            ],
            "",
        )
        .await;
        assert_eq!(
            client
                .children("run-1", None, true)
                .await
                .unwrap()
                .children
                .len(),
            1
        );
        assert!(client.child("run-1", "wrong").await.is_err());
        client
            .child_approve("run-1", "chi-1", "approval-1", "command-1", true)
            .await
            .unwrap();
        client
            .child_resolve(
                "run-1",
                "chi-1",
                "call-1",
                "command-2",
                Resolution::Completed {
                    output: Value::Null,
                },
            )
            .await
            .unwrap();
        let requests = server.await.unwrap();
        assert!(requests[0].path.contains("pending_only=true"));
        assert_eq!(
            requests[2].body,
            json!({"command_id":"command-1","approved":true})
        );
        assert_eq!(
            requests[3].body,
            json!({"command_id":"command-2","call_id":"call-1","resolution":{"resolution":"completed","output":null}})
        );
    }
    #[tokio::test]
    async fn children_same_alias_remain_distinct_across_pages() {
        let summary = |id: &str, call: &str| json!({"id":id,"parent_run_id":"run-1","parent_node_id":"node-1","origin":{"kind":"agent_tool","call_id":call},"alias":"research","agent":{"kind":"agent","id":"child","version":"v1"},"node":null,"status":"running","observable":true,"history_lost":false,"cancel_requested":false,"applied":false,"last_error":null,"approval_count":0,"unknown_call_count":0});
        let (client, server) = fake(vec![(200, json!({"children":[summary("chi-1","call-1")],"next_cursor":"chi-1","has_more":true})), (200, json!({"children":[summary("chi-2","call-2")],"next_cursor":null,"has_more":false}))], "").await;
        let first = client.children("run-1", None, true).await.unwrap();
        let second = client
            .children("run-1", first.next_cursor.as_deref(), true)
            .await
            .unwrap();
        assert_ne!(first.children[0].id, second.children[0].id);
        assert_ne!(first.children[0].origin, second.children[0].origin);
        assert!(server.await.unwrap()[1].path.contains("after_cursor=chi-1"));
    }
    async fn read_request(socket: &mut tokio::net::TcpStream) -> Captured {
        let mut bytes = Vec::new();
        let boundary = loop {
            let mut chunk = [0; 4096];
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0, "request disconnected unexpectedly");
            bytes.extend_from_slice(&chunk[..n]);
            if let Some(i) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let headers = String::from_utf8(bytes[..boundary].to_vec()).unwrap();
        let length = headers
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .map(|n| n.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        while bytes.len() < boundary + length {
            let mut chunk = [0; 4096];
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            bytes.extend_from_slice(&chunk[..n]);
        }
        let path = headers.lines().next().unwrap().to_owned();
        let body = if length == 0 {
            Value::Null
        } else {
            serde_json::from_slice(&bytes[boundary..boundary + length]).unwrap()
        };
        Captured {
            path,
            headers,
            body,
        }
    }
    async fn reply(socket: &mut tokio::net::TcpStream, status: u16, body: &Value, extra: &str) {
        let bytes = body.to_string();
        socket.write_all(format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n{bytes}", bytes.len()).as_bytes()).await.unwrap();
    }
    async fn fake(
        replies: Vec<(u16, Value)>,
        token: &str,
    ) -> (ApiClient, JoinHandle<Vec<Captured>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: token.into(),
        };
        let task = tokio::spawn(async move {
            let mut captured = Vec::new();
            for (status, body) in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                captured.push(read_request(&mut socket).await);
                reply(&mut socket, status, &body, "").await;
            }
            captured
        });
        (ApiClient::new(config).unwrap(), task)
    }
    #[tokio::test]
    async fn background_task_queries_validate_parent_and_preserve_continuation() {
        let record = json!({"task":{"id":"task-1","spec":{"request_id":"request-1","target":{"kind":"workflow","id":"wf","version":"1"},"due_at":"2026-01-01T00:00:00Z"},"run_id":"child-1","enqueue_state":null,"created_at":"now"},"parent_run_id":"run-1","parent_call_id":"call-1","parent_thread_id":"thread-1","child_status":"success","inbox_id":"inbox-1","continuation_run_id":"run-2","cancel_requested":false,"created_at":"now"});
        let legacy: BackgroundTaskRecord = serde_json::from_value(record.clone()).unwrap();
        assert!(legacy.remote_child.is_none());
        let mut remote_record = record.clone();
        remote_record["remote_child"] = json!({"invocation_id":"inv-1","run_id":"remote-1","status":"success","history_lost":false});
        let (client, server) = fake(
            vec![(200, remote_record), (200, json!({"tasks":[record]}))],
            "",
        )
        .await;
        let remote = client.background_task("task-1").await.unwrap();
        assert_eq!(remote.continuation_run_id.as_deref(), Some("run-2"));
        assert_eq!(remote.task.run_id.as_deref(), Some("child-1"));
        assert_eq!(
            remote.remote_child.unwrap().run_id.as_deref(),
            Some("remote-1")
        );
        assert_eq!(client.background_tasks("run-1").await.unwrap().len(), 1);
        let requests = server.await.unwrap();
        assert_eq!(requests[0].path, "GET /v1/background-tasks/task-1 HTTP/1.1");
        assert_eq!(
            requests[1].path,
            "GET /v1/runs/run-1/background-tasks HTTP/1.1"
        );
    }

    fn run_json(status: &str) -> Value {
        json!({ "id":"run-1", "thread_id":"thr-1", "target": {"kind":"agent","id":"chat","version":"v1"}, "status":status,"last_seq":4,"input":"你好","output":null,"error":null,"pending_approvals":[],"finish_reason":null,"suspended":[],"suspend_payload":null })
    }
    fn event_json(seq: u64) -> Value {
        json!({"id":format!("event-{seq}"),"run_id":"run-1","seq":seq,"created_at":"now","type":"future-event","from":"SYSTEM","payload":[1,"原始值"]})
    }
    fn start_request() -> StartRequest {
        StartRequest {
            request_id: "req-original".into(),
            thread_id: "thr-1".into(),
            target: Target {
                kind: "agent".into(),
                id: "chat".into(),
                version: Some("v1".into()),
            },
            input: json!("你好"),
            retrieval_refs: vec![],
            context_window: None,
            request_context: None,
        }
    }

    /// A program can link two cryptography libraries for TLS, as this workspace does with all
    /// features. Following a run on an HTTPS server used to panic there.
    #[tokio::test]
    async fn an_encrypted_event_stream_fails_without_a_panic() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = ApiClient::new(ConnectionConfig {
            base_url: format!("https://{}", listener.local_addr().unwrap()),
            token: String::new(),
        })
        .unwrap();
        let server = tokio::spawn(async move { drop(listener.accept().await.unwrap()) });
        let result = client.socket("run", 0).await;
        assert!(matches!(result, Err(ApiError::WebSocket)));
        server.await.unwrap();
    }

    #[test]
    fn connection_and_credentials_are_validated_without_echo() {
        for base in [
            "file:///tmp/x",
            "http://user:password@localhost",
            "https://host/path",
            "https://host/?key=private",
            "https://host/#private",
        ] {
            assert!(matches!(
                ApiClient::new(ConnectionConfig {
                    base_url: base.into(),
                    token: String::new()
                }),
                Err(ApiError::InvalidConnection)
            ));
        }
        for host in ["localhost", "127.0.0.1", "127.2.3.4", "[::1]"] {
            assert!(safe_credentials(
                &Url::parse(&format!("http://{host}:4111")).unwrap()
            ));
        }
        for base in [
            "http://example.com",
            "http://localhost.evil",
            "http://[::ffff:127.0.0.1]",
        ] {
            assert!(!safe_credentials(&Url::parse(base).unwrap()));
        }
        let config = ConnectionConfig {
            base_url: "http://127.0.0.1:4111".into(),
            token: "test-private-token".into(),
        };
        assert!(
            !serde_json::to_string(&config)
                .unwrap()
                .contains("test-private-token")
        );
        assert!(!format!("{config:?}").contains("test-private-token"));
        assert!(matches!(
            ApiClient::new(ConnectionConfig {
                base_url: "http://example.com".into(),
                token: "test-private-token".into()
            }),
            Err(ApiError::UnsafeCredentialTransport)
        ));
    }

    #[tokio::test]
    async fn typed_catalog_threads_messages_and_run_requests_match_protocol() {
        let thread = json!({"id":"thr-1","title":"中文会话","resource_id":"local"});
        let (client, task) = fake(
            vec![
                (200, json!({"agents":[],"workflows":[],"tools":[]})),
                (200, json!({"threads":[thread.clone()]})),
                (201, thread.clone()),
                (200, thread.clone()),
                (
                    200,
                    json!({"messages":[],"next_cursor":"msg-1","has_more":true}),
                ),
                (202, run_json("running")),
                (200, run_json("running")),
                (
                    200,
                    json!({"events":[event_json(5)],"next_seq":5,"has_more":false}),
                ),
            ],
            "test-token",
        )
        .await;
        assert!(client.catalog().await.unwrap().agents.is_empty());
        assert!(!client.threads(true).await.unwrap()[0].archived);
        client.create_thread("中文会话").await.unwrap();
        client
            .update_thread(
                "thr-1",
                ThreadPatch {
                    title: None,
                    archived: Some(true),
                },
            )
            .await
            .unwrap();
        assert!(
            client
                .messages("thr-1", Some("msg /?#"))
                .await
                .unwrap()
                .has_more
        );
        client.start(start_request()).await.unwrap();
        client.run("run /?#").await.unwrap();
        assert_eq!(
            client.events("run-1", 4).await.unwrap().events[0].payload,
            json!([1, "原始值"])
        );
        let requests = task.await.unwrap();
        assert_eq!(requests[1].path, "GET /v1/threads?archived=all HTTP/1.1");
        assert_eq!(requests[3].body, json!({"archived":true}));
        assert!(requests[4].path.contains("before=msg+%2F%3F%23"));
        assert_eq!(requests[5].body["request_id"], "req-original");
        assert_eq!(requests[5].body["target"]["version"], "v1");
        assert_eq!(requests[6].path, "GET /v1/runs/run%20%2F%3F%23 HTTP/1.1");
        assert!(
            requests
                .iter()
                .all(|r| r.headers.contains("Bearer test-token"))
        );
    }

    #[tokio::test]
    async fn write_errors_are_safe_and_never_retried() {
        let (client, task) = fake(
            vec![(500, json!({"error":{"message":"test-private-key"}}))],
            "",
        )
        .await;
        let error = client.start(start_request()).await.unwrap_err();
        assert_eq!(
            error,
            ApiError::Http {
                status: 500,
                code: None,
                message: None,
            }
        );
        assert!(!format!("{error:?} {error}").contains("test-private-key"));
        assert_eq!(task.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn provider_errors_never_expose_response_and_keys_require_safe_origin() {
        let (client, task) = fake(
            vec![(
                400,
                json!({"api_key":"test-private-key","error":{"message":"test-private-key"}}),
            )],
            "",
        )
        .await;
        let error = client
            .save_provider(
                ProviderId::MinimaxCn,
                ProviderUpdate {
                    model_id: "chosen-model".into(),
                    api_key: Some("test-private-key".into()),
                    max_output_tokens: Some(512),
                    base_url: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "cannot save model configuration");
        assert!(!format!("{error:?}").contains("test-private-key"));
        let requests = task.await.unwrap();
        assert_eq!(requests[0].path, "PUT /v1/providers/minimax-cn HTTP/1.1");
        assert_eq!(requests[0].body["max_output_tokens"], 512);
        let remote = ApiClient::new(ConnectionConfig {
            base_url: "http://example.com".into(),
            token: String::new(),
        })
        .unwrap();
        assert_eq!(
            remote
                .save_provider(
                    ProviderId::Openai,
                    ProviderUpdate {
                        model_id: "user-choice".into(),
                        api_key: Some("test-only".into()),
                        max_output_tokens: None,
                        base_url: None,
                    }
                )
                .await
                .unwrap_err(),
            ApiError::UnsafeCredentialTransport
        );
    }

    #[tokio::test]
    async fn provider_save_rejects_redirect_without_sending_to_destination() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: String::new(),
        };
        let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let location = format!(
            "Location: http://{}/steal\r\n",
            destination.local_addr().unwrap()
        );
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request(&mut socket).await;
            reply(&mut socket, 307, &json!({}), &location).await;
        });
        let result = ApiClient::new(config)
            .unwrap()
            .save_provider(
                ProviderId::Openai,
                ProviderUpdate {
                    model_id: "user-choice".into(),
                    api_key: Some("test-only".into()),
                    max_output_tokens: None,
                    base_url: None,
                },
            )
            .await;
        assert!(matches!(
            result,
            Err(ApiError::Provider {
                status: Some(307),
                ..
            })
        ));
        task.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), destination.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn approval_resume_cancel_and_rerun_preserve_explicit_actions() {
        let approval = json!({"id":"approval-1","run_id":"run-1","call_id":"call-1","tool_id":"write","input":{},"definition_version":"v1","status":"approved","reason":null});
        let (client, task) = fake(
            vec![
                (200, approval.clone()),
                (200, approval),
                (200, run_json("running")),
                (200, run_json("canceled")),
                (202, run_json("running")),
            ],
            "",
        )
        .await;
        client.approve("run-1", "call-1").await.unwrap();
        client
            .decline("run-1", "call-1", Some("declined"))
            .await
            .unwrap();
        client
            .resume(
                "run-1",
                ResumeRequest {
                    request_id: "resume-original".into(),
                    step: Some(vec!["ask".into()]),
                    resume_data: json!({"answer":"确认"}),
                    ruza_node_instance_id: Some("node-2".into()),
                },
            )
            .await
            .unwrap();
        client.cancel("run-1").await.unwrap();
        let previous: Run = serde_json::from_value(run_json("success")).unwrap();
        client
            .rerun(&previous, "brand-new-request".into())
            .await
            .unwrap();
        let requests = task.await.unwrap();
        assert!(
            requests[0]
                .path
                .ends_with("/tool-calls/call-1/approve HTTP/1.1")
        );
        assert_eq!(requests[1].body["reason"], "declined");
        assert_eq!(requests[2].body["request_id"], "resume-original");
        assert_eq!(requests[2].body["ruza_node_instance_id"], "node-2");
        assert_eq!(requests[4].body["request_id"], "brand-new-request");
        assert_eq!(
            requests[4].body["target"],
            json!({"kind":"agent","id":"chat","version":"v1"})
        );
        assert_eq!(requests[4].body["retrieval_refs"], json!([]));
        for status in ["running", "suspended", "outcome_unknown", "waiting"] {
            let run: Run = serde_json::from_value(run_json(status)).unwrap();
            assert!(matches!(
                client.rerun(&run, "another".into()).await,
                Err(ApiError::InvalidRequest(_))
            ));
        }
    }

    // The handshake callback must return the large error type that embeds the HTTP response and cannot be boxed; only this test opts out.
    #[allow(clippy::result_large_err)]
    #[tokio::test]
    async fn authenticated_socket_uses_fresh_single_ticket_and_committed_cursor() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: "test-long-token".into(),
        };
        let task = tokio::spawn(async move {
            for index in 1..=2 {
                let (mut http, _) = listener.accept().await.unwrap();
                let captured = read_request(&mut http).await;
                assert_eq!(captured.path, "POST /v1/ws-tickets HTTP/1.1");
                assert!(captured.headers.contains("Bearer test-long-token"));
                assert_eq!(captured.body, json!({"run_id":"run-1"}));
                reply(
                    &mut http,
                    200,
                    &json!({"ticket":format!("single-{index}"),"expires_at":"soon"}),
                    "",
                )
                .await;
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_hdr_async(
                    stream,
                    move |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                          response| {
                        assert_eq!(request.uri().path(), "/v1/runs/run-1/events/ws");
                        assert_eq!(
                            request.uri().query(),
                            Some(format!("after=4&ticket=single-{index}").as_str())
                        );
                        assert!(request.headers().get(AUTHORIZATION).is_none());
                        assert!(!request.uri().to_string().contains("test-long-token"));
                        Ok(response)
                    },
                )
                .await
                .unwrap();
                socket
                    .send(SocketMessage::Text(event_json(4).to_string().into()))
                    .await
                    .unwrap();
                socket
                    .send(SocketMessage::Text(event_json(5).to_string().into()))
                    .await
                    .unwrap();
                socket.close(None).await.unwrap();
            }
        });
        let client = ApiClient::new(config).unwrap();
        for _ in 0..2 {
            let mut socket = client.socket("run-1", 4).await.unwrap();
            let event = socket.next_event().await.unwrap().unwrap();
            assert_eq!(event.seq, 5);
            assert_eq!(event.payload, json!([1, "原始值"]));
            assert_eq!(socket.cursor(), 5);
            assert!(socket.next_event().await.unwrap().is_none());
        }
        task.await.unwrap();
    }
    #[tokio::test]
    async fn malformed_and_oversized_responses_fail_explicitly() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: String::new(),
        };
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad")
                .await
                .unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });
        let client = ApiClient::new(config).unwrap();
        assert_eq!(
            client.catalog().await.unwrap_err(),
            ApiError::InvalidResponse
        );
        assert_eq!(
            client.catalog().await.unwrap_err(),
            ApiError::ResponseTooLarge
        );
        task.await.unwrap();
    }

    #[tokio::test]
    async fn demo_and_unchecked_provider_health_remain_explicit() {
        let status = json!({"provider":"openai","model_id":"user-chosen","model_ref":{"id":"configured-openai","version":"v1"},"agent_ref":null,"credential_configured":true,"max_output_tokens":512,"active":true,"restart_required":false,"health":"not_checked","host_managed":false});
        let (client, task) = fake(
            vec![(
                200,
                json!({"providers":[status],"demo_mode":true,"can_configure":true}),
            )],
            "",
        )
        .await;
        let providers = client.providers().await.unwrap();
        assert!(providers.demo_mode);
        assert_eq!(providers.providers[0].health, "not_checked");
        task.await.unwrap();
    }

    #[tokio::test]
    async fn websocket_rejects_cross_run_frame_without_advancing_cursor() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: String::new(),
        };
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut event = event_json(5);
            event["run_id"] = json!("other-run");
            socket
                .send(SocketMessage::Text(event.to_string().into()))
                .await
                .unwrap();
        });
        let client = ApiClient::new(config).unwrap();
        let mut socket = client.socket("run-1", 4).await.unwrap();
        assert!(matches!(
            socket.next_event().await,
            Err(ApiError::InvalidResponse)
        ));
        assert_eq!(socket.cursor(), 4);
        task.await.unwrap();
    }
    #[tokio::test]
    async fn wait_and_unknown_resolution_keep_persisted_identity() {
        let wait = json!({"id":"wait-1","run_id":"run-1","node_instance_id":"node-7","definition_ref":{"kind":"workflow","id":"form","version":"v2"},"condition":{"kind":"input","schema":{"type":"object"}},"prompt":"Please confirm","status":"pending","payload":null,"created_at":"now","resumed_at":null});
        let (client, task) = fake(
            vec![(200, json!({"waits":[wait]})), (200, run_json("success"))],
            "",
        )
        .await;
        let waits = client.waits("run-1").await.unwrap();
        assert_eq!(waits[0].node_instance_id, "node-7");
        assert!(matches!(waits[0].condition, WaitCondition::Input { .. }));
        client
            .resolve(
                "run-1",
                "frozen-call-1",
                Resolution::Completed {
                    output: json!({"confirmed":true}),
                },
            )
            .await
            .unwrap();
        let requests = task.await.unwrap();
        assert_eq!(
            requests[0].path,
            "GET /v1/runs/run-1/waits?status=pending HTTP/1.1"
        );
        assert_eq!(
            requests[1].path,
            "POST /v1/runs/run-1/calls/frozen-call-1/resolve HTTP/1.1"
        );
        assert_eq!(
            requests[1].body,
            json!({"resolution":"completed","output":{"confirmed":true}})
        );
    }
    #[tokio::test]
    async fn websocket_rejects_gap_without_advancing_then_replays_contiguously() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: String::new(),
        };
        let task = tokio::spawn(async move {
            for sequence in [&[3, 4, 6][..], &[5, 6][..]] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                for &seq in sequence {
                    socket
                        .send(SocketMessage::Text(event_json(seq).to_string().into()))
                        .await
                        .unwrap();
                }
                socket.close(None).await.unwrap();
            }
        });
        let client = ApiClient::new(config).unwrap();
        let mut socket = client.socket("run-1", 4).await.unwrap();
        assert!(matches!(
            socket.next_event().await,
            Err(ApiError::InvalidResponse)
        ));
        assert_eq!(socket.cursor(), 4);
        let mut resumed = client.socket("run-1", socket.cursor()).await.unwrap();
        assert_eq!(resumed.next_event().await.unwrap().unwrap().seq, 5);
        assert_eq!(resumed.next_event().await.unwrap().unwrap().seq, 6);
        assert_eq!(resumed.cursor(), 6);
        assert!(resumed.next_event().await.unwrap().is_none());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn structured_http_errors_parse_bounded_safe_envelope_and_fallback_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ConnectionConfig {
            base_url: format!("http://{}", listener.local_addr().unwrap()),
            token: String::new(),
        };
        let long_msg = format!("prefix\x1b\n{}", "a".repeat(300));
        let oversized = "x".repeat(5000);
        let task = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            read_request(&mut s1).await;
            let conflict_body =
                json!({"error":{"code":"conflict","message":"thread already has an active run"}});
            reply(&mut s1, 409, &conflict_body, "").await;

            let (mut s2, _) = listener.accept().await.unwrap();
            read_request(&mut s2).await;
            let long_body = json!({"error":{"code":"invalid_request\x07","message":long_msg}});
            reply(&mut s2, 422, &long_body, "").await;

            let (mut s3, _) = listener.accept().await.unwrap();
            read_request(&mut s3).await;
            let huge_body = json!({"error":{"code":"provider_error","message":oversized}});
            reply(&mut s3, 502, &huge_body, "").await;

            let (mut s4, _) = listener.accept().await.unwrap();
            read_request(&mut s4).await;
            let raw = b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            s4.write_all(raw).await.unwrap();
        });

        let client = ApiClient::new(config).unwrap();
        let conflict = client.catalog().await.unwrap_err();
        let expected_conflict = ApiError::Http {
            status: 409,
            code: Some("conflict".into()),
            message: Some("thread already has an active run".into()),
        };
        assert_eq!(conflict, expected_conflict);
        let expected_display =
            "server request failed (HTTP 409, conflict): thread already has an active run";
        assert_eq!(conflict.to_string(), expected_display);

        let truncated = client.catalog().await.unwrap_err();
        let ApiError::Http {
            status: 422,
            code: Some(code),
            message: Some(message),
        } = &truncated
        else {
            panic!("unexpected error: {truncated:?}");
        };
        assert_eq!(code, "invalid_request");
        assert_eq!(message.chars().count(), 256);
        assert!(message.starts_with("prefixaaa"));
        assert!(!message.chars().any(char::is_control));

        let too_big = client.catalog().await.unwrap_err();
        let expected_502 = ApiError::Http {
            status: 502,
            code: None,
            message: None,
        };
        assert_eq!(too_big, expected_502);
        assert_eq!(too_big.to_string(), "server request failed (HTTP 502)");

        let empty = client.catalog().await.unwrap_err();
        let expected_503 = ApiError::Http {
            status: 503,
            code: None,
            message: None,
        };
        assert_eq!(empty, expected_503);
        assert_eq!(empty.to_string(), "server request failed (HTTP 503)");
        task.await.unwrap();
    }

    #[tokio::test]
    async fn run_unknown_calls_and_extended_providers_preserve_wire_compatibility() {
        let bare: Run = serde_json::from_value(run_json("running")).unwrap();
        assert!(bare.unknown_calls.is_empty());
        let bare_wire = serde_json::to_value(&bare).unwrap();
        assert!(bare_wire.get("unknown_calls").is_none());

        let mut with_unknown = run_json("outcome_unknown");
        with_unknown["unknown_calls"] = json!([{
            "call_id": "cal-1",
            "tool_id": "shell",
            "definition_version": "1",
            "input": {"cmd": "ls"}
        }]);
        let parsed: Run = serde_json::from_value(with_unknown).unwrap();
        assert_eq!(parsed.unknown_calls.len(), 1);
        assert_eq!(parsed.unknown_calls[0].kind, "tool");
        assert_eq!(parsed.unknown_calls[0].tool_id, "shell");

        for (provider, wire) in [
            (ProviderId::Gemini, "gemini"),
            (ProviderId::Deepseek, "deepseek"),
            (ProviderId::Openrouter, "openrouter"),
            (ProviderId::Ollama, "ollama"),
            (ProviderId::Groq, "groq"),
            (ProviderId::Mistral, "mistral"),
            (ProviderId::Xai, "xai"),
            (ProviderId::OpenaiCompatible, "openai-compatible"),
        ] {
            assert_eq!(provider.as_str(), wire);
            assert_eq!(serde_json::to_value(provider).unwrap(), json!(wire));
            let decoded: ProviderId = serde_json::from_value(json!(wire)).unwrap();
            assert_eq!(decoded, provider);
        }
        let future: ProviderId = serde_json::from_value(json!("future-vendor")).unwrap();
        assert_eq!(future, ProviderId::Unknown);

        let status = json!({
            "provider": "ollama",
            "model_id": "llama3",
            "model_ref": null,
            "agent_ref": null,
            "credential_configured": false,
            "max_output_tokens": 1024,
            "base_url": "http://127.0.0.1:11434/v1",
            "active": true,
            "restart_required": false,
            "health": "not_checked",
            "host_managed": false
        });
        let (client, server) = fake(vec![(200, status)], "").await;
        let saved: ProviderSummary = client
            .save_provider(
                ProviderId::Ollama,
                ProviderUpdate {
                    model_id: "llama3".into(),
                    api_key: None,
                    max_output_tokens: Some(1024),
                    base_url: Some("http://127.0.0.1:11434/v1".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(saved.base_url.as_deref(), Some("http://127.0.0.1:11434/v1"));
        let requests = server.await.unwrap();
        assert_eq!(requests[0].path, "PUT /v1/providers/ollama HTTP/1.1");
        assert_eq!(requests[0].body["base_url"], "http://127.0.0.1:11434/v1");
    }

    #[tokio::test]
    async fn thread_inbox_routes_preserve_requests_and_lifecycle() {
        let mut request = start_request();
        request.thread_id = "thread/one".into();
        request.retrieval_refs = vec![RetrievalRef {
            scope: RetrievalScope {
                resource_id: "resource-1".into(),
                thread_id: Some(request.thread_id.clone()),
            },
            source_id: "source-1".into(),
            version: 3,
            chunk_index: 2,
        }];
        request.context_window = Some(ContextWindow {
            last_messages: 12,
            max_chars: 2048,
        });
        request.request_context = Some(json!({"source": "external", "nested": [1, true]}));
        let queued = json!({
            "id": "inbox/one", "thread_id": request.thread_id,
            "seq": 9, "request_id": request.request_id, "status": "queued",
            "run_id": null, "request": request, "created_at": "2026-11-21T00:00:00Z"
        });
        let mut dispatched = queued.clone();
        dispatched["status"] = json!("dispatched");
        dispatched["run_id"] = json!("run-1");
        let mut cancelled = queued.clone();
        cancelled["status"] = json!("cancelled");
        let (client, server) = fake(
            vec![
                (202, queued.clone()),
                (202, queued.clone()),
                (200, json!({"items": [queued, dispatched]})),
                (200, cancelled),
                (200, json!({"items": []})),
            ],
            "inbox-token",
        )
        .await;
        let item = client
            .enqueue_thread_message(request.clone())
            .await
            .unwrap();
        assert_eq!(item.status, ThreadInboxStatus::Queued);
        assert_eq!(item.seq, 9);
        assert_eq!(json!(item.request), json!(request));
        let replay = client
            .enqueue_thread_message(request.clone())
            .await
            .unwrap();
        assert_eq!(replay.id, item.id);
        let items = client.list_thread_inbox(&request.thread_id).await.unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[1].status, ThreadInboxStatus::Dispatched);
        assert_eq!(items[1].run_id.as_deref(), Some("run-1"));
        let cancelled = client
            .cancel_thread_inbox(&request.thread_id, &item.id)
            .await
            .unwrap();
        assert_eq!(cancelled.status, ThreadInboxStatus::Cancelled);
        assert_eq!(json!(cancelled.request), json!(request));
        assert!(
            client
                .list_thread_inbox(&request.thread_id)
                .await
                .unwrap()
                .is_empty()
        );
        let requests = server.await.unwrap();
        assert_eq!(
            requests[0].path,
            "POST /v1/threads/thread%2Fone/inbox HTTP/1.1"
        );
        assert_eq!(requests[0].body, json!(request));
        assert_eq!(requests[1].body, requests[0].body);
        assert!(
            requests[0]
                .headers
                .to_ascii_lowercase()
                .contains("authorization: bearer inbox-token")
        );
        assert_eq!(
            requests[2].path,
            "GET /v1/threads/thread%2Fone/inbox HTTP/1.1"
        );
        assert_eq!(
            requests[3].path,
            "POST /v1/threads/thread%2Fone/inbox/inbox%2Fone/cancel HTTP/1.1"
        );
        assert_eq!(requests[3].body, json!({}));
    }

    #[tokio::test]
    async fn thread_inbox_errors_are_returned_without_retry() {
        let (client, server) = fake(
            vec![
                (
                    409,
                    json!({"error": {"code": "conflict", "message": "request changed"}}),
                ),
                (
                    404,
                    json!({"error": {"code": "not_found", "message": "inbox item does not exist"}}),
                ),
            ],
            "",
        )
        .await;
        let mut request = start_request();
        request.request_id.clear();
        assert!(matches!(
            client.enqueue_thread_message(request.clone()).await,
            Err(ApiError::InvalidRequest(_))
        ));
        request.request_id = "x".repeat(257);
        assert!(matches!(
            client.enqueue_thread_message(request.clone()).await,
            Err(ApiError::InvalidRequest(_))
        ));
        request.request_id = "request-1".into();
        assert!(matches!(
            client.enqueue_thread_message(request).await,
            Err(ApiError::Http { status: 409, .. })
        ));
        assert!(matches!(
            client.cancel_thread_inbox("thread-1", "other-item").await,
            Err(ApiError::Http { status: 404, .. })
        ));
        assert_eq!(server.await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn tasks_schedules_memory_documents_and_observations_routes_match_protocol() {
        let task_spec = TaskSpec {
            request_id: "task-req-1".into(),
            target: DefinitionRef {
                kind: "workflow".into(),
                id: "demo".into(),
                version: "1".into(),
            },
            input: json!({"x": 1}),
            due_at: "2026-11-18T00:00:00Z".into(),
        };
        let task_json = json!({
            "id": "tsk-1",
            "spec": task_spec,
            "run_id": null,
            "enqueue_state": "queued",
            "error": null,
            "created_at": "2026-11-18T00:00:00Z"
        });
        let sched_json = json!({
            "id": "sch-1",
            "target": {"kind": "workflow", "id": "demo", "version": "1"},
            "input": {},
            "trigger": {"kind": "interval", "every_ms": 60000},
            "paused": false
        });
        let wm_json = json!({
            "scope": {"resource_id": "res-1", "thread_id": "thr-1"},
            "revision": 1,
            "content": "notes"
        });
        let obs_json = json!({"id": "obs-1", "thread_id": "thr-1", "content": "fact"});
        let doc_summary = json!({
            "source_id": "guide",
            "version": 1,
            "model_id": null,
            "dimensions": null,
            "mode": "hybrid",
            "chunk_count": 2,
            "metadata": {}
        });
        let hit_json = json!({
            "source_id": "guide",
            "version": 1,
            "chunk_index": 0,
            "text": "durable state",
            "score": 0.95,
            "score_kind": "hybrid",
            "metadata": {}
        });
        let thread_json =
            json!({"id":"thr-1","title":"work","resource_id":"res-1","archived":true});

        let (client, server) = fake(
            vec![
                (201, thread_json.clone()),
                (200, json!({"threads": [thread_json]})),
                (202, task_json.clone()),
                (200, json!({"tasks": [task_json.clone()]})),
                (200, task_json.clone()),
                (200, task_json.clone()),
                (200, task_json),
                (201, sched_json.clone()),
                (200, json!({"schedules": [sched_json.clone()]})),
                (200, sched_json.clone()),
                (200, sched_json.clone()),
                (200, sched_json),
                (200, json!({"deleted": true})),
                (200, json!({"memory": wm_json.clone()})),
                (200, wm_json.clone()),
                (200, json!({"memory": null})),
                (200, wm_json),
                (200, json!({"observations": [obs_json.clone()]})),
                (201, obs_json),
                (200, json!({"pruned": 2, "remaining": 5})),
                (201, json!({"source_id": "guide", "version": 1})),
                (200, json!({"documents": [doc_summary.clone()]})),
                (200, json!({"hits": [hit_json.clone()]})),
                (200, json!({"deleted": true})),
                (201, json!({"source_id": "guide", "version": 2})),
                (200, json!({"documents": [doc_summary]})),
                (200, json!({"hits": [hit_json]})),
                (200, json!({"deleted": false})),
            ],
            "",
        )
        .await;

        let created = client
            .create_thread_in_resource(Some("work"), Some("res-1"))
            .await
            .unwrap();
        assert_eq!(created.resource_id, "res-1");
        let archived = client.threads_filtered(Some(true)).await.unwrap();
        assert_eq!(archived.len(), 1);

        let enqueued = client.enqueue_task(task_spec).await.unwrap();
        assert_eq!(enqueued.id, "tsk-1");
        assert_eq!(client.tasks().await.unwrap().len(), 1);
        assert_eq!(client.task("tsk-1").await.unwrap().id, "tsk-1");
        assert_eq!(client.cancel_task("tsk-1").await.unwrap().id, "tsk-1");
        assert_eq!(client.retry_task("tsk-1").await.unwrap().id, "tsk-1");

        let sched_body = json!({
            "target": {"kind": "workflow", "id": "demo", "version": "1"},
            "input": {},
            "trigger": {"kind": "interval", "every_ms": 60000}
        });
        let created_sched = client.create_schedule(sched_body).await.unwrap();
        assert_eq!(created_sched.id, "sch-1");
        assert_eq!(client.schedules().await.unwrap().len(), 1);
        assert_eq!(client.schedule("sch-1").await.unwrap().id, "sch-1");
        let paused = client.pause_schedule("sch-1").await.unwrap();
        assert_eq!(paused.id, "sch-1");
        let resumed = client.resume_schedule("sch-1").await.unwrap();
        assert_eq!(resumed.id, "sch-1");
        assert!(client.delete_schedule("sch-1").await.unwrap());

        let mem = client.thread_working_memory("thr-1").await.unwrap();
        assert_eq!(mem.unwrap().revision, 1);
        let updated = client
            .update_thread_working_memory("thr-1", 1, "next")
            .await
            .unwrap();
        assert_eq!(updated.revision, 1);
        let res_mem = client.resource_working_memory("res-1").await.unwrap();
        assert!(res_mem.is_none());
        client
            .update_resource_working_memory("res-1", 0, "shared")
            .await
            .unwrap();

        let obs_list = client.thread_observations("thr-1").await.unwrap();
        assert_eq!(obs_list.len(), 1);
        let obs = client
            .add_thread_observation("thr-1", json!({"content": "fact"}))
            .await
            .unwrap();
        assert_eq!(obs.id, "obs-1");
        let pruned = client.prune_thread_observations("thr-1", 5).await.unwrap();
        assert_eq!(pruned.pruned, Some(2));

        let doc_req = DocumentIngestRequest::new(RetrievalMode::Hybrid, "guide", "durable state");
        let search_req = DocumentSearchRequest::new(RetrievalMode::Hybrid, "durable");
        let receipt = client
            .ingest_thread_document("thr-1", doc_req.clone())
            .await
            .unwrap();
        assert_eq!(receipt.version, 1);
        let thr_docs = client.list_thread_documents("thr-1").await.unwrap();
        assert_eq!(thr_docs.len(), 1);
        let hits = client
            .search_thread_documents("thr-1", search_req.clone())
            .await
            .unwrap();
        assert_eq!(hits[0].score_kind, "hybrid");
        let thr_deleted = client
            .delete_thread_document("thr-1", "guide")
            .await
            .unwrap();
        assert!(thr_deleted);

        let res_receipt = client
            .ingest_resource_document("res-1", doc_req)
            .await
            .unwrap();
        assert_eq!(res_receipt.version, 2);
        let res_docs = client.list_resource_documents("res-1").await.unwrap();
        assert_eq!(res_docs.len(), 1);
        let res_hits = client
            .search_resource_documents("res-1", search_req)
            .await
            .unwrap();
        assert_eq!(res_hits.len(), 1);
        let res_deleted = client
            .delete_resource_document("res-1", "guide")
            .await
            .unwrap();
        assert!(!res_deleted);

        let requests = server.await.unwrap();
        assert_eq!(
            requests[0].body,
            json!({"title":"work","resource_id":"res-1"})
        );
        assert_eq!(requests[1].path, "GET /v1/threads?archived=true HTTP/1.1");
        assert_eq!(requests[6].path, "POST /v1/tasks/tsk-1/retry HTTP/1.1");
        assert_eq!(requests[12].path, "DELETE /v1/schedules/sch-1 HTTP/1.1");
        let expected_prune = "POST /v1/threads/thr-1/observations/prune HTTP/1.1";
        assert_eq!(requests[19].path, expected_prune);
        assert_eq!(requests[20].body["mode"], "hybrid");
        let expected_search = "POST /v1/resources/res-1/retrieval/search HTTP/1.1";
        assert_eq!(requests[26].path, expected_search);
    }

    #[tokio::test]
    async fn signals_evals_scores_trace_and_agent_config_routes_match_protocol() {
        let approval_json = json!({
            "id": "apv-1",
            "run_id": "run-1",
            "call_id": "cal-1",
            "tool_id": "shell",
            "input": {},
            "definition_version": "1",
            "status": "pending",
            "reason": null
        });
        let signal_json = json!({
            "seq": 1,
            "run_id": "run-1",
            "signal_id": "sig-1",
            "name": "ready",
            "payload": {"ok": true},
            "status": "consumed",
            "wait_id": "wai-1",
            "created_at": "now",
            "error": null,
            "consumed_at": "now"
        });
        let child_json = json!({
            "id": "chi-1",
            "parent_run_id": "run-1",
            "parent_node_id": "node-1",
            "origin": {"kind": "agent_tool", "call_id": "call-1"},
            "request": {"parent_run_id": "run-1", "parent_node_id": "node-1"},
            "snapshot": null,
            "observable": true,
            "history_lost": false,
            "cancel_requested": false,
            "applied": false,
            "last_error": null
        });
        let dataset_json = json!({
            "reference": {"id": "ds-1", "version": 1},
            "items": [{"id": "c1", "input": "q", "expected": "a"}]
        });
        let exp_spec = ExperimentSpec {
            request_id: "exp-req-1".into(),
            dataset: DatasetRef {
                id: "ds-1".into(),
                version: 1,
            },
            target: DefinitionRef {
                kind: "agent".into(),
                id: "helper".into(),
                version: "1".into(),
            },
            scorers: vec![Scorer {
                id: "exact".into(),
                version: "1".into(),
                kind: ScorerKind::Exact,
            }],
        };
        let exp_json = json!({
            "id": "exp-1",
            "spec": exp_spec,
            "status": "completed",
            "error": null,
            "cases": []
        });
        let node_json = json!({
            "id": "nod-1",
            "key": {"run_id": "run-1", "node_path": ["root"], "iteration_path": []},
            "kind": "tool",
            "status": "success",
            "revision": 2,
            "input": "in",
            "output": "out",
            "error": null,
            "created_at": "now",
            "updated_at": "now"
        });
        let totals = json!({
            "calls": 2, "unreported_calls": 0, "input_tokens": 200, "cached_input_tokens": 90,
            "cache_write_tokens": 5, "output_tokens": 12, "reasoning_tokens": 0,
            "cost_usd": 0.25, "unpriced_calls": 1
        });
        let entry = |key: &str, value: Value| {
            let mut entry = totals.clone();
            entry[key] = value;
            entry
        };
        let usage_json = json!({
            "run_id": "run-1",
            "total": totals,
            "models": [entry("model", json!("anthropic/claude"))],
            "runs": [entry("run_id", json!("run-1"))],
            "remote_children": 0
        });
        let trace_json = json!({
            "run_id": "run-1",
            "through_seq": 4,
            "spans": [{
                "trace_id": "0011",
                "span_id": "2233",
                "parent_span_id": null,
                "run_id": "run-1",
                "node_instance_id": null,
                "call_id": null,
                "attempt_id": null,
                "kind": "run",
                "start": "now",
                "end": "now",
                "status": "completed",
                "usage": null
            }]
        });
        let agent_cfg = AgentConfig {
            model_ref: ModelRef {
                id: "openai".into(),
                version: "1".into(),
            },
            instructions: "Be concise.".into(),
            tool_refs: Vec::new(),
            delegates: Vec::new(),
            max_steps: 4,
            model_settings: ModelSettings::default(),
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: Vec::new(),
            output_processors: Vec::new(),
        };
        let draft_json = json!({
            "id": "custom-agent",
            "revision": 1,
            "config": agent_cfg,
            "updated_at": "now"
        });

        let (client, server) = fake(
            vec![
                (200, json!({"runs": [run_json("suspended")]})),
                (200, json!({"approvals": [approval_json]})),
                (202, signal_json.clone()),
                (200, json!({"signals": [signal_json]})),
                (200, child_json),
                (200, json!({"datasets": [dataset_json.clone()]})),
                (201, dataset_json.clone()),
                (200, dataset_json),
                (200, json!({"experiments": [exp_json.clone()]})),
                (202, exp_json.clone()),
                (200, exp_json.clone()),
                (200, exp_json.clone()),
                (200, exp_json),
                (
                    200,
                    json!({"cases": [{"case_id": "c1", "baseline": null, "candidate": null}]}),
                ),
                (200, json!({"scores": [{"scorer_id": "s1", "value": 1.0}]})),
                (
                    200,
                    json!({"scorer_id": "s1", "value": 0.5, "reason": "partial"}),
                ),
                (
                    200,
                    json!({"scorer_id": "exact", "value": 1.0, "reason": "match"}),
                ),
                (200, json!({"nodes": [node_json]})),
                (200, trace_json),
                (200, usage_json),
                (200, json!({"exported": 3, "skipped_open": 0})),
                (200, json!({"draft": draft_json.clone()})),
                (200, draft_json),
                (
                    200,
                    json!({"kind": "agent", "id": "custom-agent", "version": "cfg-1"}),
                ),
                (200, run_json("running")),
            ],
            "",
        )
        .await;

        assert_eq!(client.suspended_runs().await.unwrap().len(), 1);
        assert_eq!(client.run_approvals("run-1").await.unwrap().len(), 1);
        let sig = client
            .submit_signal(
                "run-1",
                SignalRequest {
                    signal_id: "sig-1".into(),
                    name: "ready".into(),
                    payload: json!({"ok": true}),
                },
            )
            .await
            .unwrap();
        assert_eq!(sig.status, "consumed");
        assert_eq!(client.signals("run-1").await.unwrap().len(), 1);
        client
            .child_approve_with_reason(
                "run-1",
                "chi-1",
                "apv-1",
                "cmd-reason",
                false,
                Some("use read-only command"),
            )
            .await
            .unwrap();

        assert_eq!(client.datasets().await.unwrap().len(), 1);
        let ds_items = vec![DatasetItem {
            id: "c1".into(),
            input: json!("q"),
            expected: json!("a"),
        }];
        let saved_ds = client.save_dataset_version("ds-1", ds_items).await.unwrap();
        assert_eq!(saved_ds.reference.version, 1);
        let fetched_ds = client.dataset_version("ds-1", 1).await.unwrap();
        assert_eq!(fetched_ds.items.len(), 1);

        assert_eq!(client.experiments().await.unwrap().len(), 1);
        let started_exp = client.start_experiment(exp_spec).await.unwrap();
        assert_eq!(started_exp.id, "exp-1");
        assert_eq!(client.experiment("exp-1").await.unwrap().id, "exp-1");
        let canceled_exp = client.cancel_experiment("exp-1").await.unwrap();
        assert_eq!(canceled_exp.id, "exp-1");
        let resumed_exp = client.resume_experiment("exp-1").await.unwrap();
        assert_eq!(resumed_exp.id, "exp-1");
        let compared = client.compare_experiments("exp-1", "exp-2").await.unwrap();
        assert_eq!(compared.len(), 1);

        assert_eq!(client.run_scores("run-1").await.unwrap().len(), 1);
        let online = client
            .score_run("run-1", json!({"scorer_id": "s1"}))
            .await
            .unwrap();
        assert_eq!(online.value, Some(0.5));
        let exact = client
            .score_exact("run-1", json!("expected"))
            .await
            .unwrap();
        assert_eq!(exact.value, 1.0);
        assert_eq!(client.nodes("run-1").await.unwrap()[0].id, "nod-1");
        assert_eq!(client.trace("run-1").await.unwrap().spans.len(), 1);
        let usage = client.run_usage("run-1").await.unwrap();
        assert_eq!(usage.total.cost_usd, Some(0.25));
        assert_eq!(usage.models[0].model.as_deref(), Some("anthropic/claude"));
        assert_eq!(usage.models[0].totals.cached_input_tokens, 90);
        assert_eq!(usage.runs[0].totals, usage.total);
        let report = client
            .export_trace("run-1", Some("http://127.0.0.1:4318"))
            .await
            .unwrap();
        assert_eq!(report.exported, 3);

        let draft = client.agent_draft("custom-agent").await.unwrap().unwrap();
        assert_eq!(draft.revision, 1);
        let saved_draft = client
            .save_agent_draft("custom-agent", 0, agent_cfg)
            .await
            .unwrap();
        assert_eq!(saved_draft.id, "custom-agent");
        let published = client
            .publish_agent_config("custom-agent", 1)
            .await
            .unwrap();
        assert_eq!(published.version, "cfg-1");
        let preview = client
            .preview_agent(
                "custom-agent",
                AgentPreviewRequest {
                    request_id: "prev-1".into(),
                    expected_revision: 1,
                    input: "hello".into(),
                    request_context: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(preview.id, "run-1");

        let requests = server.await.unwrap();
        assert_eq!(requests[0].path, "GET /v1/runs/suspended HTTP/1.1");
        let expected_sig_path = "POST /v1/runs/run-1/ruza-signals HTTP/1.1";
        assert_eq!(requests[2].path, expected_sig_path);
        let expected_child_body =
            json!({"command_id":"cmd-reason","approved":false,"reason":"use read-only command"});
        assert_eq!(requests[4].body, expected_child_body);
        let expected_cmp = "GET /v1/experiments/compare?baseline=exp-1&candidate=exp-2 HTTP/1.1";
        assert_eq!(requests[13].path, expected_cmp);
        let expected_exact = json!({"scorer_id":"exact","expected":"expected"});
        assert_eq!(requests[16].body, expected_exact);
        let expected_export = json!({"endpoint":"http://127.0.0.1:4318"});
        assert_eq!(requests[20].body, expected_export);
        let expected_draft = "PUT /v1/config/agents/custom-agent/draft HTTP/1.1";
        assert_eq!(requests[22].path, expected_draft);
        let expected_preview = "POST /v1/config/agents/custom-agent/preview HTTP/1.1";
        assert_eq!(requests[24].path, expected_preview);
    }
}
