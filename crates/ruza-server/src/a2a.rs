//! Agent2Agent (A2A) 1.0 endpoint: agents built with other frameworks give tasks to yours.
//!
//! A task is a run and a context is a thread, so tasks survive restarts and stay visible to the
//! host under `/v1`. Each client has its own token and sees only the tasks it created. A tool call
//! that needs approval is decided by the host, never by the client: the task reports
//! `TASK_STATE_AUTH_REQUIRED` until then.

use std::{collections::VecDeque, convert::Infallible, time::Duration};

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event as SseEvent, KeepAlive, Sse},
    },
};
use ruza::{
    BudgetSpec, CallId, Error, EventKind, Run, RunFilter, RunId, RunStatus, StartRun,
    SuspensionReason, Target, TargetKind, ThreadId,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{AppState, constant_time_eq, valid_hook_id};

const VERSION: &str = "1.0";
const OUTPUT: &str = "output";

/// Which agents the server offers to A2A clients at `/a2a/{agent}`, and to whom.
#[derive(Clone)]
pub struct A2aConfig {
    pub(crate) public_url: String,
    pub(crate) agents: Vec<A2aAgent>,
    pub(crate) clients: Vec<(String, String)>,
}

impl A2aConfig {
    /// `public_url` is how clients reach this server, such as `https://agents.example.com`.
    pub fn new(public_url: impl Into<String>) -> Self {
        Self {
            public_url: public_url.into().trim_end_matches('/').to_owned(),
            agents: Vec::new(),
            clients: Vec::new(),
        }
    }

    /// Offers an agent. The card of the first one is also at `/.well-known/agent-card.json`.
    pub fn with_agent(mut self, agent: A2aAgent) -> Self {
        self.agents.push(agent);
        self
    }

    /// Lets a client in with its own bearer token. Its contexts are threads of the resource
    /// `a2a:<name>`. Without clients, only a server that needs no access token answers.
    pub fn with_client(mut self, name: impl Into<String>, token: impl Into<String>) -> Self {
        self.clients.push((name.into(), token.into()));
        self
    }

    pub(crate) fn validate(&self, needs_clients: bool) -> ruza::Result<()> {
        let invalid = |message: &str| Err(Error::Invalid(message.into()));
        let url = self.public_url.parse::<axum::http::Uri>();
        if !url.is_ok_and(|url| {
            matches!(url.scheme_str(), Some("http" | "https")) && url.query().is_none()
        }) {
            return invalid("the public URL for A2A must be an http or https URL");
        }
        if self.agents.is_empty() {
            return invalid("A2A needs at least one agent");
        }
        for (index, agent) in self.agents.iter().enumerate() {
            if !valid_hook_id(&agent.id)
                || agent.version.trim().is_empty()
                || self.agents[..index].iter().any(|a| a.id == agent.id)
            {
                return invalid(
                    "A2A agents need an exact version and unique IDs of letters, digits, `-`, `_` and `.`",
                );
            }
        }
        if needs_clients && self.clients.is_empty() {
            return invalid("A2A needs its own clients on a server with an access token");
        }
        for (index, (name, token)) in self.clients.iter().enumerate() {
            if !valid_hook_id(name)
                || token.is_empty()
                || !token.bytes().all(|byte| byte.is_ascii_graphic())
                || self.clients[..index]
                    .iter()
                    .any(|(n, t)| n == name || t == token)
            {
                return invalid("A2A clients need unique names and tokens");
            }
        }
        Ok(())
    }

    /// The client that sent a request, or `None` when it may not come in.
    pub(crate) fn client(&self, headers: &HeaderMap) -> Option<A2aClient> {
        if self.clients.is_empty() {
            return Some(A2aClient("local".into()));
        }
        let token = headers
            .get(header::AUTHORIZATION)?
            .to_str()
            .ok()?
            .strip_prefix("Bearer ")?;
        // Compares with every token, so timing does not tell which client came close.
        let mut found = None;
        for (name, expected) in &self.clients {
            if constant_time_eq(token.as_bytes(), expected.as_bytes()) {
                found = Some(A2aClient(name.clone()));
            }
        }
        found
    }

    fn agent(&self, id: &str) -> Option<&A2aAgent> {
        self.agents.iter().find(|agent| agent.id == id)
    }
}

#[derive(Clone)]
pub(crate) struct A2aClient(String);

impl A2aClient {
    fn resource(&self) -> String {
        format!("a2a:{}", self.0)
    }
}

/// An agent offered over A2A and what its card says about it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct A2aAgent {
    pub id: String,
    pub version: String,
    /// Shown to clients; the ID when absent.
    #[serde(default)]
    pub name: Option<String>,
    pub description: String,
    /// What the agent is good at. When empty, the card lists the agent itself as the one skill.
    #[serde(default)]
    pub skills: Vec<A2aSkill>,
    /// Image types the agent's model accepts, such as `image/png`. Text and JSON always work.
    #[serde(default)]
    pub image_types: Vec<String>,
    /// Limits of each task.
    #[serde(default)]
    pub budget: BudgetSpec,
}

impl A2aAgent {
    pub fn new(
        id: impl Into<String>,
        version: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            version: version.into(),
            name: None,
            description: description.into(),
            skills: Vec::new(),
            image_types: Vec::new(),
            budget: BudgetSpec::default(),
        }
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn with_skill(mut self, skill: A2aSkill) -> Self {
        self.skills.push(skill);
        self
    }

    pub fn with_image_types<S: Into<String>>(mut self, types: impl IntoIterator<Item = S>) -> Self {
        self.image_types = types.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_budget(mut self, budget: BudgetSpec) -> Self {
        self.budget = budget;
        self
    }
}

/// One ability listed on an agent's card.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct A2aSkill {
    pub id: String,
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
    /// Example requests.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<String>,
}

/// SHA-256 of a value as JSON; request IDs are stored in this form, so it must not change.
fn digest(value: &Value) -> String {
    let digest = Sha256::digest(value.to_string());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn card(config: &A2aConfig, agent: &A2aAgent) -> Value {
    let name = agent.name.as_ref().unwrap_or(&agent.id);
    let itself = [A2aSkill {
        id: agent.id.clone(),
        name: name.clone(),
        description: agent.description.clone(),
        tags: vec!["agent".into()],
        examples: Vec::new(),
    }];
    let skills = if agent.skills.is_empty() {
        &itself[..]
    } else {
        &agent.skills
    };
    let mut input_modes = vec!["text/plain", "application/json"];
    input_modes.extend(agent.image_types.iter().map(String::as_str));
    let mut card = json!({
        "name": name,
        "description": agent.description,
        "version": agent.version,
        "supportedInterfaces": [{
            "url": format!("{}/a2a/{}", config.public_url, agent.id),
            "protocolBinding": "JSONRPC",
            "protocolVersion": VERSION,
        }],
        "capabilities": {
            "streaming": true, "pushNotifications": false, "extendedAgentCard": false,
        },
        "defaultInputModes": input_modes,
        "defaultOutputModes": ["text/plain", "application/json"],
        "skills": skills,
    });
    if !config.clients.is_empty() {
        card["securitySchemes"] =
            json!({"bearer": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}});
        card["securityRequirements"] = json!([{"schemes": {"bearer": {"list": []}}}]);
    }
    card
}

pub(crate) async fn first_card(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let agent = state.a2a.as_ref().and_then(|config| config.agents.first());
    card_response(&state, agent, &headers)
}

pub(crate) async fn agent_card(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let agent = state.a2a.as_ref().and_then(|config| config.agent(&id));
    card_response(&state, agent, &headers)
}

fn card_response(state: &AppState, agent: Option<&A2aAgent>, headers: &HeaderMap) -> Response {
    let (Some(config), Some(agent)) = (&state.a2a, agent) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let card = card(config, agent);
    let etag = format!("\"{}\"", digest(&card));
    let caching = [
        (header::CACHE_CONTROL, "public, max-age=300".to_owned()),
        (header::ETAG, etag.clone()),
    ];
    let known = headers.get(header::IF_NONE_MATCH);
    if known.is_some_and(|value| value.as_bytes() == etag.as_bytes()) {
        return (StatusCode::NOT_MODIFIED, caching).into_response();
    }
    (caching, Json(card)).into_response()
}

/// A JSON-RPC error; `reason` is set for the errors that A2A defines.
struct RpcError {
    code: i32,
    reason: Option<&'static str>,
    message: String,
}

impl RpcError {
    fn a2a(code: i32, reason: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            reason: Some(reason),
            message: message.into(),
        }
    }
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: -32602,
            reason: None,
            message: message.into(),
        }
    }
    fn task_not_found() -> Self {
        Self::a2a(-32001, "TASK_NOT_FOUND", "the task does not exist")
    }
    fn unsupported(message: impl Into<String>) -> Self {
        Self::a2a(-32004, "UNSUPPORTED_OPERATION", message)
    }
    fn content_type(message: impl Into<String>) -> Self {
        Self::a2a(-32005, "CONTENT_TYPE_NOT_SUPPORTED", message)
    }

    fn body(&self) -> Value {
        let mut error = json!({"code": self.code, "message": self.message});
        if let Some(reason) = self.reason {
            error["data"] = json!([{
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
            }]);
        }
        error
    }
}

impl From<Error> for RpcError {
    fn from(error: Error) -> Self {
        match error {
            Error::Invalid(message) => Self::invalid(message),
            Error::Conflict(message) => Self::unsupported(message),
            Error::ProcessorAbort { .. } => Self::invalid("the agent declined this message"),
            // Clients are outsiders, so details stay in the host's log.
            error => {
                tracing::warn!(target: "ruza_server", %error, "A2A request failed");
                Self {
                    code: -32603,
                    reason: None,
                    message: "internal error".into(),
                }
            }
        }
    }
}

type RpcResult<T> = Result<T, RpcError>;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
enum TaskState {
    #[serde(rename = "TASK_STATE_UNSPECIFIED")]
    Unspecified,
    #[serde(rename = "TASK_STATE_SUBMITTED")]
    Submitted,
    #[serde(rename = "TASK_STATE_WORKING")]
    Working,
    #[serde(rename = "TASK_STATE_COMPLETED")]
    Completed,
    #[serde(rename = "TASK_STATE_FAILED")]
    Failed,
    #[serde(rename = "TASK_STATE_CANCELED")]
    Canceled,
    #[serde(rename = "TASK_STATE_INPUT_REQUIRED")]
    InputRequired,
    #[serde(rename = "TASK_STATE_REJECTED")]
    Rejected,
    #[serde(rename = "TASK_STATE_AUTH_REQUIRED")]
    AuthRequired,
}
use TaskState::*;

impl TaskState {
    fn of(run: &Run) -> Self {
        match run.status {
            RunStatus::Waiting => Submitted,
            RunStatus::Success => Completed,
            RunStatus::Failed => Failed,
            RunStatus::Canceled => Canceled,
            RunStatus::Tripwire => Rejected,
            RunStatus::OutcomeUnknown => AuthRequired,
            RunStatus::Suspended if question(run).is_some() => InputRequired,
            RunStatus::Suspended if !run.pending_approvals.is_empty() => AuthRequired,
            _ => Working,
        }
    }
    /// The run states that a task state covers.
    fn runs(self) -> Vec<RunStatus> {
        match self {
            Unspecified => vec![],
            Submitted => vec![RunStatus::Waiting],
            Working => vec![RunStatus::Running, RunStatus::Suspended],
            Completed => vec![RunStatus::Success],
            Failed => vec![RunStatus::Failed],
            Canceled => vec![RunStatus::Canceled],
            Rejected => vec![RunStatus::Tripwire],
            InputRequired => vec![RunStatus::Suspended],
            AuthRequired => vec![RunStatus::Suspended, RunStatus::OutcomeUnknown],
        }
    }
    fn is_final(self) -> bool {
        matches!(self, Completed | Failed | Canceled | Rejected)
    }
    fn is_moving(self) -> bool {
        matches!(self, Submitted | Working)
    }
}

/// The first tool call that waits for an answer: its ID, what it asks and the answer's schema.
fn question(run: &Run) -> Option<(&CallId, &str, &Value)> {
    let payload = run.suspend_payload.as_ref()?;
    payload.suspensions.iter().find_map(|s| match &s.reason {
        SuspensionReason::ToolInput {
            call_id,
            prompt,
            resume_schema,
            ..
        } => Some((call_id, prompt.as_str(), resume_schema)),
        _ => None,
    })
}

fn timestamp(time: &str) -> String {
    match chrono::DateTime::parse_from_rfc3339(time) {
        Ok(time) => time
            .to_utc()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        Err(_) => time.to_owned(),
    }
}

fn status(run: &Run) -> Value {
    let state = TaskState::of(run);
    let parts = match state {
        InputRequired => question(run).map(
            |(_, prompt, schema)| json!([{"text": prompt}, {"data": {"answerSchema": schema}}]),
        ),
        AuthRequired if run.status == RunStatus::OutcomeUnknown => Some(json!([{"text":
            "The outcome of an action is unknown; the operator of this agent must check it."}])),
        AuthRequired => Some(json!([{"text":
            "The operator of this agent must approve an action before the task goes on."}])),
        Rejected => Some(json!([{"text": "The agent declined this task."}])),
        Failed => run
            .error
            .as_ref()
            .map(|error| json!([{"text": format!("The task failed: {}.", error.code.as_str())}])),
        _ => None,
    };
    let mut status = json!({"state": state, "timestamp": timestamp(&run.updated_at)});
    if let Some(parts) = parts {
        status["message"] = json!({
            "messageId": format!("{}:{}", run.id, run.last_seq),
            "contextId": run.thread_id,
            "taskId": run.id,
            "role": "ROLE_AGENT",
            "parts": parts,
        });
    }
    status
}

fn artifact(part: Value) -> Value {
    json!({"artifactId": OUTPUT, "parts": [part]})
}

fn output(run: &Run) -> Option<Value> {
    match run.completed_output()? {
        Value::Null => None,
        Value::String(text) => Some(artifact(json!({"text": text}))),
        data => Some(artifact(
            json!({"data": data, "mediaType": "application/json"}),
        )),
    }
}

fn task(run: &Run) -> Value {
    let mut task = json!({"id": run.id, "contextId": run.thread_id, "status": status(run)});
    if let Some(artifact) = output(run) {
        task["artifacts"] = json!([artifact]);
    }
    task
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendParams {
    message: InMessage,
    configuration: Option<Configuration>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InMessage {
    message_id: String,
    context_id: Option<String>,
    task_id: Option<String>,
    role: String,
    parts: Vec<InPart>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InPart {
    text: Option<String>,
    raw: Option<String>,
    url: Option<String>,
    data: Option<Value>,
    media_type: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Configuration {
    return_immediately: Option<bool>,
    task_push_notification_config: Option<Value>,
}

#[derive(Deserialize)]
struct TaskParams {
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListParams {
    context_id: Option<String>,
    status: Option<TaskState>,
    page_size: Option<i64>,
    page_token: Option<String>,
    status_timestamp_after: Option<String>,
    include_artifacts: Option<bool>,
}

fn params<T: DeserializeOwned>(params: Value) -> RpcResult<T> {
    // A call without parameters may leave them out.
    let params = if params.is_null() { json!({}) } else { params };
    serde_json::from_value(params)
        .map_err(|error| RpcError::invalid(format!("invalid parameters: {error}")))
}

#[derive(Deserialize)]
pub(crate) struct VersionQuery {
    #[serde(rename = "A2A-Version")]
    version: Option<String>,
}

fn check_version(headers: &HeaderMap, query: &VersionQuery) -> RpcResult<()> {
    let version = headers
        .get("a2a-version")
        .and_then(|value| value.to_str().ok())
        .or(query.version.as_deref())
        .unwrap_or_default()
        .trim();
    // The patch number never matters, and a missing version means 0.3.
    if version == VERSION || version.starts_with("1.0.") {
        return Ok(());
    }
    Err(RpcError::a2a(
        -32009,
        "VERSION_NOT_SUPPORTED",
        "this agent speaks A2A 1.0; send the header `A2A-Version: 1.0`",
    ))
}

pub(crate) async fn rpc(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<VersionQuery>,
    Extension(client): Extension<A2aClient>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let config = state.a2a.clone();
    let Some(agent) = config.as_ref().and_then(|config| config.agent(&id)) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (rpc_id, result) = match serde_json::from_slice::<Value>(&body) {
        Err(_) => (
            Value::Null,
            Err(RpcError {
                code: -32700,
                reason: None,
                message: "invalid JSON payload".into(),
            }),
        ),
        // Anything but an object, such as a batch, falls through to the error for a bad call.
        Ok(request) => {
            let mut request = if request.is_object() {
                request
            } else {
                json!({})
            };
            let rpc_id = request["id"].take();
            let known_id = rpc_id.is_string() || rpc_id.is_number();
            let result = match request["method"].as_str().map(str::to_owned) {
                Some(method) if known_id && request["jsonrpc"] == "2.0" => {
                    let call = Call {
                        state: &state,
                        agent,
                        client: &client,
                        rpc_id: &rpc_id,
                    };
                    match check_version(&headers, &query) {
                        Ok(()) => call.dispatch(&method, request["params"].take()).await,
                        Err(error) => Err(error),
                    }
                }
                _ => Err(RpcError {
                    code: -32600,
                    reason: None,
                    message: "the request is not a JSON-RPC 2.0 call".into(),
                }),
            };
            (if known_id { rpc_id } else { Value::Null }, result)
        }
    };
    match result {
        Ok(Reply::Stream(response)) => response,
        Ok(Reply::Result(result)) => {
            Json(json!({"jsonrpc": "2.0", "id": rpc_id, "result": result})).into_response()
        }
        Err(error) => {
            Json(json!({"jsonrpc": "2.0", "id": rpc_id, "error": error.body()})).into_response()
        }
    }
}

enum Reply {
    Result(Value),
    Stream(Response),
}

struct Call<'a> {
    state: &'a AppState,
    agent: &'a A2aAgent,
    client: &'a A2aClient,
    rpc_id: &'a Value,
}

impl Call<'_> {
    async fn dispatch(&self, method: &str, input: Value) -> RpcResult<Reply> {
        let result = match method {
            "SendMessage" => {
                let input: SendParams = params(input)?;
                let configuration = input.configuration.as_ref();
                let wait = !configuration.is_some_and(|c| c.return_immediately == Some(true));
                let run = self.send(input).await?;
                let run = if wait { self.settled(run).await? } else { run };
                json!({"task": task(&run)})
            }
            "SendStreamingMessage" => {
                let run = self.send(params(input)?).await?;
                return Ok(Reply::Stream(self.stream(run)));
            }
            "GetTask" => task(&self.task(params(input)?).await?),
            "ListTasks" => self.list(params(input)?).await?,
            "CancelTask" => {
                let run = self.task(params(input)?).await?;
                if TaskState::of(&run).is_final() {
                    return Err(RpcError::a2a(
                        -32002,
                        "TASK_NOT_CANCELABLE",
                        "the task has already ended",
                    ));
                }
                let run = self.state.runtime.cancel(&run.id).await?;
                // Work in flight needs a moment to stop; after that the client can poll.
                match tokio::time::timeout(Duration::from_secs(5), self.settled(run.clone())).await
                {
                    Ok(run) => task(&run?),
                    Err(_) => task(&run),
                }
            }
            "SubscribeToTask" => {
                let run = self.task(params(input)?).await?;
                if TaskState::of(&run).is_final() {
                    return Err(RpcError::unsupported("the task has already ended"));
                }
                return Ok(Reply::Stream(self.stream(run)));
            }
            "CreateTaskPushNotificationConfig"
            | "GetTaskPushNotificationConfig"
            | "ListTaskPushNotificationConfigs"
            | "DeleteTaskPushNotificationConfig" => return Err(no_push()),
            "GetExtendedAgentCard" => {
                return Err(RpcError::unsupported("there is no extended agent card"));
            }
            _ => {
                return Err(RpcError {
                    code: -32601,
                    reason: None,
                    message: "method not found".into(),
                });
            }
        };
        Ok(Reply::Result(result))
    }

    /// A task of this client and agent; anything else does not exist as far as it can tell.
    async fn task(&self, TaskParams { id }: TaskParams) -> RpcResult<Run> {
        let runtime = &self.state.runtime;
        let run = match runtime.get_run(&RunId::from(id)).await {
            Err(Error::NotFound(_)) => return Err(RpcError::task_not_found()),
            run => run?,
        };
        let thread = runtime.get_thread(&run.thread_id).await?;
        if thread.resource_id != self.client.resource()
            || run.target.kind != TargetKind::Agent
            || run.target.id != self.agent.id
        {
            return Err(RpcError::task_not_found());
        }
        Ok(run)
    }

    async fn send(&self, input: SendParams) -> RpcResult<Run> {
        let message = input.message;
        if !(1..=256).contains(&message.message_id.len()) {
            return Err(RpcError::invalid(
                "message.messageId must be 1 to 256 bytes",
            ));
        }
        if message.role != "ROLE_USER" {
            return Err(RpcError::invalid("message.role must be ROLE_USER"));
        }
        if message.parts.is_empty() {
            return Err(RpcError::invalid("message.parts must not be empty"));
        }
        if input
            .configuration
            .is_some_and(|c| c.task_push_notification_config.is_some())
        {
            return Err(no_push());
        }
        let context = message.context_id.filter(|id| !id.is_empty());
        if let Some(id) = message.task_id.filter(|id| !id.is_empty()) {
            let run = self.task(TaskParams { id }).await?;
            if context.is_some_and(|id| run.thread_id != id) {
                return Err(RpcError::invalid(
                    "message.contextId is not the context of the task",
                ));
            }
            return self.answer(run, message.parts, &message.message_id).await;
        }
        let prompt = prompt(self.agent, message.parts)?;
        let runtime = &self.state.runtime;
        // Sending the same message again returns its task instead of doing the work twice.
        let same = json!([
            self.client.0,
            self.agent.id,
            message.message_id,
            context,
            prompt
        ]);
        let request_id = format!("a2a:{}", digest(&same));
        if let Some(run) = runtime.find_run(&request_id).await? {
            return Ok(run);
        }
        let owner = self.client.resource();
        let thread = match context {
            None => runtime.create_thread(None, Some(owner)).await?.id,
            Some(id) => match runtime.get_thread(&id.into()).await {
                Ok(thread) if thread.resource_id == owner => thread.id,
                Ok(_) | Err(Error::NotFound(_)) => {
                    return Err(RpcError::invalid(
                        "message.contextId does not exist; leave it out to start a new context",
                    ));
                }
                Err(error) => return Err(error.into()),
            },
        };
        let target =
            Target::new(TargetKind::Agent, &self.agent.id).with_version(&self.agent.version);
        let start = StartRun::new(&request_id, thread, target, prompt).with_request_context(
            json!({"a2a": {"client": self.client.0, "message_id": message.message_id}}),
        );
        let started = runtime
            .start_with_budget(start, self.agent.budget.clone())
            .await;
        match started {
            Err(Error::ThreadBusy) => Err(RpcError::unsupported(
                "another task of this context has not ended yet",
            )),
            // The same message may have arrived twice at once, and the other one was faster.
            Err(Error::Conflict(message)) => match runtime.find_run(&request_id).await? {
                Some(run) => Ok(run),
                None => Err(RpcError::unsupported(message)),
            },
            run => Ok(run?),
        }
    }

    /// Passes a message on to the tool call that asked for it.
    async fn answer(&self, run: Run, parts: Vec<InPart>, message_id: &str) -> RpcResult<Run> {
        if TaskState::of(&run).is_final() {
            return Err(RpcError::unsupported(
                "the task has already ended; send the message without taskId to start another",
            ));
        }
        let Some((call_id, ..)) = question(&run) else {
            return Err(RpcError::unsupported("the task is not waiting for input"));
        };
        let answer = match <[InPart; 1]>::try_from(parts) {
            Ok(
                [
                    InPart {
                        data: Some(data), ..
                    },
                ],
            ) => data,
            Ok(part) => text(part.into())?,
            Err(parts) => text(parts)?,
        };
        let runtime = &self.state.runtime;
        Ok(runtime
            .resume_tool_call(&run.id, call_id, message_id, answer)
            .await?)
    }

    async fn list(&self, input: ListParams) -> RpcResult<Value> {
        let page_size = input.page_size.filter(|size| *size != 0).unwrap_or(50);
        if !(1..=100).contains(&page_size) {
            return Err(RpcError::invalid("pageSize must be 1 to 100"));
        }
        let state = input.status.filter(|state| *state != Unspecified);
        let filter = RunFilter {
            resource_id: Some(self.client.resource()),
            thread_id: input.context_id.filter(|id| !id.is_empty()).map(Into::into),
            target: Some(Target::new(TargetKind::Agent, &self.agent.id)),
            statuses: state.map(TaskState::runs).unwrap_or_default(),
            updated_since: input.status_timestamp_after,
        };
        let token = input.page_token.filter(|token| !token.is_empty());
        let runtime = &self.state.runtime;
        // A suspended run is one of three task states, told apart only by what it waits for.
        let shared = filter.statuses.contains(&RunStatus::Suspended);
        let (runs, total, next) = if shared {
            let (mut runs, mut cursor) = (Vec::new(), None);
            loop {
                let page = runtime.run_page(&filter, 200, cursor.as_deref()).await?;
                runs.extend(
                    page.runs
                        .into_iter()
                        .filter(|r| Some(TaskState::of(r)) == state),
                );
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            let total = runs.len() as u64;
            let start = match &token {
                Some(token) => runs
                    .iter()
                    .position(|run| run.id == token.as_str())
                    .map(|index| index + 1)
                    .ok_or_else(|| RpcError::invalid("invalid pageToken"))?,
                None => 0,
            };
            let more = runs.len() - start > page_size as usize;
            let runs: Vec<_> = runs
                .into_iter()
                .skip(start)
                .take(page_size as usize)
                .collect();
            let next = runs.last().filter(|_| more).map(|run| run.id.to_string());
            (runs, total, next)
        } else {
            let page = runtime
                .run_page(&filter, page_size as u32, token.as_deref())
                .await?;
            (page.runs, page.total, page.next_cursor)
        };
        let tasks: Vec<_> = runs
            .iter()
            .map(|run| {
                let mut task = task(run);
                if input.include_artifacts != Some(true) {
                    task.as_object_mut().map(|task| task.remove("artifacts"));
                }
                task
            })
            .collect();
        Ok(json!({
            "tasks": tasks,
            "nextPageToken": next.unwrap_or_default(),
            "pageSize": page_size,
            "totalSize": total,
        }))
    }

    /// Waits until the task ends or cannot go on by itself.
    async fn settled(&self, mut run: Run) -> RpcResult<Run> {
        let runtime = &self.state.runtime;
        let mut watch = runtime.watch_run(&run.id);
        loop {
            run = runtime.get_run(&run.id).await?;
            if !TaskState::of(&run).is_moving() {
                return Ok(run);
            }
            tokio::select! {
                _ = self.state.shutdown.cancelled() => return Err(Error::ShuttingDown.into()),
                _ = watch.changed() => {},
                // Heals a lost notification.
                _ = tokio::time::sleep(Duration::from_secs(15)) => {},
            }
        }
    }

    fn stream(&self, run: Run) -> Response {
        let feed = Feed {
            watch: self.state.runtime.watch_run(&run.id),
            state: self.state.clone(),
            rpc_id: self.rpc_id.clone(),
            run_id: run.id,
            thread_id: run.thread_id,
            cursor: 0,
            message: None,
            text: String::new(),
            reported: None,
            queue: VecDeque::new(),
        };
        let events = futures_util::stream::unfold(feed, |mut feed| async move {
            let result = feed.next().await?;
            let body = json!({"jsonrpc": "2.0", "id": feed.rpc_id, "result": result});
            let event = SseEvent::default().data(body.to_string());
            Some((Ok::<_, Infallible>(event), feed))
        });
        Sse::new(events)
            // Common HTTP clients give up after 5 seconds without data.
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(3)))
            .into_response()
    }
}

fn no_push() -> RpcError {
    RpcError::a2a(
        -32003,
        "PUSH_NOTIFICATION_NOT_SUPPORTED",
        "push notifications are not supported; stream or poll the task",
    )
}

/// The parts as text; structured data is written as JSON.
fn text(parts: Vec<InPart>) -> RpcResult<Value> {
    let texts = parts.into_iter().map(|part| match part {
        InPart {
            text: Some(text), ..
        } => Ok(text),
        InPart {
            data: Some(data), ..
        } => Ok(data.to_string()),
        InPart {
            raw: None,
            url: None,
            ..
        } => Err(RpcError::invalid("a message part is empty")),
        _ => Err(RpcError::content_type("files are not accepted here")),
    });
    Ok(Value::String(
        texts.collect::<RpcResult<Vec<_>>>()?.join("\n"),
    ))
}

fn prompt(agent: &A2aAgent, parts: Vec<InPart>) -> RpcResult<Value> {
    if parts
        .iter()
        .all(|part| part.raw.is_none() && part.url.is_none())
    {
        return text(parts);
    }
    let parts = parts.into_iter().map(|part| {
        let (key, file) = match (part.raw, part.url) {
            (Some(raw), _) => ("data", raw),
            (None, Some(url)) => ("url", url),
            (None, None) => {
                let part = InPart {
                    raw: None,
                    url: None,
                    ..part
                };
                return Ok(json!({"type": "text", "text": text(vec![part])?}));
            }
        };
        let media_type = part.media_type.unwrap_or_default();
        if !agent.image_types.contains(&media_type) {
            return Err(RpcError::content_type(format!(
                "this agent does not accept files of type `{media_type}`"
            )));
        }
        Ok(json!({"type": "image", key: file, "media_type": media_type}))
    });
    Ok(Value::Array(parts.collect::<RpcResult<_>>()?))
}

/// Turns the committed events of a run into task updates. The text of the message being written is
/// the artifact so far; a new message, or a retry of the same one, replaces it.
struct Feed {
    state: AppState,
    watch: ruza::RunWatch,
    rpc_id: Value,
    run_id: RunId,
    thread_id: ThreadId,
    cursor: u64,
    message: Option<(Value, Value)>,
    text: String,
    /// State and message sent last; `None` until the task itself was sent.
    reported: Option<(TaskState, Value)>,
    queue: VecDeque<Value>,
}

impl Feed {
    fn update(&mut self, kind: &str, mut update: Value) {
        update["taskId"] = json!(self.run_id);
        update["contextId"] = json!(self.thread_id);
        self.queue.push_back(json!({kind: update}));
    }

    async fn next(&mut self) -> Option<Value> {
        loop {
            if let Some(update) = self.queue.pop_front() {
                return Some(update);
            }
            if self
                .reported
                .as_ref()
                .is_some_and(|(state, _)| state.is_final())
            {
                return None;
            }
            if let Err(error) = self.read().await {
                tracing::warn!(target: "ruza_server", %error, "A2A stream ended early");
                return None;
            }
            if self.queue.is_empty() {
                tokio::select! {
                    _ = self.state.shutdown.cancelled() => return None,
                    open = self.watch.changed() => if !open { return None; },
                    // Heals a lost notification.
                    _ = tokio::time::sleep(Duration::from_secs(15)) => {},
                }
            }
        }
    }

    async fn read(&mut self) -> ruza::Result<()> {
        let runtime = self.state.runtime.clone();
        loop {
            let page = runtime.events(&self.run_id, self.cursor, 200).await?;
            for event in page.events {
                self.cursor = event.seq;
                if event.kind() != Some(EventKind::TextDelta) {
                    continue;
                }
                let delta = event.payload["text"].as_str().unwrap_or_default();
                let message = (
                    event.payload["id"].clone(),
                    event.payload["attempt_id"].clone(),
                );
                let append = self.message.as_ref() == Some(&message);
                if !append {
                    self.message = Some(message);
                    self.text.clear();
                }
                self.text.push_str(delta);
                if self.reported.is_some() {
                    let part = artifact(json!({"text": delta}));
                    self.update(
                        "artifactUpdate",
                        json!({"artifact": part, "append": append}),
                    );
                }
            }
            if !page.has_more {
                break;
            }
        }
        let run = runtime.get_run(&self.run_id).await?;
        let state = TaskState::of(&run);
        let status = status(&run);
        // Two questions in a row are two updates even if the state in between was not seen.
        let current = (state, status["message"]["parts"].clone());
        if self.reported.is_none() {
            let mut task = task(&run);
            if !state.is_final() && !self.text.is_empty() {
                task["artifacts"] = json!([artifact(json!({"text": self.text}))]);
            }
            self.queue.push_back(json!({"task": task}));
        } else if self.reported.as_ref() != Some(&current) {
            // The deltas already add up to the output, unless a processor rewrote it.
            if let Some(output) = output(&run)
                && output["parts"][0]["text"] != self.text.as_str()
            {
                self.update(
                    "artifactUpdate",
                    json!({"artifact": output, "append": false, "lastChunk": true}),
                );
            }
            self.update("statusUpdate", json!({"status": status}));
        }
        self.reported = Some(current);
        Ok(())
    }
}
