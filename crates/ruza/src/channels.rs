//! Conversations on outside platforms, such as chat apps and ticket systems.
//!
//! A [`ChannelAdapter`] connects one account on a platform. The host passes every incoming message
//! to [`Runtime::receive_channel_message`]; the runtime keeps one thread per conversation, runs the
//! channel's target on it, and hands the reply back to the adapter.
//!
//! What survives a crash or a restart:
//!
//! - A message is accepted once: receiving the same platform message again returns the first result.
//! - The reply is recorded in the transaction that finishes the run, so a finished run always has
//!   its reply queued.
//! - Before a reply is sent it is marked as being sent. If the process stops there, or the platform
//!   does not answer, nobody can tell whether the message was posted. The delivery then becomes
//!   [`ChannelDeliveryStatus::Unknown`] and is not sent again until the host settles it with
//!   [`Runtime::resolve_channel_delivery`], unless the platform drops repeats
//!   ([`ChannelAdapter::dedupe_window`]).
//!
//! Replies go to the conversation that the message came from; the model cannot choose another one.
//! Runs that a host starts itself on the thread of a conversation are not sent to the platform.
//!
//! ```
//! use ruza::channels::{
//!     ChannelAdapter, ChannelConfig, ChannelContent, ChannelDelivery, ChannelMessage,
//!     ChannelSendFuture,
//! };
//! use ruza::{AgentDefinition, AgentModel, Registry, Runtime, ScriptedTurn, Target, TargetKind};
//! use std::sync::Arc;
//!
//! struct Printer;
//! impl ChannelAdapter for Printer {
//!     fn send<'a>(&'a self, delivery: &'a ChannelDelivery) -> ChannelSendFuture<'a> {
//!         Box::pin(async move {
//!             if let ChannelContent::Reply { output } = &delivery.content {
//!                 println!("{}: {output}", delivery.conversation);
//!             }
//!             Ok(None)
//!         })
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> ruza::Result<()> {
//! let mut registry = Registry::new();
//! registry.register_agent(AgentDefinition::new(
//!     "helper",
//!     "1",
//!     AgentModel::Scripted { turns: vec![ScriptedTurn::text("Hello!")] },
//! ))?;
//! let target = Target::new(TargetKind::Agent, "helper");
//! registry.register_channel(ChannelConfig::new("console", target), Arc::new(Printer))?;
//!
//! # let dir = tempfile::tempdir()?;
//! # let path = dir.path().join("bot.sqlite");
//! let runtime = Runtime::open(&path, registry).await?;
//! let message = ChannelMessage::new("console", "room-1", "message-1", "alice", "Hi");
//! assert!(!runtime.receive_channel_message(message.clone()).await?.duplicate);
//! assert!(runtime.receive_channel_message(message).await?.duplicate);
//! # runtime.shutdown(std::time::Duration::from_secs(5)).await
//! # }
//! ```

#[cfg(feature = "feishu")]
pub mod feishu;

use crate::{
    Approval, ApprovalStatus, Error, ErrorCode, Result, Run, RunId, RunStatus, Runtime, StartRun,
    Target, Thread, ThreadId, harness::ThreadInboxItem,
};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Row, SqliteConnection};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

pub(crate) const CHANNELS_V24_DDL: [&str; 4] = [
    // An archived thread keeps its row, so that a run still active on it can reply.
    "CREATE TABLE channel_threads(thread_id TEXT PRIMARY KEY REFERENCES threads(id),channel TEXT NOT NULL,conversation TEXT NOT NULL,current INTEGER NOT NULL CHECK(current IN (0,1)),created_at TEXT NOT NULL)",
    "CREATE UNIQUE INDEX channel_threads_current ON channel_threads(channel,conversation) WHERE current=1",
    "CREATE TABLE channel_deliveries(seq INTEGER PRIMARY KEY,id TEXT NOT NULL UNIQUE,channel TEXT NOT NULL,conversation TEXT NOT NULL,thread_id TEXT NOT NULL REFERENCES threads(id),run_id TEXT NOT NULL REFERENCES runs(id),source TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('queued','sending','sent','failed','unknown','skipped')),attempts INTEGER NOT NULL DEFAULT 0,due_ms INTEGER NOT NULL,attempted_ms INTEGER,uncertain_since_ms INTEGER,platform_message_id TEXT,error TEXT,decided_by TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(run_id,source))",
    "CREATE INDEX channel_deliveries_open ON channel_deliveries(channel,conversation,seq) WHERE status IN ('queued','sending')",
];

/// Prefix of the request IDs of runs that a channel message starts; hosts cannot use it.
pub(crate) const REQUEST_PREFIX: &str = "channel-message:";
const REPLY: &str = "reply";
const APPROVAL_PREFIX: &str = "approval:";
/// Conversations of one channel that are sent to at the same time.
const MAX_SENDING: usize = 8;
const MAX_ID_BYTES: usize = 512;
const MAX_ERROR_CHARS: usize = 1_000;
const MAX_BACKOFF_MS: i64 = 300_000;

/// Settings of one channel.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ChannelConfig {
    /// Name of the channel, unique in the workspace. Conversations belong to the name, so keep it.
    pub name: String,
    /// What a message runs. Without a version, every message uses the current one.
    pub target: Target,
    /// Sender IDs that may approve tool calls from the conversation. While it is empty, approval
    /// requests are not sent to the platform and have to be decided elsewhere.
    pub approvers: Vec<String>,
    /// How long one send may take before its outcome counts as unknown; 30 seconds by default.
    /// Shutting down waits for messages that are being sent.
    pub send_timeout: Duration,
    /// Attempts before a delivery that never reached the platform fails; 10 by default, which is
    /// about eight minutes.
    pub max_attempts: u32,
}

impl ChannelConfig {
    pub fn new(name: impl Into<String>, target: Target) -> Self {
        Self {
            name: name.into(),
            target,
            approvers: Vec::new(),
            send_timeout: Duration::from_secs(30),
            max_attempts: 10,
        }
    }
    pub fn with_approvers(mut self, senders: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.approvers = senders.into_iter().map(Into::into).collect();
        self
    }
    pub fn with_send_timeout(mut self, timeout: Duration) -> Self {
        self.send_timeout = timeout;
        self
    }
    pub fn with_max_attempts(mut self, attempts: u32) -> Self {
        self.max_attempts = attempts;
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        valid_id("channel name", &self.name)?;
        if self.send_timeout.is_zero() || self.max_attempts == 0 {
            return Err(Error::Invalid(
                "channel send timeout and attempts must be positive".into(),
            ));
        }
        Ok(())
    }
}

/// A message that arrived on a platform.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ChannelMessage {
    /// Name of a registered channel.
    pub channel: String,
    /// Where the message was written, as the adapter names it. Every distinct value has its own
    /// thread: use the chat ID for one thread per chat, or add the platform's thread ID.
    pub conversation: String,
    /// The platform's ID of the message, unique in the conversation.
    pub message_id: String,
    /// Who wrote it. The platform must have authenticated this ID: it decides who may approve.
    pub sender_id: String,
    /// Input for the target. The runtime does not add the sender to it, so in a group include the
    /// name if the agent should know who is speaking.
    pub input: Value,
    /// Owner of the thread, which shares memory with the owner's other threads. It is used when the
    /// conversation gets its thread. By default every conversation has an owner of its own.
    pub resource_id: Option<String>,
    /// JSON object that tools read. The runtime adds the key `channel` with the channel name, the
    /// conversation, the message ID and the sender ID.
    pub request_context: Value,
}

impl ChannelMessage {
    pub fn new(
        channel: impl Into<String>,
        conversation: impl Into<String>,
        message_id: impl Into<String>,
        sender_id: impl Into<String>,
        input: impl Into<Value>,
    ) -> Self {
        Self {
            channel: channel.into(),
            conversation: conversation.into(),
            message_id: message_id.into(),
            sender_id: sender_id.into(),
            input: input.into(),
            resource_id: None,
            request_context: json!({}),
        }
    }
    pub fn with_resource_id(mut self, resource_id: impl Into<String>) -> Self {
        self.resource_id = Some(resource_id.into());
        self
    }
    pub fn with_request_context(mut self, context: Value) -> Self {
        self.request_context = context;
        self
    }

    fn request_id(&self) -> String {
        let key = json!([self.channel, self.conversation, self.message_id]).to_string();
        format!("{REQUEST_PREFIX}{}", crate::digest::sha256_hex(key))
    }

    fn context(&self) -> Result<Value> {
        let mut context = self.request_context.clone();
        let object = context
            .as_object_mut()
            .filter(|object| !object.contains_key("channel"))
            .ok_or_else(|| {
                Error::Invalid(
                    "channel request context must be an object without the key `channel`".into(),
                )
            })?;
        object.insert(
            "channel".into(),
            json!({
                "name": self.channel,
                "conversation": self.conversation,
                "message_id": self.message_id,
                "sender_id": self.sender_id,
            }),
        );
        Ok(context)
    }
}

/// An accepted [`ChannelMessage`].
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ChannelReceipt {
    /// Its place in the thread's queue. Messages of one conversation run one after the other.
    pub message: ThreadInboxItem,
    /// Whether this platform message had been received before; nothing was added then.
    pub duplicate: bool,
}

/// What an adapter posts. Splitting long text and formatting are up to the adapter.
#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChannelContent {
    /// The run succeeded.
    Reply { output: Value },
    /// The run ended without a result. The error message can name internals, so only its code is
    /// given here.
    Ended {
        status: RunStatus,
        code: Option<ErrorCode>,
    },
    /// A tool call waits for one of the channel's approvers. Pass the answer, with the approval ID,
    /// to [`Runtime::decide_channel_approval`].
    Approval { approval: Approval },
}

/// Where a delivery stands.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChannelDeliveryStatus {
    /// Waits for its first or next attempt.
    Queued,
    Sending,
    Sent,
    /// It was not posted, and it will not be tried again.
    Failed,
    /// It may have been posted, and it will not be tried again.
    Unknown,
    /// It was no longer needed: an approval request that was decided before it could be sent, or
    /// one of a channel without approvers.
    Skipped,
}

impl ChannelDeliveryStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Sending => "sending",
            Self::Sent => "sent",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
            Self::Skipped => "skipped",
        }
    }
}

/// One outgoing message.
#[derive(Clone, Debug, Serialize, PartialEq)]
#[non_exhaustive]
pub struct ChannelDelivery {
    /// The same in every attempt; give it to platforms that drop repeats.
    pub id: String,
    pub channel: String,
    pub conversation: String,
    pub thread_id: ThreadId,
    pub run_id: RunId,
    /// The platform's ID of the message that is answered.
    pub reply_to: Option<String>,
    pub content: ChannelContent,
    pub status: ChannelDeliveryStatus,
    /// Attempts so far, including the current one.
    pub attempts: u32,
    /// The platform's ID of the posted message, if the adapter returned one.
    pub platform_message_id: Option<String>,
    /// Why the last attempt did not succeed.
    pub error: Option<String>,
    /// The sender who decided this approval request from the conversation.
    pub decided_by: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Why a message was not posted. The text is stored, so leave credentials out of it.
#[derive(Clone, Debug, thiserror::Error, PartialEq)]
#[non_exhaustive]
pub enum ChannelSendError {
    /// Certainly not posted, and a later attempt may work: a rate limit or a refused connection.
    #[error("{message}")]
    Retry {
        message: String,
        /// How long the platform asked to wait.
        after: Option<Duration>,
    },
    /// Certainly not posted, and trying again will not help: no such chat or no permission.
    #[error("{0}")]
    Rejected(String),
    /// Perhaps posted: the request was sent, and no clear answer came back.
    #[error("{0}")]
    Unknown(String),
}

/// The platform's ID of the posted message, if it has one.
pub type ChannelSendFuture<'a> = Pin<
    Box<dyn Future<Output = std::result::Result<Option<String>, ChannelSendError>> + Send + 'a>,
>;

/// Sends messages to one account on a platform.
pub trait ChannelAdapter: Send + Sync {
    /// Posts one message. Messages of a conversation arrive in order; different conversations are
    /// served at the same time. A panic or a timeout counts as [`ChannelSendError::Unknown`].
    fn send<'a>(&'a self, delivery: &'a ChannelDelivery) -> ChannelSendFuture<'a>;

    /// How long the platform remembers a [`ChannelDelivery::id`] and drops a second message with it.
    /// Within that time an unknown outcome is tried again. Keep the default for platforms without
    /// such a feature, or replies can be posted twice.
    fn dedupe_window(&self) -> Option<Duration> {
        None
    }
}

/// An answer to a [`ChannelContent::Approval`], given in the conversation it was sent to.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ChannelDecision {
    pub channel: String,
    pub conversation: String,
    /// Who decided, as authenticated by the platform.
    pub sender_id: String,
    pub approval_id: String,
    pub approve: bool,
    /// Reason for declining, which the model reads.
    pub reason: Option<String>,
}

impl ChannelDecision {
    pub fn new(
        channel: impl Into<String>,
        conversation: impl Into<String>,
        sender_id: impl Into<String>,
        approval_id: impl Into<String>,
        approve: bool,
    ) -> Self {
        Self {
            channel: channel.into(),
            conversation: conversation.into(),
            sender_id: sender_id.into(),
            approval_id: approval_id.into(),
            approve,
            reason: None,
        }
    }
    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }
}

/// Which deliveries [`Runtime::list_channel_deliveries`] returns.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChannelDeliveryFilter {
    pub channel: Option<String>,
    pub conversation: Option<String>,
    pub run_id: Option<RunId>,
    pub status: Option<ChannelDeliveryStatus>,
    /// From 1 to 200; 50 by default.
    pub limit: Option<u32>,
}

/// What a person found out about a delivery that failed or whose outcome is unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChannelDeliveryResolution {
    /// The message is in the conversation.
    Sent,
    /// Send it again. If it had been posted after all, it is then there twice.
    Resend,
}

#[derive(Clone)]
pub(crate) struct RegisteredChannel {
    pub(crate) config: ChannelConfig,
    pub(crate) adapter: Arc<dyn ChannelAdapter>,
}

fn valid_id(what: &str, id: &str) -> Result<()> {
    if id.trim().is_empty() || id.len() > MAX_ID_BYTES {
        return Err(Error::Invalid(format!(
            "{what} must be 1 to {MAX_ID_BYTES} bytes"
        )));
    }
    Ok(())
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// Queues the end of a run for its conversation, in the transaction that ends it.
pub(crate) async fn queue_reply_in_tx(db: &mut SqliteConnection, run: &Run) -> Result<()> {
    queue_in_tx(db, run, REPLY).await
}

/// Queues an approval request, in the transaction that asks for it.
pub(crate) async fn queue_approval_in_tx(
    db: &mut SqliteConnection,
    run: &Run,
    approval_id: &str,
) -> Result<()> {
    queue_in_tx(db, run, &format!("{APPROVAL_PREFIX}{approval_id}")).await
}

async fn queue_in_tx(db: &mut SqliteConnection, run: &Run, source: &str) -> Result<()> {
    let Some(row) =
        sqlx::query("SELECT channel,conversation FROM channel_threads WHERE thread_id=?")
            .bind(&run.thread_id)
            .fetch_optional(&mut *db)
            .await?
    else {
        return Ok(());
    };
    // The result of background work comes back as a new run on the thread; follow it to the run
    // that started the work.
    let from_channel: bool = sqlx::query_scalar(
        "WITH RECURSIVE origin(run_id,request_id) AS (SELECT id,request_id FROM runs WHERE id=?1 UNION SELECT r.id,r.request_id FROM origin o JOIN background_tasks b ON o.request_id='background-result:'||b.parent_call_id JOIN runs r ON r.id=b.parent_run_id) SELECT EXISTS(SELECT 1 FROM origin WHERE substr(request_id,1,length(?2))=?2)",
    )
    .bind(&run.id)
    .bind(REQUEST_PREFIX)
    .fetch_one(&mut *db)
    .await?;
    if !from_channel {
        return Ok(());
    }
    let now = crate::runtime::now();
    sqlx::query("INSERT INTO channel_deliveries(id,channel,conversation,thread_id,run_id,source,status,due_ms,created_at,updated_at) VALUES(?,?,?,?,?,?,'queued',?,?,?) ON CONFLICT(run_id,source) DO NOTHING")
        .bind(uuid::Uuid::now_v7().to_string())
        .bind(row.get::<String, _>(0))
        .bind(row.get::<String, _>(1))
        .bind(&run.thread_id)
        .bind(&run.id)
        .bind(source)
        .bind(now_ms())
        .bind(&now)
        .bind(&now)
        .execute(&mut *db)
        .await?;
    Ok(())
}

/// Records who decided, in the transaction of the decision.
pub(crate) async fn record_decision_in_tx(
    db: &mut SqliteConnection,
    approval_id: &str,
    sender_id: &str,
) -> Result<()> {
    sqlx::query("UPDATE channel_deliveries SET decided_by=?,updated_at=? WHERE source=?")
        .bind(sender_id)
        .bind(crate::runtime::now())
        .bind(format!("{APPROVAL_PREFIX}{approval_id}"))
        .execute(&mut *db)
        .await?;
    Ok(())
}

const DELIVERY_SELECT: &str = "SELECT d.*,json_extract(r.request,'$.request_context.channel.message_id') AS reply_to,r.data AS run_data,a.data AS approval_data FROM channel_deliveries d JOIN runs r ON r.id=d.run_id LEFT JOIN approvals a ON 'approval:'||a.id=d.source AND a.run_id=d.run_id";

fn delivery_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<(ChannelDelivery, bool)> {
    let run: Run = crate::runtime::decode(row.get("run_data"))?;
    let approval = row
        .get::<Option<String>, _>("approval_data")
        .map(|raw| crate::runtime::decode::<Approval>(&raw))
        .transpose()?;
    let ended = crate::delegation::terminal(&run.status);
    let (content, needed) = match approval {
        Some(approval) => {
            let needed = approval.status == ApprovalStatus::Pending && !ended;
            (ChannelContent::Approval { approval }, needed)
        }
        None if run.status == RunStatus::Success => (
            ChannelContent::Reply {
                output: run.output.unwrap_or(Value::Null),
            },
            true,
        ),
        None => (
            ChannelContent::Ended {
                status: run.status,
                code: run.error.map(|error| error.code),
            },
            true,
        ),
    };
    let delivery = ChannelDelivery {
        id: row.get("id"),
        channel: row.get("channel"),
        conversation: row.get("conversation"),
        thread_id: row.get("thread_id"),
        run_id: row.get("run_id"),
        reply_to: row.get("reply_to"),
        content,
        status: serde_json::from_value(Value::String(row.get("status")))?,
        attempts: row.get("attempts"),
        platform_message_id: row.get("platform_message_id"),
        error: row.get("error"),
        decided_by: row.get("decided_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    };
    Ok((delivery, needed))
}

type SendResult = std::result::Result<Option<String>, ChannelSendError>;

/// What to store after an attempt.
#[derive(Debug, PartialEq)]
struct Settled {
    status: ChannelDeliveryStatus,
    due_ms: i64,
    uncertain_since_ms: Option<i64>,
}

/// Decides whether a delivery may be sent again. Once an attempt may have reached the platform,
/// only a platform that drops repeats gets another one, and only while it still remembers the ID.
fn settle(
    result: &SendResult,
    attempts: u32,
    max_attempts: u32,
    window: Option<Duration>,
    attempted_ms: i64,
    uncertain_since_ms: Option<i64>,
    now: i64,
) -> Settled {
    let backoff = (1_000_i64 << attempts.saturating_sub(1).min(20)).min(MAX_BACKOFF_MS);
    let (uncertain, delay) = match result {
        Ok(_) => {
            return Settled {
                status: ChannelDeliveryStatus::Sent,
                due_ms: now,
                uncertain_since_ms: None,
            };
        }
        Err(ChannelSendError::Retry { after, .. }) => {
            (uncertain_since_ms, Some(after.map_or(backoff, millis)))
        }
        Err(ChannelSendError::Rejected(_)) => (uncertain_since_ms, None),
        Err(ChannelSendError::Unknown(_)) => (
            Some(uncertain_since_ms.unwrap_or(attempted_ms)),
            Some(backoff),
        ),
    };
    let due_ms = now.saturating_add(delay.unwrap_or(0));
    let again = delay.is_some()
        && attempts < max_attempts
        && uncertain.is_none_or(|since| {
            window.is_some_and(|window| due_ms < since.saturating_add(millis(window)))
        });
    Settled {
        status: match (again, uncertain) {
            (true, _) => ChannelDeliveryStatus::Queued,
            (false, Some(_)) => ChannelDeliveryStatus::Unknown,
            (false, None) => ChannelDeliveryStatus::Failed,
        },
        due_ms,
        uncertain_since_ms: uncertain,
    }
}

async fn settle_in_tx(
    db: &mut SqliteConnection,
    channel: Option<&RegisteredChannel>,
    id: &str,
    result: &SendResult,
) -> Result<()> {
    let row = sqlx::query("SELECT attempts,attempted_ms,uncertain_since_ms FROM channel_deliveries WHERE id=? AND status='sending'")
        .bind(id)
        .fetch_optional(&mut *db)
        .await?;
    let Some(row) = row else { return Ok(()) };
    let now = now_ms();
    let next = settle(
        result,
        row.get(0),
        channel.map_or(1, |channel| channel.config.max_attempts),
        channel.and_then(|channel| channel.adapter.dedupe_window()),
        row.get::<Option<i64>, _>(1).unwrap_or(now),
        row.get(2),
        now,
    );
    let (platform_message_id, error) = match result {
        Ok(id) => (id.clone(), None),
        Err(error) => (
            None,
            Some(
                error
                    .to_string()
                    .chars()
                    .take(MAX_ERROR_CHARS)
                    .collect::<String>(),
            ),
        ),
    };
    sqlx::query("UPDATE channel_deliveries SET status=?,due_ms=?,uncertain_since_ms=?,platform_message_id=?,error=?,updated_at=? WHERE id=?")
        .bind(next.status.as_str())
        .bind(next.due_ms)
        .bind(next.uncertain_since_ms)
        .bind(platform_message_id)
        .bind(error)
        .bind(crate::runtime::now())
        .bind(id)
        .execute(&mut *db)
        .await?;
    Ok(())
}

/// Settles what an earlier process was sending when it stopped, then starts one worker per channel.
pub(crate) async fn start_workers(runtime: &Runtime) -> Result<()> {
    let channels = &runtime.inner.registry.channels;
    let mut tx = runtime.write_tx().await?;
    let interrupted: Vec<(String, String)> =
        sqlx::query_as("SELECT id,channel FROM channel_deliveries WHERE status='sending'")
            .fetch_all(tx.db())
            .await?;
    let stopped = Err(ChannelSendError::Unknown(
        "the process stopped while sending".into(),
    ));
    for (id, channel) in &interrupted {
        settle_in_tx(tx.db(), channels.get(channel), id, &stopped).await?;
    }
    if !interrupted.is_empty() {
        tx.commit().await?;
    }
    for channel in channels.values() {
        start_worker(runtime, channel.clone())?;
    }
    Ok(())
}

fn start_worker(runtime: &Runtime, channel: RegisteredChannel) -> Result<()> {
    let weak = Arc::downgrade(&runtime.inner);
    let shutdown = runtime.inner.shutdown.clone();
    let mut commits = runtime.subscribe();
    runtime.spawn_tracked(async move {
        // Tasks of their own: a send that stores its outcome holds the write lock, which `claim`
        // below waits for.
        let mut sending = tokio::task::JoinSet::new();
        loop {
            // What is being sent is finished before the worker stops, so that its outcome is known.
            if shutdown.is_cancelled() && sending.is_empty() {
                break;
            }
            if !shutdown.is_cancelled() && sending.len() < MAX_SENDING {
                let Some(inner) = weak.upgrade() else { break };
                let runtime = Runtime { inner };
                match claim(&runtime, &channel, MAX_SENDING - sending.len()).await {
                    Ok(Some(deliveries)) => {
                        for delivery in deliveries {
                            sending.spawn(send(runtime.clone(), channel.clone(), delivery));
                        }
                        continue;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(channel = %channel.config.name, error = %error, "channel delivery deferred");
                    }
                }
            }
            tokio::select! {
                Some(_) = sending.join_next(), if !sending.is_empty() => {}
                _ = shutdown.cancelled(), if !shutdown.is_cancelled() => {}
                _ = commits.recv() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    })?;
    Ok(())
}

/// Marks the first due delivery of each conversation as being sent. `None` means nothing was due.
async fn claim(
    runtime: &Runtime,
    channel: &RegisteredChannel,
    limit: usize,
) -> Result<Option<Vec<ChannelDelivery>>> {
    let now = now_ms();
    let due: Vec<i64> = sqlx::query_scalar(
        "SELECT d.seq FROM channel_deliveries d WHERE d.channel=? AND d.status IN ('queued','sending') AND d.status='queued' AND d.due_ms<=? AND NOT EXISTS(SELECT 1 FROM channel_deliveries e WHERE e.channel=d.channel AND e.conversation=d.conversation AND e.status IN ('queued','sending') AND e.seq<d.seq) ORDER BY d.due_ms,d.seq LIMIT ?",
    )
    .bind(&channel.config.name)
    .bind(now)
    .bind(limit as i64)
    .fetch_all(&runtime.inner.pool)
    .await?;
    if due.is_empty() {
        return Ok(None);
    }
    let mut claimed = Vec::with_capacity(due.len());
    let mut tx = runtime.write_tx().await?;
    for seq in due {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{DELIVERY_SELECT} WHERE d.seq=? AND d.status='queued'"
        )))
        .bind(seq)
        .fetch_optional(tx.db())
        .await?;
        let Some(row) = row else { continue };
        let (mut delivery, needed) = delivery_from_row(&row)?;
        let approval = matches!(delivery.content, ChannelContent::Approval { .. });
        delivery.status = if !needed || (approval && channel.config.approvers.is_empty()) {
            ChannelDeliveryStatus::Skipped
        } else {
            delivery.attempts += 1;
            ChannelDeliveryStatus::Sending
        };
        sqlx::query("UPDATE channel_deliveries SET status=?,attempts=?,attempted_ms=?,updated_at=? WHERE seq=?")
            .bind(delivery.status.as_str())
            .bind(delivery.attempts)
            .bind(now)
            .bind(crate::runtime::now())
            .bind(seq)
            .execute(tx.db())
            .await?;
        if delivery.status == ChannelDeliveryStatus::Sending {
            claimed.push(delivery);
        }
    }
    tx.commit().await?;
    Ok(Some(claimed))
}

async fn send(runtime: Runtime, channel: RegisteredChannel, delivery: ChannelDelivery) {
    let attempt = std::panic::AssertUnwindSafe(async { channel.adapter.send(&delivery).await });
    let result =
        match tokio::time::timeout(channel.config.send_timeout, attempt.catch_unwind()).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(ChannelSendError::Unknown("the adapter panicked".into())),
            Err(_) => Err(ChannelSendError::Unknown("sending timed out".into())),
        };
    // Until this is stored the delivery counts as being sent, which holds the conversation back.
    loop {
        let stored = async {
            let mut tx = runtime.write_tx().await?;
            settle_in_tx(tx.db(), Some(&channel), &delivery.id, &result).await?;
            tx.commit().await
        };
        let Err(error) = stored.await else { break };
        tracing::warn!(delivery_id = %delivery.id, error = %error, "channel delivery outcome is not stored yet");
        tokio::select! {
            _ = runtime.inner.shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

impl Runtime {
    fn channel(&self, name: &str) -> Result<&RegisteredChannel> {
        self.inner
            .registry
            .channels
            .get(name)
            .ok_or_else(|| Error::NotFound("channel is not registered".into()))
    }

    /// Accepts a message from a platform and runs the channel's target on the conversation's thread.
    /// Once this returns, the message is stored, so a webhook can be acknowledged.
    ///
    /// A new conversation gets a new thread. So does a conversation whose thread was archived:
    /// archive it to start over. While a run waits, for example for an approval, later messages of
    /// the conversation wait too.
    pub async fn receive_channel_message(&self, message: ChannelMessage) -> Result<ChannelReceipt> {
        let channel = self.channel(&message.channel)?;
        for (what, id) in [
            ("channel conversation", &message.conversation),
            ("channel message ID", &message.message_id),
            ("channel sender ID", &message.sender_id),
        ] {
            valid_id(what, id)?;
        }
        let context = message.context()?;
        let request_id = message.request_id();
        let (inbox_id, thread_id, idle) = {
            let mut tx = self.write_tx().await?;
            if self.inner.shutdown.is_cancelled() {
                return Err(Error::ShuttingDown);
            }
            if let Some(message) =
                crate::harness::signal::get_inbox_by_request_id(tx.db(), &request_id).await?
            {
                return Ok(ChannelReceipt {
                    message,
                    duplicate: true,
                });
            }
            let thread_id = conversation_thread_in_tx(tx.db(), &message).await?;
            let start = StartRun::new(
                request_id,
                &thread_id,
                channel.config.target.clone(),
                message.input,
            )
            .with_request_context(context);
            let (inbox_id, idle) = self.insert_inbox_in_tx(&mut tx, &start).await?;
            tx.commit().await?;
            (inbox_id, thread_id, idle)
        };
        if idle {
            let _ = self.dispatch_thread_inbox(&thread_id).await;
        }
        let mut db = self.inner.pool.acquire().await?;
        let message = crate::harness::signal::get_inbox_by_id(&mut db, &inbox_id)
            .await?
            .ok_or_else(|| Error::Internal("inbox item missing after insert".into()))?;
        Ok(ChannelReceipt {
            message,
            duplicate: false,
        })
    }

    /// The thread that a conversation uses now, if it has one.
    pub async fn channel_thread(
        &self,
        channel: &str,
        conversation: &str,
    ) -> Result<Option<ThreadId>> {
        Ok(sqlx::query_scalar("SELECT thread_id FROM channel_threads WHERE channel=? AND conversation=? AND current=1")
            .bind(channel)
            .bind(conversation)
            .fetch_optional(&self.inner.pool)
            .await?)
    }

    /// Approves or declines a tool call from the conversation that was asked.
    ///
    /// Fails with [`Error::Forbidden`] unless the sender is one of the channel's approvers, and with
    /// [`Error::NotFound`] if the approval was not requested in this conversation. The sender is
    /// recorded in [`ChannelDelivery::decided_by`] together with the decision.
    pub async fn decide_channel_approval(&self, decision: ChannelDecision) -> Result<Approval> {
        let channel = self.channel(&decision.channel)?;
        if !channel.config.approvers.contains(&decision.sender_id) {
            return Err(Error::Forbidden(
                "sender may not approve tool calls on this channel".into(),
            ));
        }
        let approval: Option<String> = sqlx::query_scalar("SELECT a.data FROM channel_deliveries d JOIN approvals a ON a.id=? AND a.run_id=d.run_id WHERE d.channel=? AND d.conversation=? AND d.source=?")
            .bind(&decision.approval_id)
            .bind(&decision.channel)
            .bind(&decision.conversation)
            .bind(format!("{APPROVAL_PREFIX}{}", decision.approval_id))
            .fetch_optional(&self.inner.pool)
            .await?;
        let approval: Approval = crate::runtime::decode(
            &approval.ok_or_else(|| Error::NotFound("approval does not exist".into()))?,
        )?;
        self.decide_tool_call_as(
            &approval.run_id,
            &approval.call_id,
            decision.approve,
            decision.reason,
            &decision.sender_id,
        )
        .await
    }

    /// Lists deliveries, newest first.
    pub async fn list_channel_deliveries(
        &self,
        filter: &ChannelDeliveryFilter,
    ) -> Result<Vec<ChannelDelivery>> {
        let limit = filter.limit.unwrap_or(50);
        if !(1..=200).contains(&limit) {
            return Err(Error::Invalid("limit must be between 1 and 200".into()));
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{DELIVERY_SELECT} WHERE (?1 IS NULL OR d.channel=?1) AND (?2 IS NULL OR d.conversation=?2) AND (?3 IS NULL OR d.run_id=?3) AND (?4 IS NULL OR d.status=?4) ORDER BY d.seq DESC LIMIT ?5"
        )))
        .bind(&filter.channel)
        .bind(&filter.conversation)
        .bind(&filter.run_id)
        .bind(filter.status.map(ChannelDeliveryStatus::as_str))
        .bind(limit)
        .fetch_all(&self.inner.pool)
        .await?;
        rows.iter()
            .map(|row| Ok(delivery_from_row(row)?.0))
            .collect()
    }

    /// Settles a delivery that failed or whose outcome is unknown, after someone looked at the
    /// conversation.
    pub async fn resolve_channel_delivery(
        &self,
        id: &str,
        resolution: ChannelDeliveryResolution,
    ) -> Result<ChannelDelivery> {
        let mut tx = self.write_tx().await?;
        let sql = match resolution {
            ChannelDeliveryResolution::Sent => {
                "UPDATE channel_deliveries SET status='sent',error=NULL,updated_at=?1 WHERE id=?2 AND status IN ('failed','unknown')"
            }
            ChannelDeliveryResolution::Resend => {
                "UPDATE channel_deliveries SET status='queued',attempts=0,uncertain_since_ms=NULL,error=NULL,due_ms=?3,updated_at=?1 WHERE id=?2 AND status IN ('failed','unknown')"
            }
        };
        let changed = sqlx::query(sql)
            .bind(crate::runtime::now())
            .bind(id)
            .bind(now_ms())
            .execute(tx.db())
            .await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{DELIVERY_SELECT} WHERE d.id=?"
        )))
        .bind(id)
        .fetch_optional(tx.db())
        .await?
        .ok_or_else(|| Error::NotFound("channel delivery does not exist".into()))?;
        if changed.rows_affected() == 0 {
            return Err(Error::Conflict(
                "only failed and unknown deliveries can be settled".into(),
            ));
        }
        let (delivery, _) = delivery_from_row(&row)?;
        tx.commit().await?;
        Ok(delivery)
    }
}

/// The conversation's thread; creates one if it has none or if it was archived.
async fn conversation_thread_in_tx(
    db: &mut SqliteConnection,
    message: &ChannelMessage,
) -> Result<ThreadId> {
    let current: Option<String> = sqlx::query_scalar("SELECT t.data FROM channel_threads c JOIN threads t ON t.id=c.thread_id WHERE c.channel=? AND c.conversation=? AND c.current=1")
        .bind(&message.channel)
        .bind(&message.conversation)
        .fetch_optional(&mut *db)
        .await?;
    if let Some(raw) = current {
        let thread: Thread = crate::runtime::decode(&raw)?;
        if !thread.archived {
            return Ok(thread.id);
        }
        sqlx::query("UPDATE channel_threads SET current=0 WHERE thread_id=?")
            .bind(&thread.id)
            .execute(&mut *db)
            .await?;
    }
    let resource_id = message
        .resource_id
        .clone()
        .unwrap_or_else(|| format!("channel:{}:{}", message.channel, message.conversation));
    let thread = crate::runtime::insert_thread(&mut *db, None, Some(resource_id)).await?;
    sqlx::query("INSERT INTO channel_threads(thread_id,channel,conversation,current,created_at) VALUES(?,?,?,1,?)")
        .bind(&thread.id)
        .bind(&message.channel)
        .bind(&message.conversation)
        .bind(&thread.created_at)
        .execute(&mut *db)
        .await?;
    Ok(thread.id)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_000_000;

    fn next(
        result: SendResult,
        attempts: u32,
        window: Option<u64>,
        uncertain: Option<i64>,
    ) -> (ChannelDeliveryStatus, i64) {
        let settled = settle(
            &result,
            attempts,
            3,
            window.map(Duration::from_secs),
            NOW - 100,
            uncertain,
            NOW,
        );
        (settled.status, settled.due_ms - NOW)
    }

    #[test]
    fn only_a_message_that_was_certainly_not_posted_is_sent_again() {
        use ChannelDeliveryStatus::{Failed, Queued, Sent, Unknown};
        let retry = |after: Option<u64>| {
            Err(ChannelSendError::Retry {
                message: "busy".into(),
                after: after.map(Duration::from_secs),
            })
        };
        let lost = || Err(ChannelSendError::Unknown("no answer".into()));
        let rejected = || Err(ChannelSendError::Rejected("no such chat".into()));

        assert_eq!(next(Ok(None), 1, None, None).0, Sent);
        assert_eq!(next(retry(None), 1, None, None), (Queued, 1_000));
        assert_eq!(next(retry(None), 2, None, None), (Queued, 2_000));
        assert_eq!(next(retry(Some(30)), 1, None, None), (Queued, 30_000));
        assert_eq!(next(retry(None), 3, None, None).0, Failed);
        assert_eq!(next(rejected(), 1, None, None).0, Failed);

        assert_eq!(next(lost(), 1, None, None).0, Unknown);
        assert_eq!(next(lost(), 1, Some(60), None), (Queued, 1_000));
        assert_eq!(next(lost(), 3, Some(60), None).0, Unknown);

        // An earlier attempt may have been posted: the platform has to remember it still.
        let earlier = Some(NOW - 50_000);
        assert_eq!(next(retry(None), 2, Some(60), earlier).0, Queued);
        assert_eq!(next(retry(Some(10)), 2, Some(60), earlier).0, Unknown);
        assert_eq!(next(rejected(), 2, Some(60), earlier).0, Unknown);
    }

    #[test]
    fn waiting_time_is_bounded() {
        let settled = |attempts| {
            settle(
                &Err(ChannelSendError::Retry {
                    message: String::new(),
                    after: None,
                }),
                attempts,
                u32::MAX,
                None,
                NOW,
                None,
                NOW,
            )
            .due_ms
                - NOW
        };
        assert_eq!(settled(9), 256_000);
        assert_eq!(settled(10), MAX_BACKOFF_MS);
        assert_eq!(settled(u32::MAX), MAX_BACKOFF_MS);
    }
}
