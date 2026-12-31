use crate::{Error, Message, Result, RunStatus, Runtime};
use futures::TryStreamExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::Row;

pub mod compaction;
mod message_recall;
pub mod observations;
mod recall;
pub mod titles;
pub use compaction::{CompactionOutcome, ConversationCompactionConfig};
pub use message_recall::{MessageRecallHit, MessageRecallPolicy, MessageRecallSnapshot};
pub(crate) use message_recall::{freeze_run_recall, prepare_run_recall};
pub use observations::{
    NewObservation, Observation, ObservationMemoryConfig, ObservationQuery, ObservationScope,
    ObservationStatus, SemanticObservationConfig,
};
pub use recall::{SemanticRecallPolicy, SemanticRecallSnapshot, SemanticRecallSource};
pub use titles::ThreadTitleConfig;

/// Exact working-memory policy version selected by the host.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkingMemoryPolicyRef {
    pub id: String,
    pub version: String,
}

/// Working-memory templates provide only initial context; schemas validate the JSON parsed from string content.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkingMemoryPolicy {
    pub id: String,
    pub version: String,
    pub template: Option<String>,
    pub schema: Option<serde_json::Value>,
}

impl WorkingMemoryPolicy {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.version.trim().is_empty() {
            return Err(Error::Invalid(
                "working memory policy ID and version cannot be empty".into(),
            ));
        }
        if let Some(schema) = &self.schema {
            crate::schema::compile(schema)?;
        }
        if let Some(template) = &self.template {
            self.validate_content(template)?;
        }
        Ok(())
    }

    /// Excludes memory content, templates, and schemas from errors to prevent leaking private data.
    pub(crate) fn validate_content(&self, content: &str) -> Result<()> {
        if let Some(schema) = &self.schema {
            let value: serde_json::Value = serde_json::from_str(content)
                .map_err(|_| Error::Invalid("working memory content is not valid JSON".into()))?;
            crate::schema::validate(schema, &value).map_err(|_| {
                Error::Invalid("working memory content does not match schema".into())
            })?;
        }
        Ok(())
    }
}

/// Specifies a resource and optional thread; the thread must belong to that resource.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MemoryScope {
    pub resource_id: String,
    pub thread_id: Option<crate::ThreadId>,
}

impl MemoryScope {
    pub(crate) fn ensure_writable(&self) -> Result<()> {
        if self.resource_id.starts_with("experiment:") {
            return Err(Error::Conflict(
                "experiment resources cannot write working memory or retrieval documents".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn key(&self, runtime: &Runtime) -> Result<(&'static str, &str)> {
        if self.resource_id.is_empty() {
            return Err(Error::Invalid("resource ID cannot be empty".into()));
        }
        if let Some(id) = &self.thread_id {
            let raw: Option<String> = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
                .bind(id)
                .fetch_optional(&runtime.inner.pool)
                .await?;
            let thread: crate::Thread = crate::runtime::decode(
                &raw.ok_or_else(|| Error::NotFound("thread does not exist".into()))?,
            )?;
            if thread.resource_id != self.resource_id {
                return Err(Error::NotFound("thread does not exist".into()));
            }
            Ok(("thread", id))
        } else {
            Ok(("resource", &self.resource_id))
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct WorkingMemory {
    pub scope: MemoryScope,
    pub revision: u64,
    pub content: String,
}

/// Write scope for the host-configured built-in memory tool.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkingMemoryTarget {
    Thread,
    Resource,
}

/// The built-in working-memory tool reads persisted input and performs a CAS update.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MemoryUpdateInput {
    pub expected_revision: u64,
    pub content: String,
}

/// Returns the updated memory and revision when the built-in tool succeeds.
pub type MemoryUpdateOutput = WorkingMemory;

pub(crate) const OBSERVATION_SCOPE_KIND: &str = "observations";

pub(crate) async fn freeze_observation_memory(
    db: &mut sqlx::SqliteConnection,
    thread: &crate::Thread,
    registry: &crate::Registry,
    memory: &mut Vec<serde_json::Value>,
    byte_budget: usize,
) -> Result<()> {
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    if thread.resource_id.starts_with("obsjob:")
        || thread.resource_id.starts_with("preview:")
        || thread.resource_id.starts_with("experiment:")
    {
        return Ok(());
    }
    let mut policies = Vec::new();
    if let Some(config) = registry.observation_memory() {
        policies.push((
            OBSERVATION_SCOPE_KIND,
            serde_json::to_value(config)?,
            observations::observation_context_in_tx(db, &scope, config).await?,
        ));
    }
    if let Some(config) = registry.semantic_observation_memory() {
        policies.push((
            "semantic_observations",
            serde_json::to_value(config)?,
            observations::semantic::context_in_tx(db, &scope, config).await?,
        ));
    }
    for (kind, policy, content) in policies {
        let metadata = serde_json::json!({"scope_kind":kind,"scope_id":thread.id,"policy":policy});
        let metadata_bytes = crate::runtime::encode(&metadata)?.len();
        let memory_bytes = crate::runtime::encode(memory)?.len();
        let entry_bytes = metadata_bytes + usize::from(!memory.is_empty());
        let Some(remaining) = byte_budget.checked_sub(memory_bytes + entry_bytes) else {
            continue;
        };
        let mut entry = metadata;
        if let Some(mut remaining) = remaining.checked_sub(r#","content":"""#.len())
            && let Some(content) = content
        {
            let end = content
                .char_indices()
                .find_map(|(index, ch)| {
                    let bytes = match ch {
                        '"' | '\\' | '\n' => 2,
                        ch => ch.len_utf8(),
                    };
                    match remaining.checked_sub(bytes) {
                        Some(left) => {
                            remaining = left;
                            None
                        }
                        None => Some(index),
                    }
                })
                .unwrap_or(content.len());
            if end > 0 {
                entry["content"] = serde_json::json!(&content[..end]);
            }
        }
        memory.push(entry);
    }
    Ok(())
}

pub(crate) async fn finish_observation_memory(
    db: &mut sqlx::SqliteConnection,
    run: &crate::Run,
    memory_snapshot: Option<&str>,
) -> Result<()> {
    let Some(snapshot) = memory_snapshot else {
        return Ok(());
    };
    let entries: Vec<serde_json::Value> = crate::runtime::decode(snapshot)?;
    for entry in entries {
        if entry["scope_kind"] == OBSERVATION_SCOPE_KIND {
            let config = serde_json::from_value(entry["policy"].clone())?;
            observations::observe_completed_run_in_tx(db, run, &config).await?;
        } else if entry["scope_kind"] == "semantic_observations" {
            let config = serde_json::from_value(entry["policy"].clone())?;
            observations::semantic::enqueue_in_tx(db, run, &config).await?;
        }
    }
    Ok(())
}

/// Freezes content and full policy at run admission; templates only seed `revision=0` context without writing to the working-memory table.
pub(crate) async fn snapshot_in_tx(
    db: &mut sqlx::SqliteConnection,
    thread: &crate::Thread,
    registry: &crate::Registry,
) -> Result<Vec<serde_json::Value>> {
    let rows = sqlx::query("SELECT scope_kind,scope_id,revision,content FROM working_memory WHERE (scope_kind='thread' AND scope_id=?) OR (scope_kind='resource' AND scope_id=?) ORDER BY scope_kind,scope_id")
        .bind(&thread.id).bind(&thread.resource_id).fetch_all(&mut *db).await?;
    let mut snapshot: Vec<serde_json::Value> = rows
        .iter()
        .map(|row| {
            serde_json::json!({
                "scope_kind":row.get::<String,_>(0), "scope_id":row.get::<String,_>(1),
                "revision":row.get::<i64,_>(2), "content":row.get::<String,_>(3)
            })
        })
        .collect();
    for (target, kind, id) in [
        (
            WorkingMemoryTarget::Resource,
            "resource",
            thread.resource_id.as_str(),
        ),
        (WorkingMemoryTarget::Thread, "thread", thread.id.as_str()),
    ] {
        let Some(policy) = registry.bound_working_memory_policy(target)? else {
            continue;
        };
        let index = match snapshot
            .iter()
            .position(|entry| entry["scope_kind"] == kind)
        {
            Some(index) => index,
            None => {
                snapshot.push(serde_json::json!({
                    "scope_kind":kind, "scope_id":id, "revision":0,
                    "content":policy.template.as_deref().unwrap_or("")
                }));
                snapshot.len() - 1
            }
        };
        snapshot[index]["policy"] = serde_json::to_value(policy)?;
    }
    snapshot.sort_by(|left, right| {
        left["scope_kind"]
            .as_str()
            .cmp(&right["scope_kind"].as_str())
    });
    Ok(snapshot)
}

/// Uses the policy frozen for this run; binding changes after a host restart must not alter write rules for existing runs.
pub(crate) async fn update_for_run_in_tx(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
    thread: Option<&crate::Thread>,
    scope: &MemoryScope,
    expected_revision: u64,
    content: &str,
) -> Result<WorkingMemory> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT memory_snapshot FROM run_contexts WHERE run_id=?")
            .bind(run_id)
            .fetch_one(&mut *db)
            .await?;
    if let Some(raw) = raw {
        let snapshot: Vec<serde_json::Value> = crate::runtime::decode(&raw)?;
        let (kind, id) = match &scope.thread_id {
            Some(id) => ("thread", id.as_str()),
            None => ("resource", scope.resource_id.as_str()),
        };
        for entry in snapshot {
            if entry["scope_kind"] == kind && entry["scope_id"] == *id {
                if let Some(value) = entry.get("policy") {
                    let policy: WorkingMemoryPolicy = serde_json::from_value(value.clone())
                        .map_err(|_| {
                            Error::Conflict("invalid working memory policy snapshot".into())
                        })?;
                    policy.validate_content(content)?;
                }
                break;
            }
        }
    }
    update_in_tx(db, thread, scope, expected_revision, content).await
}

/// Called by the trusted call executor inside the ledger result transaction; runtime calls must pass the `thread` read in the same transaction.
/// Manual updates on standalone resource scopes may omit `thread`.
/// Updates working memory only without committing the transaction or mutating the context frozen at run start.
pub(crate) async fn update_in_tx(
    db: &mut sqlx::SqliteConnection,
    thread: Option<&crate::Thread>,
    scope: &MemoryScope,
    expected_revision: u64,
    content: &str,
) -> Result<WorkingMemory> {
    scope.ensure_writable()?;
    if scope.resource_id.is_empty() {
        return Err(Error::Invalid("resource ID cannot be empty".into()));
    }
    if let Some(thread) = thread {
        if scope.resource_id != thread.resource_id
            || scope.thread_id.as_ref().is_some_and(|id| id != &thread.id)
        {
            return Err(Error::NotFound("working memory does not exist".into()));
        }
    } else if scope.thread_id.is_some() {
        return Err(Error::NotFound("thread does not exist".into()));
    }
    let (kind, id) = match &scope.thread_id {
        Some(id) => ("thread", id.as_str()),
        None => ("resource", scope.resource_id.as_str()),
    };
    let next = expected_revision
        .checked_add(1)
        .filter(|n| *n <= i64::MAX as u64)
        .ok_or_else(|| Error::Invalid("invalid version number".into()))?;
    let result = if expected_revision == 0 {
        sqlx::query("INSERT INTO working_memory(scope_kind,scope_id,revision,content) VALUES (?,?,?,?) ON CONFLICT DO NOTHING")
            .bind(kind).bind(id).bind(next as i64).bind(content).execute(&mut *db).await?
    } else {
        sqlx::query("UPDATE working_memory SET revision=?,content=? WHERE scope_kind=? AND scope_id=? AND revision=?")
            .bind(next as i64).bind(content).bind(kind).bind(id).bind(expected_revision as i64).execute(&mut *db).await?
    };
    if result.rows_affected() != 1 {
        return Err(Error::Conflict("working memory version conflict".into()));
    }
    Ok(WorkingMemory {
        scope: scope.clone(),
        revision: next,
        content: content.into(),
    })
}

/// Message window is measured in Unicode characters, which is not equivalent to model tokens.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct ContextWindow {
    #[serde(alias = "max_messages")]
    pub last_messages: usize,
    pub max_chars: usize,
}

impl Default for ContextWindow {
    fn default() -> Self {
        Self {
            last_messages: 100,
            max_chars: 100_000,
        }
    }
}

/// Encoded size limit of the memory and retrieved text that one run is given.
pub(crate) const MAX_PRIVATE_CONTEXT_BYTES: usize = 16 * 1024;

/// What an image counts for in a character budget. The length of its encoded data says nothing
/// about what it costs a model; this matches the token estimate for images at four characters each.
const IMAGE_CHARS: usize = 6_400;

/// Image data one history window may carry, so that requests and stored snapshots stay bounded.
/// Any single message fits: this is also the limit of an agent input.
const MAX_WINDOW_IMAGE_BYTES: usize = crate::runtime::MAX_AGENT_INPUT_BYTES;

/// The parts of multimodal content, or `None` when `content` is plain text or other JSON.
fn content_parts(content: &serde_json::Value) -> Option<&[serde_json::Value]> {
    let parts = content.as_array().filter(|parts| !parts.is_empty())?;
    parts
        .iter()
        .all(|part| is_image(part) || part["type"] == "text" && part["text"].is_string())
        .then_some(parts)
}

fn is_image(part: &serde_json::Value) -> bool {
    part["type"] == "image"
}

/// Message content for models that read it as text, and how many images it had. Each image is
/// replaced by `[image]`: its encoded data would only be noise.
pub(crate) fn plain_text(content: &serde_json::Value) -> (String, u64) {
    if let Some(text) = content.as_str() {
        return (text.to_owned(), 0);
    }
    let Some(parts) = content_parts(content) else {
        return (content.to_string(), 0);
    };
    let texts: Vec<&str> = parts
        .iter()
        .map(|part| part["text"].as_str().unwrap_or("[image]"))
        .collect();
    let images = parts.iter().filter(|part| is_image(part)).count();
    (texts.join("\n"), images as u64)
}

/// Fills a history window from the newest message back.
pub(crate) struct WindowBudget {
    max_chars: usize,
    pub(crate) chars: usize,
    image_bytes: usize,
}

impl WindowBudget {
    pub(crate) fn new(max_chars: usize) -> Self {
        Self {
            max_chars,
            chars: 0,
            image_bytes: 0,
        }
    }

    /// Counts a message in and returns true when it still fits.
    pub(crate) fn admit(&mut self, content: &serde_json::Value) -> Result<bool> {
        let length = |value: &serde_json::Value| value.to_string().chars().count();
        let mut image_bytes = 0;
        let size = match content_parts(content) {
            None => length(content),
            Some(parts) => parts
                .iter()
                .map(|part| {
                    let length = length(part);
                    if is_image(part) {
                        image_bytes += length;
                        length.min(IMAGE_CHARS)
                    } else {
                        length
                    }
                })
                .sum(),
        };
        let chars = self
            .chars
            .checked_add(size)
            .ok_or_else(|| Error::Invalid("message window budget overflow".into()))?;
        let image_bytes = self.image_bytes.saturating_add(image_bytes);
        if chars > self.max_chars || image_bytes > MAX_WINDOW_IMAGE_BYTES {
            return Ok(false);
        }
        self.chars = chars;
        self.image_bytes = image_bytes;
        Ok(true)
    }
}

/// Retains the most recent complete messages that satisfy both the message count and character budgets.
pub fn window_messages(mut messages: Vec<Message>, window: ContextWindow) -> Result<Vec<Message>> {
    if window.last_messages == 0 && window.max_chars == 0 {
        return Ok(Vec::new());
    }
    if window.last_messages == 0 || window.max_chars == 0 {
        return Err(Error::Invalid("invalid message window parameters".into()));
    }
    let mut budget = WindowBudget::new(window.max_chars);
    let mut keep = 0usize;
    for message in messages.iter().rev().take(window.last_messages) {
        if !budget.admit(&message.content)? {
            if keep == 0 {
                return Err(Error::ContextBudgetExceeded);
            }
            break;
        }
        keep += 1;
    }
    let start = messages.len() - keep;
    Ok(messages.split_off(start))
}

impl Runtime {
    pub async fn get_working_memory(&self, scope: &MemoryScope) -> Result<Option<WorkingMemory>> {
        let (kind, id) = scope.key(self).await?;
        let row = sqlx::query(
            "SELECT revision, content FROM working_memory WHERE scope_kind=? AND scope_id=?",
        )
        .bind(kind)
        .bind(id)
        .fetch_optional(&self.inner.pool)
        .await?;
        let memory = row.map(|row| WorkingMemory {
            scope: scope.clone(),
            revision: row.get::<i64, _>(0) as u64,
            content: row.get(1),
        });
        if memory.is_some() {
            return Ok(memory);
        }
        let target = if scope.thread_id.is_some() {
            WorkingMemoryTarget::Thread
        } else {
            WorkingMemoryTarget::Resource
        };
        Ok(self
            .inner
            .registry
            .bound_working_memory_policy(target)?
            .and_then(|policy| policy.template.as_ref())
            .map(|template| WorkingMemory {
                scope: scope.clone(),
                revision: 0,
                content: template.clone(),
            }))
    }

    /// `expected_revision == 0` creates a new entry; any other value must match the current revision.
    pub async fn update_working_memory(
        &self,
        scope: &MemoryScope,
        expected_revision: u64,
        content: &str,
    ) -> Result<WorkingMemory> {
        scope.ensure_writable()?;
        let mut tx = self.write_tx().await?;
        if scope.resource_id.is_empty() {
            return Err(Error::Invalid("resource ID cannot be empty".into()));
        }
        let rows = sqlx::query("SELECT data FROM threads ORDER BY rowid")
            .fetch_all(tx.db())
            .await?;
        let threads: Vec<crate::Thread> = rows
            .iter()
            .map(|row| crate::runtime::decode(row.get(0)))
            .collect::<Result<_>>()?;
        let selected = if let Some(id) = &scope.thread_id {
            let thread = threads
                .iter()
                .find(|thread| thread.id == *id)
                .ok_or_else(|| Error::NotFound("thread does not exist".into()))?;
            if thread.resource_id != scope.resource_id {
                return Err(Error::NotFound("thread does not exist".into()));
            }
            Some(thread)
        } else {
            None
        };
        for thread in threads.iter().filter(|t| {
            t.resource_id == scope.resource_id
                && scope.thread_id.as_ref().is_none_or(|id| id == &t.id)
        }) {
            let rows = sqlx::query("SELECT data FROM runs WHERE thread_id=?")
                .bind(&thread.id)
                .fetch_all(tx.db())
                .await?;
            for row in rows {
                let run: crate::Run = crate::runtime::decode(row.get(0))?;
                if matches!(
                    run.status,
                    RunStatus::Waiting
                        | RunStatus::Running
                        | RunStatus::Suspended
                        | RunStatus::OutcomeUnknown
                ) {
                    return Err(Error::Conflict(
                        "cannot modify working memory while a run is active".into(),
                    ));
                }
            }
        }
        let target = if scope.thread_id.is_some() {
            WorkingMemoryTarget::Thread
        } else {
            WorkingMemoryTarget::Resource
        };
        if let Some(policy) = self.inner.registry.bound_working_memory_policy(target)? {
            policy.validate_content(content)?;
        }
        let result = update_in_tx(tx.db(), selected, scope, expected_revision, content).await?;
        tx.commit().await?;
        Ok(result)
    }

    /// The newest messages of a thread that fit `window`, as a run started now would read them:
    /// without inputs that an input processor or reviewer refused.
    pub async fn context_messages(
        &self,
        scope: &MemoryScope,
        window: ContextWindow,
    ) -> Result<Vec<Message>> {
        scope.key(self).await?;
        let thread = scope
            .thread_id
            .as_deref()
            .ok_or_else(|| Error::Invalid("message window requires thread scope".into()))?;
        if window.last_messages == 0 && window.max_chars == 0 {
            return Ok(Vec::new());
        }
        if window.last_messages == 0 || window.max_chars == 0 {
            return Err(Error::Invalid("invalid message window parameters".into()));
        }
        let limit = i64::try_from(window.last_messages)
            .map_err(|_| Error::Invalid("invalid message window parameters".into()))?;
        let mut rows =
            sqlx::query("SELECT data FROM messages WHERE thread_id=? AND json_extract(data,'$.withheld') IS NULL ORDER BY rowid DESC LIMIT ?")
                .bind(thread)
                .bind(limit)
                .fetch(&self.inner.pool);
        let mut messages = Vec::new();
        let mut budget = WindowBudget::new(window.max_chars);
        while let Some(row) = rows.try_next().await? {
            let message: Message = crate::runtime::decode(row.get(0))?;
            if !budget.admit(&message.content)? {
                if messages.is_empty() {
                    return Err(Error::ContextBudgetExceeded);
                }
                break;
            }
            messages.push(message);
        }
        messages.reverse();
        Ok(messages)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn plain_text_names_images_and_keeps_other_json() {
        let image = json!({"type": "image", "data": "aGVsbG8=", "media_type": "image/png"});
        let text = json!({"type": "text", "text": "look"});
        for (content, expected) in [
            (json!("hi"), ("hi", 0)),
            (json!([text, image, image]), ("look\n[image]\n[image]", 2)),
            (json!({"type": "image"}), (r#"{"type":"image"}"#, 0)),
            (json!([1, 2]), ("[1,2]", 0)),
            (json!([]), ("[]", 0)),
        ] {
            assert_eq!(plain_text(&content), (expected.0.to_owned(), expected.1));
        }
    }

    #[test]
    fn a_window_counts_an_image_once_and_never_above_its_length() {
        let image =
            |bytes: usize| json!([{"type": "image", "data": "A".repeat(bytes), "media_type": "x"}]);
        let mut budget = WindowBudget::new(IMAGE_CHARS + 100);
        assert!(budget.admit(&image(1_000_000)).unwrap());
        assert_eq!(budget.chars, IMAGE_CHARS);
        assert!(
            budget.admit(&image(10)).unwrap(),
            "a tiny image costs little"
        );
        assert!(!budget.admit(&image(1_000)).unwrap());
        // Text keeps its length, quotes included, and a refused message costs nothing.
        let left = budget.max_chars - budget.chars;
        assert!(budget.admit(&json!("a".repeat(left - 2))).unwrap());
        assert_eq!(budget.chars, budget.max_chars);
    }

    fn policy() -> WorkingMemoryPolicy {
        WorkingMemoryPolicy {
            id: "profile".into(),
            version: "1".into(),
            template: Some(r#"{"name":""}"#.into()),
            schema: Some(json!({
                "type":"object", "required":["name"],
                "properties":{"name":{"type":"string"}},
                "additionalProperties":false
            })),
        }
    }

    #[test]
    fn policy_checks_template_schema_and_redacts_private_values() {
        let mut policy = policy();
        policy.validate().unwrap();
        policy.validate_content(r#"{"name":"中文"}"#).unwrap();
        for content in [r#"{"name":12,"private":"secret"}"#, "secret"] {
            let error = policy.validate_content(content).unwrap_err();
            assert!(!error.to_string().contains("secret"));
        }
        policy.template = Some(r#"{"name":42}"#.into());
        assert!(policy.validate().is_err());
        policy.template = None;
        policy.schema = Some(json!({"$ref":"https://example.invalid/private-secret"}));
        let error = policy.validate().unwrap_err();
        assert!(!error.to_string().contains("private-secret"));
        policy.schema = None;
        policy.id.clear();
        assert!(policy.validate().is_err());
    }

    #[test]
    fn text_template_without_schema_accepts_plain_text() {
        let policy = WorkingMemoryPolicy {
            id: "notes".into(),
            version: "1".into(),
            template: Some("# User Preferences\n".into()),
            schema: None,
        };
        policy.validate().unwrap();
        policy.validate_content("arbitrary plain text").unwrap();
        assert_eq!(
            serde_json::from_value::<WorkingMemoryPolicy>(serde_json::to_value(&policy).unwrap())
                .unwrap(),
            policy
        );
    }

    #[tokio::test]
    async fn schema_only_is_frozen_and_legacy_snapshot_keeps_unconstrained_behavior() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        let mut policy = policy();
        policy.template = None;
        registry
            .register_working_memory_policy(policy.clone())
            .unwrap();
        registry
            .set_working_memory_policy(
                WorkingMemoryTarget::Thread,
                WorkingMemoryPolicyRef {
                    id: policy.id.clone(),
                    version: policy.version.clone(),
                },
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("schema.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let scope = MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: Some(thread.id.clone()),
        };
        assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
        let mut tx = runtime.write_tx().await.unwrap();
        let snapshot = snapshot_in_tx(tx.db(), &thread, &runtime.inner.registry)
            .await
            .unwrap();
        assert_eq!(snapshot[0]["revision"], 0);
        assert_eq!(snapshot[0]["content"], "");
        assert_eq!(
            snapshot[0]["policy"],
            serde_json::to_value(&policy).unwrap()
        );
        sqlx::query("INSERT INTO run_contexts(run_id,history,memory_snapshot,retrieval_snapshot) VALUES ('schema-run','[]',?,'[]')")
            .bind(serde_json::to_string(&snapshot).unwrap()).execute(tx.db()).await.unwrap();
        assert!(
            update_for_run_in_tx(
                tx.db(),
                &"schema-run".into(),
                Some(&thread),
                &scope,
                0,
                "plain text"
            )
            .await
            .is_err()
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM working_memory")
                .fetch_one(tx.db())
                .await
                .unwrap(),
            0
        );
        sqlx::query("UPDATE run_contexts SET memory_snapshot='[]' WHERE run_id='schema-run'")
            .execute(tx.db())
            .await
            .unwrap();
        let memory = update_for_run_in_tx(
            tx.db(),
            &"schema-run".into(),
            Some(&thread),
            &scope,
            0,
            "legacy text",
        )
        .await
        .unwrap();
        assert_eq!(memory.revision, 1);
        drop(tx);
        assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    }

    #[test]
    fn context_window_reads_legacy_name_and_writes_last_messages() {
        let old: ContextWindow = serde_json::from_value(json!({
            "max_messages": 7,
            "max_chars": 90
        }))
        .unwrap();
        assert_eq!(old.last_messages, 7);
        assert_eq!(
            serde_json::to_value(old).unwrap(),
            json!({"last_messages": 7, "max_chars": 90})
        );
        assert_eq!(
            serde_json::from_value::<ContextWindow>(json!({})).unwrap(),
            ContextWindow::default()
        );
        for value in [
            json!({"max_messages": 7, "last_messages": 7, "max_chars": 90}),
            json!({"max_messages": null, "last_messages": 7, "max_chars": 90}),
            json!({"last_messages": null, "max_messages": 7, "max_chars": 90}),
        ] {
            assert!(serde_json::from_value::<ContextWindow>(value).is_err());
        }
    }

    fn message(text: &str) -> Message {
        Message {
            id: String::new(),
            thread_id: "".into(),
            run_id: "".into(),
            role: "user".into(),
            content: json!(text),
            created_at: String::new(),
        }
    }

    #[test]
    fn window_is_contiguous_and_rejects_oversized_latest_message() {
        let messages = vec![message("older"), message("longer"), message("a")];
        let selected = window_messages(
            messages.clone(),
            ContextWindow {
                last_messages: 3,
                max_chars: 4,
            },
        )
        .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].content, json!("a"));
        assert!(
            window_messages(
                messages.clone(),
                ContextWindow {
                    last_messages: 1,
                    max_chars: 2
                }
            )
            .is_err()
        );
        assert!(
            window_messages(
                messages.clone(),
                ContextWindow {
                    last_messages: 0,
                    max_chars: 1
                }
            )
            .is_err()
        );
        assert!(
            window_messages(
                messages,
                ContextWindow {
                    last_messages: 0,
                    max_chars: 0
                }
            )
            .unwrap()
            .is_empty()
        );
    }
    #[tokio::test]
    async fn transaction_update_obeys_rollback_cas_and_scope() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), crate::Registry::new())
            .await
            .unwrap();
        let thread = runtime
            .create_thread(None, Some("owner".into()))
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: "owner".into(),
            thread_id: Some(thread.id.clone()),
        };
        let other = MemoryScope {
            resource_id: "other".into(),
            thread_id: Some(thread.id.clone()),
        };
        let mut tx = runtime.write_tx().await.unwrap();
        assert!(
            update_in_tx(tx.db(), Some(&thread), &other, 0, "invalid")
                .await
                .is_err()
        );
        update_in_tx(tx.db(), Some(&thread), &scope, 0, "rolled back")
            .await
            .unwrap();
        drop(tx);
        assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
        let mut tx = runtime.write_tx().await.unwrap();
        update_in_tx(tx.db(), Some(&thread), &scope, 0, "committed")
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let mut tx = runtime.write_tx().await.unwrap();
        assert!(matches!(
            update_in_tx(tx.db(), Some(&thread), &scope, 0, "stale").await,
            Err(Error::Conflict(_))
        ));
        drop(tx);
        assert_eq!(
            runtime
                .get_working_memory(&scope)
                .await
                .unwrap()
                .unwrap()
                .content,
            "committed"
        );
    }
}
