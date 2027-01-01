//! Agent config drafts and immutable published records.
use crate::{AgentDefinition, DefinitionKind, DefinitionRef, Error, Registry, Result, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};
use std::collections::HashSet;

/// Exact reference to a host-registered model handle.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
pub struct ModelRef {
    pub id: String,
    pub version: String,
}

/// Credential-free model source info; `available` only indicates the host has configured it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ModelSource {
    pub reference: ModelRef,
    pub name: String,
    pub provider: String,
    pub model: String,
    pub available: bool,
}

/// Agent config without credentials or network endpoints; legacy fields are accepted only during deserialization.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct AgentConfig {
    pub model_ref: ModelRef,
    pub instructions: String,
    pub tool_refs: Vec<DefinitionRef>,
    /// Host-authorized, frozen sub-agent bindings; models can only supply task text.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub delegates: Vec<crate::delegation::DelegateBinding>,
    pub max_steps: usize,
    pub model_settings: crate::ModelSettings,
    pub structured_output: Option<crate::StructuredOutput>,
    pub ruza_max_output_retries: usize,
    /// Additional candidate review retries allowed within the same logical model turn.
    #[serde(skip_serializing_if = "is_zero")]
    pub max_processor_retries: usize,
    pub input_processors: Vec<crate::processors::ProcessorRef>,
    pub output_processors: Vec<crate::processors::ProcessorRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_result_processors: Vec<crate::processors::ProcessorRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub llm_response_processors: Vec<crate::processors::ProcessorRef>,
    /// Token budget for each model request; older tool output is elided to stay within it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_budget: Option<crate::ContextBudget>,
    /// Reuse of model replies to identical requests; off when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_cache: Option<crate::ResponseCache>,
}

impl<'de> Deserialize<'de> for AgentConfig {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyLimits {
            max_turns: usize,
            model_timeout_ms: u64,
            max_output_tokens: u64,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            model_ref: ModelRef,
            instructions: String,
            tool_refs: Vec<DefinitionRef>,
            #[serde(default)]
            delegates: Vec<crate::delegation::DelegateBinding>,
            #[serde(default = "crate::options::default_max_steps")]
            max_steps: usize,
            #[serde(default)]
            model_settings: crate::ModelSettings,
            #[serde(default)]
            structured_output: Option<crate::StructuredOutput>,
            #[serde(default)]
            ruza_max_output_retries: usize,
            #[serde(default)]
            max_processor_retries: usize,
            #[serde(default)]
            input_processors: Vec<crate::processors::ProcessorRef>,
            #[serde(default)]
            output_processors: Vec<crate::processors::ProcessorRef>,
            #[serde(default)]
            tool_result_processors: Vec<crate::processors::ProcessorRef>,
            #[serde(default)]
            llm_response_processors: Vec<crate::processors::ProcessorRef>,
            #[serde(default)]
            context_budget: Option<crate::ContextBudget>,
            #[serde(default)]
            response_cache: Option<crate::ResponseCache>,
        }
        let mut value = Value::deserialize(deserializer)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| serde::de::Error::custom("agent config must be an object"))?;
        if object.contains_key("limits")
            && (object.contains_key("max_steps") || object.contains_key("model_settings"))
            || ["output_schema", "output_retries"]
                .iter()
                .any(|key| object.contains_key(*key))
                && ["structured_output", "ruza_max_output_retries"]
                    .iter()
                    .any(|key| object.contains_key(*key))
        {
            return Err(serde::de::Error::custom(
                "agent config contains duplicate legacy and new options",
            ));
        }
        if let Some(limits) = object.remove("limits") {
            let limits: LegacyLimits =
                serde_json::from_value(limits).map_err(serde::de::Error::custom)?;
            object.insert("max_steps".into(), serde_json::json!(limits.max_turns));
            object.insert("model_settings".into(), serde_json::json!({"max_output_tokens":limits.max_output_tokens,"timeout":{"step_ms":limits.model_timeout_ms}}));
        }
        if let Some(schema) = object.remove("output_schema") {
            object.insert(
                "structured_output".into(),
                if schema.is_null() {
                    Value::Null
                } else {
                    serde_json::json!({"schema":schema})
                },
            );
        }
        if let Some(retries) = object.remove("output_retries") {
            object.insert("ruza_max_output_retries".into(), retries);
        }
        let fields: Fields = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Self {
            model_ref: fields.model_ref,
            instructions: fields.instructions,
            tool_refs: fields.tool_refs,
            delegates: fields.delegates,
            max_steps: fields.max_steps,
            model_settings: fields.model_settings,
            structured_output: fields.structured_output,
            ruza_max_output_retries: fields.ruza_max_output_retries,
            max_processor_retries: fields.max_processor_retries,
            input_processors: fields.input_processors,
            output_processors: fields.output_processors,
            tool_result_processors: fields.tool_result_processors,
            llm_response_processors: fields.llm_response_processors,
            context_budget: fields.context_budget,
            response_cache: fields.response_cache,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct AgentDraft {
    pub id: String,
    pub revision: u64,
    pub config: AgentConfig,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct PublishedAgentConfig {
    pub reference: DefinitionRef,
    pub source_revision: u64,
    pub config: AgentConfig,
    pub created_at: String,
}

/// Draft dry-run request; thread and resource are created in isolation by the runtime.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentPreviewRequest {
    pub request_id: String,
    pub expected_revision: u64,
    pub input: String,
    #[serde(default = "empty_request_context")]
    pub request_context: Value,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

fn empty_request_context() -> Value {
    serde_json::json!({})
}

impl AgentPreviewRequest {
    pub fn new(
        request_id: impl Into<String>,
        expected_revision: u64,
        input: impl Into<String>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            expected_revision,
            input: input.into(),
            request_context: empty_request_context(),
        }
    }
}

/// Result of an executed dry-run; subsequent approvals, events, and recovery use its run ID.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct AgentPreview {
    pub source_revision: u64,
    pub thread: crate::Thread,
    pub run: crate::Run,
}

impl AgentConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.model_ref.id.is_empty()
            || self.model_ref.version.is_empty()
            || self.max_steps == 0
            || self.max_steps > crate::agent::MAX_AGENT_STEPS
            || self.model_settings.timeout.step_ms == 0
            || self.model_settings.max_output_tokens == 0
        {
            return Err(Error::Invalid(
                "invalid model reference and execution limits".into(),
            ));
        }
        self.model_settings.validate()?;
        if let Some(budget) = &self.context_budget {
            budget.validate()?;
        }
        if let Some(cache) = &self.response_cache {
            cache.validate()?;
        }
        let mut ids = HashSet::new();
        for reference in &self.tool_refs {
            if reference.kind != DefinitionKind::Tool
                || reference.id.is_empty()
                || reference.version.is_empty()
                || !ids.insert(&reference.id)
            {
                return Err(Error::Invalid("invalid or duplicate tool reference".into()));
            }
        }
        if let Some(output) = &self.structured_output {
            crate::schema::compile(&output.schema)?;
        }
        crate::registry::validate_agent_delegates(
            &self.delegates,
            self.tool_refs.iter().map(|reference| reference.id.as_str()),
        )?;
        Ok(())
    }
}

fn revision(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| Error::Internal("invalid config revision".into()))
}

/// Must be called while the caller holds the write gate and a transaction.
pub(crate) async fn save_draft_in_tx(
    db: &mut SqliteConnection,
    id: &str,
    expected_revision: u64,
    config: &AgentConfig,
) -> Result<AgentDraft> {
    if id.is_empty() {
        return Err(Error::Invalid("agent ID cannot be empty".into()));
    }
    config.validate()?;
    let next = expected_revision
        .checked_add(1)
        .and_then(|v| i64::try_from(v).ok())
        .ok_or_else(|| Error::Invalid("config revision overflow".into()))?;
    let expected = i64::try_from(expected_revision)
        .map_err(|_| Error::Invalid("config revision overflow".into()))?;
    let time = crate::runtime::now();
    let data = crate::runtime::encode(config)?;
    let changed = if expected == 0 {
        sqlx::query("INSERT OR IGNORE INTO agent_config_drafts(id,revision,config,updated_at) VALUES(?,?,?,?)")
            .bind(id).bind(next).bind(data).bind(&time).execute(&mut *db).await?.rows_affected()
    } else {
        sqlx::query("UPDATE agent_config_drafts SET revision=?,config=?,updated_at=? WHERE id=? AND revision=?")
            .bind(next).bind(data).bind(&time).bind(id).bind(expected).execute(&mut *db).await?.rows_affected()
    };
    if changed != 1 {
        return Err(Error::Conflict("draft revision conflict".into()));
    }
    Ok(AgentDraft {
        id: id.into(),
        revision: revision(next)?,
        config: config.clone(),
        updated_at: time,
    })
}

pub(crate) async fn get_draft(db: &mut SqliteConnection, id: &str) -> Result<Option<AgentDraft>> {
    let row = sqlx::query("SELECT revision,config,updated_at FROM agent_config_drafts WHERE id=?")
        .bind(id)
        .fetch_optional(db)
        .await?;
    row.map(|row| {
        Ok(AgentDraft {
            id: id.into(),
            revision: revision(row.get(0))?,
            config: crate::runtime::decode(row.get(1))?,
            updated_at: row.get(2),
        })
    })
    .transpose()
}

pub(crate) async fn get_published(
    db: &mut SqliteConnection,
    reference: &DefinitionRef,
) -> Result<Option<PublishedAgentConfig>> {
    if reference.kind != DefinitionKind::Agent {
        return Ok(None);
    }
    let row = sqlx::query("SELECT source_revision,config,created_at FROM agent_config_versions WHERE id=? AND version=?")
        .bind(&reference.id).bind(&reference.version).fetch_optional(db).await?;
    row.map(|row| {
        Ok(PublishedAgentConfig {
            reference: reference.clone(),
            source_revision: revision(row.get(0))?,
            config: crate::runtime::decode(row.get(1))?,
            created_at: row.get(2),
        })
    })
    .transpose()
}

/// Callers verify host model handle availability in the same write transaction and wire into the unified resolver before committing.
pub(crate) async fn publish_in_tx(
    db: &mut SqliteConnection,
    registry: &Registry,
    id: &str,
    expected_revision: u64,
    model_available: impl FnOnce(&ModelRef) -> bool,
) -> Result<DefinitionRef> {
    let draft = get_draft(&mut *db, id)
        .await?
        .ok_or_else(|| Error::NotFound("draft does not exist".into()))?;
    if draft.revision != expected_revision {
        return Err(Error::Conflict("draft revision conflict".into()));
    }
    draft.config.validate()?;
    registry.validate_agent_processors(
        &draft.config.input_processors,
        &draft.config.output_processors,
        &draft.config.tool_result_processors,
        &draft.config.llm_response_processors,
        draft.config.ruza_max_output_retries,
    )?;
    if !model_available(&draft.config.model_ref) {
        return Err(Error::Conflict("model source is unavailable".into()));
    }
    for reference in &draft.config.tool_refs {
        if registry
            .tool_version(&reference.id, &reference.version)
            .is_none()
        {
            return Err(Error::Conflict("tool version is unavailable".into()));
        }
    }
    let reference = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: id.into(),
        version: format!("cfg-{expected_revision}"),
    };
    if registry.has_version(&reference) {
        return Err(Error::Conflict(
            "agent version is already registered by host".into(),
        ));
    }
    if let Some(existing) = get_published(&mut *db, &reference).await? {
        if existing.source_revision != expected_revision || existing.config != draft.config {
            return Err(Error::Conflict("published version content conflict".into()));
        }
        return Ok(reference);
    }
    let revision = i64::try_from(expected_revision)
        .map_err(|_| Error::Invalid("config revision overflow".into()))?;
    sqlx::query("INSERT INTO agent_config_versions(id,version,source_revision,config,created_at) VALUES(?,?,?,?,?)")
        .bind(id).bind(&reference.version).bind(revision).bind(crate::runtime::encode(&draft.config)?)
        .bind(crate::runtime::now()).execute(&mut *db).await?;
    sqlx::query("INSERT INTO agent_config_current(id,version) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET version=excluded.version")
        .bind(id).bind(&reference.version).execute(db).await?;
    Ok(reference)
}

impl Runtime {
    /// Atomically freezes the specified draft revision and launches it in an isolated thread without altering published content or the `current` pointer.
    pub async fn preview_agent(
        &self,
        id: &str,
        request: AgentPreviewRequest,
    ) -> Result<AgentPreview> {
        self.start_preview(id, request).await
    }

    /// Reads the draft; drafts do not alter published versions.
    pub async fn get_agent_draft(&self, id: &str) -> Result<Option<AgentDraft>> {
        if self.inner.registry.has_static_agent_id(id) {
            return Err(Error::Conflict(
                "host-registered agent is not editable".into(),
            ));
        }
        let mut db = self.inner.pool.acquire().await?;
        get_draft(&mut db, id).await
    }

    /// Saves the draft using revision CAS; zero creates a new draft.
    pub async fn save_agent_draft(
        &self,
        id: &str,
        expected_revision: u64,
        config: AgentConfig,
    ) -> Result<AgentDraft> {
        if self.inner.registry.has_static_agent_id(id) {
            return Err(Error::Conflict(
                "host-registered agent is not editable".into(),
            ));
        }
        let mut tx = self.write_tx().await?;
        let draft = save_draft_in_tx(tx.db(), id, expected_revision, &config).await?;
        tx.commit().await?;
        Ok(draft)
    }

    /// Publishes an immutable version of the draft and updates the `current` pointer in the same transaction.
    pub async fn publish_agent_config(
        &self,
        id: &str,
        expected_revision: u64,
    ) -> Result<DefinitionRef> {
        if self.inner.registry.has_static_agent_id(id) {
            return Err(Error::Conflict(
                "host-registered agent is not editable".into(),
            ));
        }
        let mut tx = self.write_tx().await?;
        let reference = publish_in_tx(
            tx.db(),
            &self.inner.registry,
            id,
            expected_revision,
            |model| self.model_available(model),
        )
        .await?;
        tx.commit().await?;
        Ok(reference)
    }

    /// Reads an immutable version by exact reference.
    pub async fn get_published_agent(
        &self,
        reference: &DefinitionRef,
    ) -> Result<Option<PublishedAgentConfig>> {
        let mut db = self.inner.pool.acquire().await?;
        get_published(&mut db, reference).await
    }

    /// Reads the persisted `current` config reference for binding on initial admission.
    pub(crate) async fn current_agent_config_ref(&self, id: &str) -> Result<Option<DefinitionRef>> {
        let version: Option<String> =
            sqlx::query_scalar("SELECT version FROM agent_config_current WHERE id=?")
                .bind(id)
                .fetch_optional(&self.inner.pool)
                .await?;
        Ok(version.map(|version| DefinitionRef {
            kind: DefinitionKind::Agent,
            id: id.into(),
            version,
        }))
    }

    /// Retrieves the tool version pinned at publish time without depending on the host's current version.
    pub(crate) async fn published_agent_bindings(
        &self,
        reference: &DefinitionRef,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        let mut db = self.inner.pool.acquire().await?;
        let config = agent_execution_config(&mut db, reference).await?;
        Ok(config
            .tool_refs
            .into_iter()
            .map(|r| (r.id, r.version))
            .collect())
    }

    /// Generates a complete, redacted execution snapshot for recovery verification.
    pub(crate) async fn published_agent_snapshot(
        &self,
        reference: &DefinitionRef,
    ) -> Result<Value> {
        let mut db = self.inner.pool.acquire().await?;
        let config = agent_execution_config(&mut db, reference).await?;
        self.agent_config_snapshot(reference, &config)
    }

    /// Generates a snapshot from an immutable config record, shared by admission transactions and recovery verification.
    pub(crate) fn agent_config_snapshot(
        &self,
        reference: &DefinitionRef,
        config: &AgentConfig,
    ) -> Result<Value> {
        let agent = self.agent_config_definition(reference, config)?;
        let tools = config
            .tool_refs
            .iter()
            .map(|r| {
                self.inner
                    .registry
                    .tool_version(&r.id, &r.version)
                    .ok_or_else(|| Error::Conflict("tool definition version not found".into()))?
                    .snapshot()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut snapshot = serde_json::json!({"id":agent.id,"version":agent.version,
            "model":crate::agent::agent_model_snapshot(&agent.model),
            "model_ref":config.model_ref,
            "instructions":agent.instructions,"max_steps":agent.max_steps,
            "model_settings":agent.model_settings,"structured_output":agent.structured_output,
            "ruza_max_output_retries":agent.ruza_max_output_retries,"input_processors":self.inner.registry.processors.snapshot(&agent.input_processors)?,"output_processors":self.inner.registry.processors.snapshot(&agent.output_processors)?,"tools":tools});
        if agent.max_processor_retries > 0 {
            snapshot["max_processor_retries"] = serde_json::json!(agent.max_processor_retries);
        }
        if agent.max_concurrent_tools != crate::agent::DEFAULT_MAX_CONCURRENT_TOOLS {
            snapshot["max_concurrent_tools"] = serde_json::json!(agent.max_concurrent_tools);
        }
        if !agent.tool_result_processors.is_empty() {
            snapshot["tool_result_processors"] = serde_json::to_value(
                self.inner
                    .registry
                    .processors
                    .snapshot(&agent.tool_result_processors)?,
            )?;
        }
        if !agent.llm_response_processors.is_empty() {
            snapshot["llm_response_processors"] = serde_json::to_value(
                self.inner
                    .registry
                    .processors
                    .snapshot(&agent.llm_response_processors)?,
            )?;
        }
        if !agent.delegates.is_empty() {
            snapshot["delegates"] = serde_json::to_value(&agent.delegates)?;
        }
        if let Some(budget) = &agent.context_budget {
            snapshot["context_budget"] = serde_json::to_value(budget)?;
        }
        if let Some(cache) = &agent.response_cache {
            snapshot["response_cache"] = serde_json::to_value(cache)?;
        }
        Ok(snapshot)
    }

    /// Resolves a published config into the definition used by the agent driver.
    pub(crate) async fn materialize_agent_config(
        &self,
        reference: &DefinitionRef,
    ) -> Result<AgentDefinition> {
        let mut db = self.inner.pool.acquire().await?;
        self.materialize_agent_config_in_tx(&mut db, reference)
            .await
    }

    /// Reads uncommitted dry-run records using the caller's transaction so admission content is visible before commit.
    pub(crate) async fn materialize_agent_config_in_tx(
        &self,
        db: &mut SqliteConnection,
        reference: &DefinitionRef,
    ) -> Result<AgentDefinition> {
        let config = agent_execution_config(db, reference).await?;
        self.agent_config_definition(reference, &config)
    }

    /// Builds a definition strictly from the specified config and exact dependency versions, without reading drafts or `current` pointers.
    pub(crate) fn agent_config_definition(
        &self,
        reference: &DefinitionRef,
        config: &AgentConfig,
    ) -> Result<AgentDefinition> {
        if reference.kind != DefinitionKind::Agent {
            return Err(Error::Invalid("target is not an agent".into()));
        }
        config.validate()?;
        self.inner.registry.validate_agent_processors(
            &config.input_processors,
            &config.output_processors,
            &config.tool_result_processors,
            &config.llm_response_processors,
            config.ruza_max_output_retries,
        )?;
        if !self.model_available(&config.model_ref) {
            return Err(Error::Conflict("model source is unavailable".into()));
        }
        let model = self
            .model_version(&config.model_ref)
            .ok_or_else(|| Error::Conflict("model source is unavailable".into()))?;
        for tool in &config.tool_refs {
            if self
                .inner
                .registry
                .tool_version(&tool.id, &tool.version)
                .is_none()
            {
                return Err(Error::Conflict("tool version is unavailable".into()));
            }
        }
        Ok(AgentDefinition {
            id: reference.id.clone(),
            version: reference.version.clone(),
            model,
            instructions: config.instructions.clone(),
            tools: config
                .tool_refs
                .iter()
                .map(|tool| tool.id.clone())
                .collect(),
            delegates: config.delegates.clone(),
            delegate_descriptions: Default::default(),
            max_steps: config.max_steps,
            max_concurrent_tools: crate::agent::DEFAULT_MAX_CONCURRENT_TOOLS,
            model_settings: config.model_settings.clone(),
            structured_output: config.structured_output.clone(),
            ruza_max_output_retries: config.ruza_max_output_retries,
            max_processor_retries: config.max_processor_retries,
            input_processors: config.input_processors.clone(),
            output_processors: config.output_processors.clone(),
            tool_result_processors: config.tool_result_processors.clone(),
            llm_response_processors: config.llm_response_processors.clone(),
            context_budget: config.context_budget,
            response_cache: config.response_cache,
            fallback_models: Vec::new(),
            tool_search: None,
        })
    }
}

async fn agent_execution_config(
    db: &mut SqliteConnection,
    reference: &DefinitionRef,
) -> Result<AgentConfig> {
    if reference.kind != DefinitionKind::Agent {
        return Err(Error::Invalid("target is not an agent".into()));
    }
    if reference.version.starts_with("preview-") {
        let config: Option<String> =
            sqlx::query_scalar("SELECT config FROM agent_previews WHERE id=? AND version=?")
                .bind(&reference.id)
                .bind(&reference.version)
                .fetch_optional(db)
                .await?;
        return config
            .map(|config| crate::runtime::decode(&config))
            .transpose()?
            .ok_or_else(|| Error::Conflict("dry-run config payload does not exist".into()));
    }
    get_published(db, reference)
        .await?
        .map(|published| published.config)
        .ok_or_else(|| Error::Conflict("published agent version does not exist".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    fn config() -> AgentConfig {
        AgentConfig {
            model_ref: ModelRef {
                id: "model".into(),
                version: "1".into(),
            },
            instructions: "hello".into(),
            tool_refs: vec![],
            delegates: Vec::new(),
            max_steps: 2,
            model_settings: crate::ModelSettings {
                max_output_tokens: 100,
                timeout: crate::ModelTimeoutSettings { step_ms: 1000 },
                temperature: None,
                top_p: None,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: Vec::new(),
            output_processors: Vec::new(),
            tool_result_processors: Vec::new(),
            llm_response_processors: Vec::new(),
            context_budget: None,
            response_cache: None,
        }
    }

    async fn database() -> SqliteConnection {
        let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        for ddl in [
            "CREATE TABLE agent_config_drafts(id TEXT PRIMARY KEY,revision INTEGER NOT NULL,config TEXT NOT NULL,updated_at TEXT NOT NULL)",
            "CREATE TABLE agent_config_versions(id TEXT NOT NULL,version TEXT NOT NULL,source_revision INTEGER NOT NULL,config TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(id,version))",
            "CREATE TABLE agent_config_current(id TEXT PRIMARY KEY,version TEXT NOT NULL)",
        ] {
            sqlx::query(ddl).execute(&mut db).await.unwrap();
        }
        db
    }

    #[tokio::test]
    async fn draft_cas_and_immutable_publications() {
        let mut db = database().await;
        let first = config();
        save_draft_in_tx(&mut db, "a", 0, &first).await.unwrap();
        assert!(matches!(
            save_draft_in_tx(&mut db, "a", 0, &first).await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            publish_in_tx(&mut db, &Registry::new(), "a", 1, |_| false).await,
            Err(Error::Conflict(_))
        ));
        let v1 = publish_in_tx(&mut db, &Registry::new(), "a", 1, |_| true)
            .await
            .unwrap();
        assert_eq!(v1.version, "cfg-1");
        assert_eq!(
            publish_in_tx(&mut db, &Registry::new(), "a", 1, |_| true)
                .await
                .unwrap(),
            v1
        );
        let mut second = first.clone();
        second.instructions = "changed".into();
        save_draft_in_tx(&mut db, "a", 1, &second).await.unwrap();
        assert_eq!(
            get_published(&mut db, &v1).await.unwrap().unwrap().config,
            first
        );
        let v2 = publish_in_tx(&mut db, &Registry::new(), "a", 2, |_| true)
            .await
            .unwrap();
        assert_eq!(v2.version, "cfg-2");
        let current: String =
            sqlx::query_scalar("SELECT version FROM agent_config_current WHERE id='a'")
                .fetch_one(&mut db)
                .await
                .unwrap();
        assert_eq!(current, "cfg-2");
    }

    #[tokio::test]
    async fn config_snapshots_preserve_legacy_processors_and_pin_declared_stages() {
        use crate::processors::{ProcessorRef, ProcessorStage};

        let dir = tempfile::tempdir().unwrap();
        let mut snapshots = Vec::new();
        for (index, stages) in [
            None,
            Some(vec![ProcessorStage::InputStep]),
            Some(vec![ProcessorStage::InputStep, ProcessorStage::LlmRequest]),
        ]
        .into_iter()
        .enumerate()
        {
            let mut registry = Registry::new();
            registry
                .register_model_source(
                    ModelRef {
                        id: "model".into(),
                        version: "1".into(),
                    },
                    "offline model",
                    crate::AgentModel::TestPending,
                )
                .unwrap();
            match stages {
                None => registry.register_processor(
                    "processor",
                    "1",
                    serde_json::json!({"type":"object"}),
                    |_, value, _| Ok(value),
                ),
                Some(stages) => registry.register_processor_stages(
                    "processor",
                    "1",
                    stages,
                    serde_json::json!({"type":"object"}),
                    |_, value, _| Ok(value),
                ),
            }
            .unwrap();
            let runtime =
                Runtime::open(dir.path().join(format!("stages-{index}.sqlite")), registry)
                    .await
                    .unwrap();
            let mut config = config();
            config.input_processors =
                vec![ProcessorRef::new("processor", "1", serde_json::json!({}))];
            runtime.save_agent_draft("stored", 0, config).await.unwrap();
            let reference = runtime.publish_agent_config("stored", 1).await.unwrap();
            snapshots.push(runtime.published_agent_snapshot(&reference).await.unwrap());
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
        assert!(snapshots[0]["input_processors"][0].get("stages").is_none());
        assert_eq!(
            snapshots[1]["input_processors"][0]["stages"],
            serde_json::json!(["input_step"])
        );
        assert_eq!(
            snapshots[2]["input_processors"][0]["stages"],
            serde_json::json!(["input_step", "llm_request"])
        );
        let normalized = snapshots
            .into_iter()
            .map(crate::runtime::normalize_definition_snapshot)
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_ne!(
            normalized[0], normalized[1],
            "new stage must not be treated as legacy capability"
        );
        assert_ne!(
            normalized[1], normalized[2],
            "stage change within the same version must conflict"
        );
    }

    #[tokio::test]
    async fn output_step_configuration_keeps_structured_retry_and_pins_snapshot_stages() {
        use crate::processors::{OutputStepDecision, ProcessorRef, ProcessorStage};

        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_model_source(
                ModelRef {
                    id: "model".into(),
                    version: "1".into(),
                },
                "offline model",
                crate::AgentModel::TestPending,
            )
            .unwrap();
        registry
            .processors_mut()
            .register_output_step(
                "review",
                "1",
                serde_json::json!({"type":"object"}),
                |_, _, _| async { Ok(OutputStepDecision::Accept) },
            )
            .unwrap();
        registry
            .register_processor_stages(
                "final",
                "1",
                [ProcessorStage::Output],
                serde_json::json!({"type":"object"}),
                |_, value, _| Ok(value),
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("stages.sqlite"), registry)
            .await
            .unwrap();
        let mut config = config();
        config.max_processor_retries = 2;
        config.ruza_max_output_retries = 1;
        config.structured_output = Some(crate::StructuredOutput {
            schema: serde_json::json!({"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}),
            strict: false,
        });
        config.output_processors = vec![ProcessorRef::new("review", "1", serde_json::json!({}))];
        runtime
            .save_agent_draft("stored", 0, config.clone())
            .await
            .unwrap();
        let reference = runtime.publish_agent_config("stored", 1).await.unwrap();
        let snapshot = runtime.published_agent_snapshot(&reference).await.unwrap();
        assert_eq!(snapshot["max_processor_retries"], serde_json::json!(2));
        assert_eq!(
            snapshot["output_processors"][0]["stages"],
            serde_json::json!(["output_step"])
        );
        let materialized = runtime
            .agent_config_definition(&reference, &config)
            .unwrap();
        assert_eq!(materialized.max_processor_retries, 2);
        assert_eq!(materialized.ruza_max_output_retries, 1);
        assert_eq!(materialized.structured_output, config.structured_output);

        config
            .output_processors
            .push(ProcessorRef::new("final", "1", serde_json::json!({})));
        assert!(matches!(
            runtime.agent_config_definition(&reference, &config),
            Err(Error::Invalid(_))
        ));
        runtime
            .save_agent_draft("stored", 1, config.clone())
            .await
            .unwrap();
        assert!(matches!(
            runtime.publish_agent_config("stored", 2).await,
            Err(Error::Invalid(_))
        ));
        config.ruza_max_output_retries = 0;
        runtime.save_agent_draft("stored", 2, config).await.unwrap();
        let mixed = runtime.publish_agent_config("stored", 3).await.unwrap();
        let snapshot = runtime.published_agent_snapshot(&mixed).await.unwrap();
        assert_eq!(
            snapshot["output_processors"][0]["stages"],
            serde_json::json!(["output_step"])
        );
        assert_eq!(
            snapshot["output_processors"][1]["stages"],
            serde_json::json!(["output"])
        );
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn zero_retry_budget_keeps_native_description_hash_identical_to_legacy_snapshot() {
        use crate::processors::ProcessorRef;

        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_processor(
                "legacy",
                "1",
                serde_json::json!({"type":"object"}),
                |_, value, _| Ok(value),
            )
            .unwrap();
        registry
            .register_model_source(
                ModelRef {
                    id: "model".into(),
                    version: "1".into(),
                },
                "offline model",
                crate::AgentModel::TestPending,
            )
            .unwrap();
        let mut config = config();
        config.input_processors = vec![ProcessorRef::new("legacy", "1", serde_json::json!({}))];
        let mut agent = AgentDefinition::new("static", "1", crate::AgentModel::TestPending);
        agent.instructions = config.instructions.clone();
        agent.max_steps = config.max_steps;
        agent.model_settings = config.model_settings.clone();
        agent.input_processors = config.input_processors.clone();
        registry.register_agent(agent).unwrap();
        let runtime = Runtime::open(dir.path().join("native-hash.sqlite"), registry)
            .await
            .unwrap();
        runtime
            .save_agent_draft("stored", 0, config.clone())
            .await
            .unwrap();
        let published = runtime.publish_agent_config("stored", 1).await.unwrap();

        // Legacy definition records lack retry fields; legacy sync processors also do not record a default stage.
        let legacy = serde_json::json!({
            "id":"static", "version":"1", "model":{"provider":"test_pending"},
            "instructions":"hello", "max_steps":2,
            "model_settings":{"max_output_tokens":100,"timeout":{"step_ms":1000}},
            "structured_output":null, "ruza_max_output_retries":0,
            "input_processors":[{"reference":{"id":"legacy","version":"1","config":{}},
                "config_schema":{"type":"object"}}],
            "output_processors":[], "tools":[]
        });
        let static_reference = DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "static".into(),
            version: "1".into(),
        };
        for reference in [&static_reference, &published] {
            let mut expected = legacy.clone();
            expected["id"] = serde_json::json!(reference.id);
            expected["version"] = serde_json::json!(reference.version);
            if reference == &published {
                expected["model_ref"] = serde_json::json!(config.model_ref);
            }
            let snapshot = runtime.resolve_agent_snapshot(reference).await.unwrap();
            assert_eq!(snapshot, expected);
            let old_hash = crate::digest::sha256_hex(serde_json::to_vec(&expected).unwrap());
            assert_eq!(
                runtime
                    .describe_agent(reference)
                    .await
                    .unwrap()
                    .definition_hash,
                old_hash,
                "frozen JSON hashes directly; default zero fields must be omitted byte-for-byte"
            );
        }
        config.max_processor_retries = 1;
        runtime.save_agent_draft("stored", 1, config).await.unwrap();
        let changed = runtime.publish_agent_config("stored", 2).await.unwrap();
        let mut snapshot = runtime.resolve_agent_snapshot(&changed).await.unwrap();
        assert_eq!(
            snapshot
                .as_object_mut()
                .unwrap()
                .remove("max_processor_retries"),
            Some(serde_json::json!(1))
        );
        let without_budget = crate::digest::sha256_hex(serde_json::to_vec(&snapshot).unwrap());
        assert_ne!(
            runtime
                .describe_agent(&changed)
                .await
                .unwrap()
                .definition_hash,
            without_budget,
            "non-zero review budget must be included in the exact definition digest"
        );
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[test]
    fn processor_retry_budget_defaults_and_snapshot_normalization_preserve_old_definitions() {
        let legacy = serde_json::to_value(config()).unwrap();
        assert!(legacy.get("max_processor_retries").is_none());
        let decoded: AgentConfig = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded.max_processor_retries, 0);
        let mut explicit_zero = serde_json::to_value(&decoded).unwrap();
        explicit_zero["max_processor_retries"] = serde_json::json!(0);
        assert_eq!(
            serde_json::from_value::<AgentConfig>(explicit_zero).unwrap(),
            decoded
        );
        let mut enabled = decoded;
        enabled.max_processor_retries = 2;
        let encoded = serde_json::to_value(&enabled).unwrap();
        assert_eq!(encoded["max_processor_retries"], serde_json::json!(2));
        assert_eq!(
            serde_json::from_value::<AgentConfig>(encoded).unwrap(),
            enabled
        );

        let legacy_snapshot = serde_json::json!({
            "model":{"kind":"scripted","turns":[]},
            "instructions":"hello",
            "max_steps":2,
            "model_settings":crate::ModelSettings::default(),
            "structured_output":null,
            "ruza_max_output_retries":0
        });
        let mut current_snapshot = legacy_snapshot.clone();
        current_snapshot["max_processor_retries"] = serde_json::json!(0);
        assert_eq!(
            crate::runtime::normalize_definition_snapshot(legacy_snapshot.clone()).unwrap(),
            crate::runtime::normalize_definition_snapshot(current_snapshot.clone()).unwrap(),
            "adding a zero budget must not conflict with historical definitions"
        );
        current_snapshot["max_processor_retries"] = serde_json::json!(1);
        assert_ne!(
            crate::runtime::normalize_definition_snapshot(legacy_snapshot).unwrap(),
            crate::runtime::normalize_definition_snapshot(current_snapshot).unwrap(),
            "non-zero budget belongs to execution definition and must be bound exactly"
        );
    }

    #[test]
    fn reject_invalid_config_and_unknown_secret_field() {
        let mut invalid = config();
        invalid.max_steps = 0;
        assert!(invalid.validate().is_err());
        invalid = config();
        invalid.model_settings.temperature = Some(2.5);
        assert!(invalid.validate().is_err());
        invalid = config();
        invalid.model_settings.top_p = Some(-0.1);
        assert!(invalid.validate().is_err());
        invalid = config();
        invalid.structured_output = Some(crate::StructuredOutput {
            schema: serde_json::json!({"$ref":"https://example.com/schema"}),
            strict: false,
        });
        assert!(invalid.validate().is_err());
        let mut json = serde_json::to_value(config()).unwrap();
        json["api_key"] = serde_json::json!("sentinel");
        assert!(serde_json::from_value::<AgentConfig>(json).is_err());
    }

    #[test]
    fn tool_result_and_llm_response_processor_lists_roundtrip_and_omit_when_empty() {
        use crate::processors::ProcessorRef;

        let empty = serde_json::to_value(config()).unwrap();
        assert!(empty.get("tool_result_processors").is_none());
        assert!(empty.get("llm_response_processors").is_none());

        let mut populated = config();
        populated.model_settings = populated
            .model_settings
            .with_temperature(0.4)
            .with_top_p(0.9);
        populated.tool_result_processors =
            vec![ProcessorRef::new("tool-proc", "1", serde_json::json!({}))];
        populated.llm_response_processors =
            vec![ProcessorRef::new("llm-proc", "1", serde_json::json!({}))];
        populated.validate().unwrap();
        let encoded = serde_json::to_value(&populated).unwrap();
        assert_eq!(
            encoded["model_settings"]["temperature"],
            serde_json::json!(0.4)
        );
        assert_eq!(encoded["model_settings"]["top_p"], serde_json::json!(0.9));
        assert_eq!(
            encoded["tool_result_processors"].as_array().unwrap().len(),
            1
        );
        assert_eq!(
            encoded["llm_response_processors"].as_array().unwrap().len(),
            1
        );
        assert_eq!(
            serde_json::from_value::<AgentConfig>(encoded).unwrap(),
            populated
        );
    }

    fn legacy_config() -> Value {
        serde_json::json!({
            "model_ref":{"id":"model","version":"1"},
            "instructions":"hello","tool_refs":[],
            "limits":{"max_turns":2,"model_timeout_ms":1000,"max_output_tokens":100},
            "output_schema":null,"output_retries":7
        })
    }

    #[test]
    fn legacy_config_preserves_null_schema_and_retry_budget() {
        let decoded: AgentConfig = serde_json::from_value(legacy_config()).unwrap();
        assert_eq!(decoded.max_steps, 2);
        assert_eq!(decoded.model_settings.timeout.step_ms, 1000);
        assert_eq!(decoded.model_settings.max_output_tokens, 100);
        assert_eq!(decoded.structured_output, None);
        assert_eq!(decoded.ruza_max_output_retries, 7);
        let written = serde_json::to_value(&decoded).unwrap();
        assert!(written.get("limits").is_none());
        assert!(written.get("output_schema").is_none());
        assert!(written.get("output_retries").is_none());
        assert_eq!(written["ruza_max_output_retries"], 7);
        assert_eq!(
            serde_json::from_value::<AgentConfig>(written).unwrap(),
            decoded
        );
        let mut schema = legacy_config();
        schema["output_schema"] = serde_json::json!({"type":"object","properties":{"output_schema":{"const":"max_turns"}}});
        let decoded: AgentConfig = serde_json::from_value(schema.clone()).unwrap();
        assert_eq!(
            decoded.structured_output.unwrap().schema,
            schema["output_schema"]
        );
    }

    #[test]
    fn config_rejects_mixed_fields_even_when_null_or_equal() {
        for (key, value) in [
            ("max_steps", serde_json::json!(2)),
            ("model_settings", Value::Null),
            ("structured_output", Value::Null),
            ("ruza_max_output_retries", serde_json::json!(7)),
            ("api_key", serde_json::json!("sentinel")),
        ] {
            let mut invalid = legacy_config();
            invalid[key] = value;
            assert!(
                serde_json::from_value::<AgentConfig>(invalid).is_err(),
                "{key}"
            );
        }
        for path in ["limits", "model_settings", "structured_output"] {
            let mut invalid = if path == "limits" {
                legacy_config()
            } else {
                serde_json::to_value(config()).unwrap()
            };
            invalid[path] = serde_json::json!({"unexpected":true});
            assert!(
                serde_json::from_value::<AgentConfig>(invalid).is_err(),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn legacy_draft_and_published_config_survive_cold_reopen_without_rewrite() {
        fn registry() -> Registry {
            let mut registry = Registry::new();
            registry
                .register_model_source(
                    ModelRef {
                        id: "model".into(),
                        version: "1".into(),
                    },
                    "model",
                    crate::AgentModel::TestPending,
                )
                .unwrap();
            registry
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.sqlite");
        let runtime = Runtime::open(&path, registry()).await.unwrap();
        let expected: AgentConfig = serde_json::from_value(legacy_config()).unwrap();
        runtime
            .save_agent_draft("stored", 0, expected.clone())
            .await
            .unwrap();
        let reference = runtime.publish_agent_config("stored", 1).await.unwrap();
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        let original = legacy_config().to_string();
        for table in ["agent_config_drafts", "agent_config_versions"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} SET config=? WHERE id='stored'"
            )))
            .bind(&original)
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;
        let runtime = Runtime::open(&path, registry()).await.unwrap();
        assert_eq!(
            runtime
                .get_agent_draft("stored")
                .await
                .unwrap()
                .unwrap()
                .config,
            expected
        );
        assert_eq!(
            runtime
                .get_published_agent(&reference)
                .await
                .unwrap()
                .unwrap()
                .config,
            expected
        );
        assert_eq!(
            runtime.publish_agent_config("stored", 1).await.unwrap(),
            reference
        );
        let agent = runtime.materialize_agent_config(&reference).await.unwrap();
        assert_eq!(agent.max_steps, 2);
        assert_eq!(agent.ruza_max_output_retries, 7);
        assert_eq!(agent.max_processor_retries, 0);
        assert!(agent.structured_output.is_none());
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        for table in ["agent_config_drafts", "agent_config_versions"] {
            assert_eq!(
                sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                    "SELECT config FROM {table} WHERE id='stored'"
                )))
                .fetch_one(&pool)
                .await
                .unwrap(),
                original
            );
        }
        pool.close().await;
    }
}
