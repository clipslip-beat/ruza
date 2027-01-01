use crate::{Error, Result, Workflow, WorkflowNode};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

const BACKGROUND_AGENT_WORKFLOW_PREFIX: &str = "__ruza_background_agent_";

pub(crate) fn is_background_agent_workflow(id: &str) -> bool {
    id.strip_prefix(BACKGROUND_AGENT_WORKFLOW_PREFIX)
        .is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
}

/// Every request to the model carries the descriptions.
const MAX_DELEGATE_DESCRIPTION_BYTES: usize = 4096;

/// Agent model function names use stricter alias rules without changing Workflow binding semantics.
pub(crate) fn validate_agent_delegates<'a>(
    delegates: &[crate::delegation::DelegateBinding],
    tools: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    let mut names = tools
        .into_iter()
        .map(str::to_owned)
        .collect::<std::collections::HashSet<_>>();
    names.insert("ruza_final".into());
    for binding in delegates {
        binding.validate()?;
        if binding.alias.len() > 55
            || !binding
                .alias
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return Err(Error::Invalid(
                "agent delegation alias must be 1–55 ASCII letters, digits, underscores, or hyphens".into(),
            ));
        }
        if !names.insert(format!("delegate_{}", binding.alias)) {
            return Err(Error::Invalid(
                "agent delegation function name is duplicated or conflicts with a tool or reserved name".into(),
            ));
        }
    }
    Ok(())
}

/// Read-only run context and cooperative cancellation signal for a tool call.
#[derive(Clone)]
pub struct ToolContext {
    pub(crate) tool_call_id: crate::CallId,
    pub(crate) agent_id: Option<String>,
    pub(crate) workflow_id: Option<String>,
    pub(crate) run_id: crate::RunId,
    pub(crate) thread_id: crate::ThreadId,
    pub(crate) resource_id: String,
    pub(crate) request_context: Value,
    pub(crate) cancelled: tokio_util::sync::CancellationToken,
    pub(crate) workflow_state: Option<crate::workflow::StateAccess>,
    pub(crate) progress: Option<crate::progress::ProgressHub>,
}
impl std::fmt::Debug for ToolContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolContext")
            .field("tool_call_id", &self.tool_call_id)
            .field("run_id", &self.run_id)
            .finish_non_exhaustive()
    }
}
impl ToolContext {
    pub fn tool_call_id(&self) -> &crate::CallId {
        &self.tool_call_id
    }
    /// Exact Agent that owns the tool execution; not an access-control input.
    pub fn agent_id(&self) -> Option<&str> {
        self.agent_id.as_deref()
    }
    /// Innermost Workflow ownership; not an access-control input.
    pub fn workflow_id(&self) -> Option<&str> {
        self.workflow_id.as_deref()
    }
    pub fn run_id(&self) -> &crate::RunId {
        &self.run_id
    }
    pub fn thread_id(&self) -> &crate::ThreadId {
        &self.thread_id
    }
    pub fn resource_id(&self) -> &str {
        &self.resource_id
    }
    /// Private data explicitly supplied by the user; not an authentication credential or access-control input.
    pub fn request_context(&self) -> &Value {
        &self.request_context
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.is_cancelled()
    }
    pub async fn cancelled(&self) {
        self.cancelled.cancelled().await;
    }
    /// Shares live output with clients watching the run, such as lines a command prints.
    ///
    /// Best-effort and never persisted; see [`crate::progress`]. The tool's return value remains
    /// the durable result.
    pub fn progress(&self, text: &str) {
        if let Some(hub) = &self.progress {
            hub.publish(&self.run_id, &self.tool_call_id, text);
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub id: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_context_schema: Option<Value>,
    pub input_schema: Value,
    pub output_schema: Value,
    #[serde(alias = "requires_approval")]
    pub require_approval: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub strict: bool,
}
impl ToolDefinition {
    /// Marks whether this tool performs only side-effect-free reads; see [`Registry::set_tool_read_only`].
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Requests strict provider-side JSON Schema tool-argument validation when supported by the provider wire.
    pub fn with_strict(mut self, strict: bool) -> Self {
        self.strict = strict;
        self
    }
}
type Handler =
    dyn Fn(ToolContext, Value) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> + Send + Sync;
type InputValidator = dyn Fn(&Value) -> Result<()> + Send + Sync;
type ModelOutputFormatter = dyn Fn(&Value) -> String + Send + Sync;

/// Text goes to the model as it is, and other values as JSON. Quoted code is full of escapes, and a
/// model that has to repeat a passage exactly gets it wrong.
pub(crate) fn model_text(output: &Value) -> Result<String> {
    match output {
        Value::String(text) if !text.is_empty() => Ok(text.clone()),
        other => crate::runtime::encode(other),
    }
}

// This original description is part of existing versioned tool snapshots.
#[cfg(feature = "code-mode")]
const CODE_MODE_FROZEN_DESCRIPTION: &str = "Execute bounded JavaScript in a fresh isolated runtime with authorized read-only tools. State does not persist between invocations. Use await tools.call(name, args) and return a JSON value. Host calls are sequential, including calls inside Promise.all. No filesystem, network, modules, or ambient host access.";
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ToolExecution {
    External,
    #[cfg(feature = "code-mode")]
    CodeMode,
    BackgroundWorkflow,
    WorkingMemoryUpdate {
        target: crate::memory::WorkingMemoryTarget,
    },
}
#[derive(Clone)]
pub(crate) struct Tool {
    pub definition: ToolDefinition,
    pub handler: Arc<Handler>,
    pub(crate) execution: ToolExecution,
    pub(crate) background_workflow: Option<crate::DefinitionRef>,
    #[cfg(feature = "code-mode")]
    pub(crate) code_mode_backend: Option<Arc<dyn crate::code_mode::CodeModeBackend>>,
    #[cfg(feature = "wasm")]
    pub(crate) wasm_sha256: Option<String>,
    input_validator: Arc<InputValidator>,
    request_context_validator: Option<Arc<jsonschema::Validator>>,
    pub(crate) model_output_formatter: Option<Arc<ModelOutputFormatter>>,
    /// What the model reads if the host set no formatter.
    pub(crate) model_text: fn(&Value) -> Result<String>,
}
impl Tool {
    /// Runs the tool. An error that a read-only tool returns is a known failure, because the tool
    /// changed nothing; after a panic or a timeout the outcome stays unknown.
    pub(crate) fn run(
        &self,
        context: ToolContext,
        input: Value,
    ) -> futures::future::BoxFuture<'static, Result<Value>> {
        let result = (self.handler)(context, input);
        if !self.definition.read_only {
            return result;
        }
        Box::pin(async move {
            result.await.map_err(|error| match error {
                Error::KnownToolFailure { .. } => error,
                error => Error::KnownToolFailure {
                    code: error.code(),
                    message: error.to_string(),
                    retryable: matches!(error, Error::Internal(_)),
                },
            })
        })
    }
    #[cfg(feature = "code-mode")]
    pub(crate) fn eligible_for_script(&self, resumable: bool) -> bool {
        self.execution == ToolExecution::External
            && if self.definition.require_approval {
                resumable
            } else {
                self.definition.read_only
            }
    }
    pub(crate) fn display_description(&self) -> &str {
        #[cfg(feature = "code-mode")]
        if self.execution == ToolExecution::CodeMode
            && self.definition.description == CODE_MODE_FROZEN_DESCRIPTION
            && self
                .code_mode_backend
                .as_ref()
                .is_some_and(|backend| backend.supports_resumable_writes())
        {
            return "Execute bounded JavaScript or TypeScript using the listed tools. Call await tools.call(name, args), await tools.<name>(args), or Promise.all / tools.all for concurrent read-only calls, and return a JSON value. Approval-gated tools pause the script before dispatch; a denial stops this script.";
        }
        &self.definition.description
    }
    pub(crate) fn validate_input(&self, input: &Value) -> Result<()> {
        (self.input_validator)(input)
    }
    /// What is wrong with the arguments a model wrote, in words it can act on.
    pub(crate) fn input_problem(&self, input: &Value) -> Option<String> {
        let error = self.validate_input(input).err()?;
        let reasons = crate::schema::describe_mismatch(&self.definition.input_schema, input);
        Some(if reasons.is_empty() {
            error.to_string()
        } else {
            reasons
        })
    }
    pub(crate) fn validate_request_context(&self, context: &Value) -> Result<()> {
        if let Some(validator) = &self.request_context_validator {
            validator
                .validate(context)
                .map_err(|_| Error::Invalid("tool private context does not match schema".into()))?;
        }
        Ok(())
    }
    pub(crate) fn format_model_output(&self, output: &Value) -> Result<String> {
        if let Some(formatter) = &self.model_output_formatter {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| formatter(output)))
                .map_err(|_| Error::Internal("tool model output formatter panicked".into()))
        } else {
            (self.model_text)(output)
        }
    }
    pub(crate) fn snapshot(&self) -> Result<Value> {
        let mut value = serde_json::to_value(&self.definition)?;
        if let ToolExecution::WorkingMemoryUpdate { target } = self.execution {
            value
                .as_object_mut()
                .ok_or_else(|| Error::Internal("invalid tool definition format".into()))?
                .insert(
                    "_ruza_execution".into(),
                    serde_json::json!({"kind":"working_memory_update","target":target}),
                );
        }
        #[cfg(feature = "code-mode")]
        if self.execution == ToolExecution::CodeMode {
            value["_ruza_execution"] = serde_json::json!({
                "kind": "code_mode",
                "backend": self.code_mode_backend.as_ref().ok_or_else(|| Error::Internal("code mode backend is missing".into()))?.identity(),
            });
        }
        if let Some(target) = &self.background_workflow {
            value["_ruza_execution"] = serde_json::json!({
                "kind": "background_workflow", "target": target
            });
        }
        #[cfg(feature = "wasm")]
        if let Some(digest) = &self.wasm_sha256 {
            value["_ruza_execution"] = serde_json::json!({
                "kind": "wasm_plugin", "sha256": digest
            });
        }
        Ok(value)
    }
}
/// Redacted catalog information for a tool, Agent or workflow.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CatalogDefinition {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_context_schema: Option<Value>,
    pub version: String,
    pub input_schema: Value,
    pub output_schema: Value,
    #[serde(alias = "requires_approval")]
    pub require_approval: Option<bool>,
    #[serde(default)]
    pub unavailable_reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Catalog {
    pub agents: Vec<CatalogDefinition>,
    pub workflows: Vec<CatalogDefinition>,
    pub tools: Vec<CatalogDefinition>,
}
/// Registry that assembles tools, workflows and Agents before the runtime starts.
#[derive(Clone, Default)]
pub struct Registry {
    pub(crate) tools: HashMap<String, Tool>,
    pub(crate) workflows: HashMap<String, Workflow>,
    pub(crate) agents: HashMap<String, crate::AgentDefinition>,
    tool_versions: HashMap<(String, String), Tool>,
    generated_schemas: Vec<Arc<crate::schema::Generated>>,
    workflow_versions: HashMap<(String, String), Workflow>,
    agent_versions: HashMap<(String, String), crate::AgentDefinition>,
    explicit_current: std::collections::HashSet<(crate::DefinitionKind, String)>,
    agent_tool_bindings: HashMap<(String, String), std::collections::BTreeMap<String, String>>,
    workflow_tool_bindings: HashMap<(String, String), std::collections::BTreeMap<String, String>>,
    models: HashMap<crate::config::ModelRef, (String, crate::AgentModel)>,
    pub(crate) custom_scorers: crate::eval::ScorerRegistry,
    pub(crate) agent_selectors: HashMap<(String, String), crate::agent::selection::AgentSelector>,
    max_concurrent_local_children: Option<usize>,
    observation_memory: Option<crate::memory::ObservationMemoryConfig>,
    semantic_observation_memory:
        Option<crate::memory::observations::semantic::SemanticObservationConfig>,
    conversation_compaction: Option<crate::memory::ConversationCompactionConfig>,
    thread_titles: Option<crate::memory::ThreadTitleConfig>,
    pub(crate) channels: HashMap<String, crate::channels::RegisteredChannel>,
    message_recall: Option<(
        crate::memory::MessageRecallPolicy,
        Arc<dyn crate::retrieval::Embedder>,
    )>,
    semantic_recall: Option<(
        crate::memory::SemanticRecallPolicy,
        Arc<dyn crate::retrieval::Embedder>,
    )>,
    pub(crate) processors: crate::processors::ProcessorRegistry,
    working_memory_policies: HashMap<(String, String), crate::memory::WorkingMemoryPolicy>,
    working_memory_policy_bindings:
        HashMap<crate::memory::WorkingMemoryTarget, crate::memory::WorkingMemoryPolicyRef>,
}
impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets how many local child Agents may be unfinished at once in this workspace, from 1 to
    /// [`MAX_CONCURRENT_LOCAL_CHILDREN`](crate::MAX_CONCURRENT_LOCAL_CHILDREN); the default is 8.
    /// Further children wait for a free slot. A child keeps its slot while it waits for children of
    /// its own, so leave spare slots for nested delegation: once waiting parents hold all of them,
    /// none can continue.
    pub fn set_max_concurrent_local_children(&mut self, limit: usize) -> Result<()> {
        if !(1..=crate::delegation::MAX_CONCURRENT_LOCAL_CHILDREN).contains(&limit) {
            return Err(Error::Invalid(format!(
                "concurrent local children must be between 1 and {}",
                crate::delegation::MAX_CONCURRENT_LOCAL_CHILDREN
            )));
        }
        self.max_concurrent_local_children = Some(limit);
        Ok(())
    }

    pub(crate) fn max_concurrent_local_children(&self) -> usize {
        self.max_concurrent_local_children
            .unwrap_or(crate::delegation::DEFAULT_CONCURRENT_CHILDREN)
    }

    /// Enables bounded, extractive conversation notes for direct Agent runs in this workspace.
    /// Successful turns retain excerpts of input and output in the same thread.
    pub fn set_observation_memory(
        &mut self,
        config: crate::memory::ObservationMemoryConfig,
    ) -> Result<()> {
        config.validate()?;
        self.observation_memory = Some(config);
        Ok(())
    }

    pub(crate) fn observation_memory(&self) -> Option<&crate::memory::ObservationMemoryConfig> {
        self.observation_memory.as_ref()
    }

    /// Configures model-generated observations and reflections for direct Agent runs.
    pub fn set_semantic_observation_memory(
        &mut self,
        config: crate::memory::observations::semantic::SemanticObservationConfig,
    ) -> Result<()> {
        if self.semantic_observation_memory.is_some() {
            return Err(Error::Conflict(
                "semantic observation memory is already configured".into(),
            ));
        }
        crate::memory::observations::semantic::register_agents(self, &config)?;
        self.semantic_observation_memory = Some(config);
        Ok(())
    }

    pub(crate) fn semantic_observation_memory(
        &self,
    ) -> Option<&crate::memory::observations::semantic::SemanticObservationConfig> {
        self.semantic_observation_memory.as_ref()
    }

    /// Summarizes the older part of long conversations with a host-registered model.
    ///
    /// After a successful turn whose thread holds more than `compact_at_tokens` of unsummarized
    /// history, a background job asks the model for a summary of all but the most recent
    /// messages. Later runs receive that summary instead of the messages it covers.
    pub fn set_conversation_compaction(
        &mut self,
        config: crate::memory::ConversationCompactionConfig,
    ) -> Result<()> {
        if self.conversation_compaction.is_some() {
            return Err(Error::Conflict(
                "conversation compaction is already configured".into(),
            ));
        }
        crate::memory::compaction::register_agent(self, &config)?;
        self.conversation_compaction = Some(config);
        Ok(())
    }

    pub(crate) fn conversation_compaction(
        &self,
    ) -> Option<&crate::memory::ConversationCompactionConfig> {
        self.conversation_compaction.as_ref()
    }

    /// Titles new threads with a host-registered model after their first successful turn.
    ///
    /// Only placeholder titles are replaced: empty, `New session`, or the beginning of the first
    /// message. A title set by a person, before or while the model writes, is kept.
    pub fn set_thread_titles(&mut self, config: crate::memory::ThreadTitleConfig) -> Result<()> {
        if self.thread_titles.is_some() {
            return Err(Error::Conflict(
                "thread titles are already configured".into(),
            ));
        }
        crate::memory::titles::register_agent(self, &config)?;
        self.thread_titles = Some(config);
        Ok(())
    }

    pub(crate) fn thread_titles(&self) -> Option<&crate::memory::ThreadTitleConfig> {
        self.thread_titles.as_ref()
    }

    /// Connects a platform account; see [`channels`](crate::channels).
    pub fn register_channel(
        &mut self,
        config: crate::channels::ChannelConfig,
        adapter: Arc<dyn crate::channels::ChannelAdapter>,
    ) -> Result<()> {
        config.validate()?;
        if self.channels.contains_key(&config.name) {
            return Err(Error::Conflict("channel is already registered".into()));
        }
        self.channels.insert(
            config.name.clone(),
            crate::channels::RegisteredChannel { config, adapter },
        );
        Ok(())
    }
    /// Sets the automatic semantic recall policy and embedder; hits are frozen at admission and not re-queried on recovery.
    pub fn register_semantic_recall(
        &mut self,
        policy: crate::memory::SemanticRecallPolicy,
        embedder: Arc<dyn crate::retrieval::Embedder>,
    ) -> Result<()> {
        policy.validate()?;
        self.semantic_recall = Some((policy, embedder));
        Ok(())
    }

    pub(crate) fn semantic_recall(
        &self,
    ) -> Option<(
        &crate::memory::SemanticRecallPolicy,
        &dyn crate::retrieval::Embedder,
    )> {
        self.semantic_recall
            .as_ref()
            .map(|(policy, embedder)| (policy, embedder.as_ref()))
    }

    /// Sets the message semantic recall policy; the candidate scope comes from the current thread and resource, frozen at admission.
    pub fn register_message_recall(
        &mut self,
        policy: crate::memory::MessageRecallPolicy,
        embedder: Arc<dyn crate::retrieval::Embedder>,
    ) -> Result<()> {
        policy.validate()?;
        if embedder.model_id() != policy.model_id {
            return Err(Error::Invalid(
                "message recall policy does not match embedder model".into(),
            ));
        }
        self.message_recall = Some((policy, embedder));
        Ok(())
    }

    pub(crate) fn message_recall(
        &self,
    ) -> Option<(
        &crate::memory::MessageRecallPolicy,
        &dyn crate::retrieval::Embedder,
    )> {
        self.message_recall
            .as_ref()
            .map(|(policy, embedder)| (policy, embedder.as_ref()))
    }

    /// Registers a versioned synchronous pure processor with configuration.
    pub fn processors_mut(&mut self) -> &mut crate::processors::ProcessorRegistry {
        &mut self.processors
    }

    /// Registers a synchronous pure processor by exact version with schema-validated configuration.
    pub fn register_processor<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&crate::processors::ProcessorContext, Value, &Value) -> Result<Value>
            + Send
            + Sync
            + 'static,
    {
        self.processors
            .register(id, version, config_schema, handler)
    }
    /// Registers a versioned synchronous pure processor with declared execution phases.
    pub fn register_processor_stages<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        stages: impl IntoIterator<Item = crate::processors::ProcessorStage>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&crate::processors::ProcessorContext, Value, &Value) -> Result<Value>
            + Send
            + Sync
            + 'static,
    {
        self.processors
            .register_stages(id, version, stages, config_schema, handler)
    }
    /// Registers a typed step with a fixed version for use in flow composition.
    pub fn register_step<I, O>(&mut self, step: &crate::workflow::TypedStep<I, O>) -> Result<()>
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + 'static,
    {
        step.register(self)
    }
    /// Registers an immutable working memory policy; the same ID and version cannot be overwritten.
    pub fn register_working_memory_policy(
        &mut self,
        policy: crate::memory::WorkingMemoryPolicy,
    ) -> Result<()> {
        policy.validate()?;
        let key = (policy.id.clone(), policy.version.clone());
        if self.working_memory_policies.contains_key(&key) {
            return Err(Error::Conflict(
                "working memory policy version is already registered".into(),
            ));
        }
        self.working_memory_policies.insert(key, policy);
        Ok(())
    }
    pub(crate) fn working_memory_policy(
        &self,
        reference: &crate::memory::WorkingMemoryPolicyRef,
    ) -> Result<&crate::memory::WorkingMemoryPolicy> {
        self.working_memory_policies
            .get(&(reference.id.clone(), reference.version.clone()))
            .ok_or_else(|| Error::NotFound("working memory policy version does not exist".into()))
    }
    /// Binds an exact policy version to a host-selected scope; later admissions freeze the policy from it.
    pub fn set_working_memory_policy(
        &mut self,
        target: crate::memory::WorkingMemoryTarget,
        reference: crate::memory::WorkingMemoryPolicyRef,
    ) -> Result<()> {
        self.working_memory_policy(&reference)?;
        self.working_memory_policy_bindings
            .insert(target, reference);
        Ok(())
    }
    pub(crate) fn bound_working_memory_policy(
        &self,
        target: crate::memory::WorkingMemoryTarget,
    ) -> Result<Option<&crate::memory::WorkingMemoryPolicy>> {
        self.working_memory_policy_bindings
            .get(&target)
            .map(|reference| self.working_memory_policy(reference))
            .transpose()
    }
    /// Registers a synchronous typed tool; input and output are validated against JSON Schema at the call boundary.
    ///
    /// When `require_approval` is true, the persisted original arguments must be approved before execution.
    /// Use [`Registry::register_async_tool`] for network or other asynchronous operations.
    pub fn register_tool<I, O, F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        require_approval: bool,
        f: F,
    ) -> Result<()>
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + 'static,
        F: Fn(ToolContext, I) -> Result<O> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        self.register_async_tool(id, version, require_approval, move |context, input| {
            let f = f.clone();
            async move { f(context, input) }
        })
    }
    /// Registers an asynchronous typed tool. Implementations can cancel cooperatively via [`ToolContext::cancelled`].
    ///
    /// A tool error cannot prove that no external side effect happened, so the run conservatively moves to outcome unknown.
    pub fn register_async_tool<I, O, F, Fut>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        require_approval: bool,
        f: F,
    ) -> Result<()>
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + 'static,
        F: Fn(ToolContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        self.register_async_tool_with_definition(
            ToolDefinition {
                id: id.into(),
                version: version.into(),
                description: String::new(),
                title: None,
                request_context_schema: None,
                input_schema: serde_json::to_value(schemars::schema_for!(I))?,
                output_schema: serde_json::to_value(schemars::schema_for!(O))?,
                require_approval,
                read_only: false,
                strict: false,
            },
            f,
        )
    }
    /// Registers a synchronous typed tool with full tool metadata.
    pub fn register_tool_with_definition<I, O, F>(
        &mut self,
        definition: ToolDefinition,
        f: F,
    ) -> Result<()>
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + 'static,
        F: Fn(ToolContext, I) -> Result<O> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        self.register_async_tool_with_definition(definition, move |context, input| {
            let f = f.clone();
            async move { f(context, input) }
        })
    }
    /// Registers an asynchronous typed tool with full metadata; both the declaration and Rust type bounds are checked.
    pub fn register_async_tool_with_definition<I, O, F, Fut>(
        &mut self,
        definition: ToolDefinition,
        f: F,
    ) -> Result<()>
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + 'static,
        F: Fn(ToolContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        if definition.id == "ruza_memory_update" {
            return Err(Error::Conflict(
                "tool ID is reserved for built-in capabilities".into(),
            ));
        }
        if self
            .tool_versions
            .contains_key(&(definition.id.clone(), definition.version.clone()))
        {
            return Err(Error::Conflict("tool version is already registered".into()));
        }
        let input_check = crate::schema::ToolData::new::<I>(&definition.input_schema)?;
        let output_check = crate::schema::ToolData::new::<O>(&definition.output_schema)?;
        self.generated_schemas
            .extend([input_check.generated(), output_check.generated()]);
        let input_data = input_check.clone();
        let input_validator = move |input: &Value| -> Result<()> {
            input_data.validate(input)?;
            serde_json::from_value::<I>(input.clone())
                .map_err(|_| Error::Invalid("tool data does not match type or schema".into()))?;
            Ok(())
        };
        let f = Arc::new(f);
        let handler =
            move |context, input: Value| -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> {
                let f = f.clone();
                let input_check = input_check.clone();
                let output_check = output_check.clone();
                Box::pin(async move {
                    input_check.validate(&input)?;
                    let typed = serde_json::from_value(input).map_err(|_| {
                        Error::Invalid("tool data does not match type or schema".into())
                    })?;
                    let output = serde_json::to_value(f(context, typed).await?)
                        .map_err(|_| Error::Internal("tool output cannot be serialized".into()))?;
                    output_check.validate(&output)?;
                    Ok(output)
                })
            };
        let tool = Tool {
            definition,
            handler: Arc::new(handler),
            execution: ToolExecution::External,
            background_workflow: None,
            #[cfg(feature = "code-mode")]
            code_mode_backend: None,
            #[cfg(feature = "wasm")]
            wasm_sha256: None,
            input_validator: Arc::new(input_validator),
            request_context_validator: None,
            model_output_formatter: None,
            model_text,
        };
        self.insert_tool(tool)?;
        Ok(())
    }
    /// Registers a capability-sandboxed WebAssembly plugin tool with content-addressed digest tracking.
    #[cfg(feature = "wasm")]
    pub fn register_wasm_tool(&mut self, plugin: crate::wasm_tools::WasmTool) -> Result<()> {
        let mut definition = plugin.definition().clone();
        if definition.description.is_empty() {
            definition.description = format!("WebAssembly plugin tool {}", definition.id);
        }
        let digest = plugin.sha256().to_owned();
        if self
            .tool_versions
            .contains_key(&(definition.id.clone(), definition.version.clone()))
        {
            return Err(Error::Conflict("tool version is already registered".into()));
        }
        let input = Arc::new(crate::schema::compile(&definition.input_schema)?);
        let output = Arc::new(crate::schema::compile(&definition.output_schema)?);
        let validator_schema = input.clone();
        let input_validator = move |value: &Value| {
            validator_schema
                .validate(value)
                .map_err(|_| Error::Invalid("tool data does not match type or schema".into()))
        };
        let handler =
            move |context, value: Value| -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> {
                let input = input.clone();
                let output = output.clone();
                let plugin = plugin.clone();
                Box::pin(async move {
                    input.validate(&value).map_err(|_| {
                        Error::Invalid("tool data does not match type or schema".into())
                    })?;
                    let value = plugin.execute(context, value).await?;
                    output.validate(&value).map_err(|_| {
                        Error::Invalid("tool data does not match type or schema".into())
                    })?;
                    Ok(value)
                })
            };
        let mut tool = Tool {
            definition,
            handler: Arc::new(handler),
            execution: ToolExecution::External,
            background_workflow: None,
            #[cfg(feature = "code-mode")]
            code_mode_backend: None,
            #[cfg(feature = "wasm")]
            wasm_sha256: Some(digest),
            input_validator: Arc::new(input_validator),
            request_context_validator: None,
            model_output_formatter: None,
            model_text,
        };
        // Keep read_only strictly false whenever approval is required or capabilities permit writes.
        if tool.definition.require_approval {
            tool.definition.read_only = false;
        }
        self.insert_tool(tool)?;
        Ok(())
    }

    /// Registers an asynchronous tool with a runtime JSON Schema, for external tool protocols.
    pub fn register_dynamic_tool<F, Fut>(&mut self, definition: ToolDefinition, f: F) -> Result<()>
    where
        F: Fn(ToolContext, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        if definition.id == "ruza_memory_update" {
            return Err(Error::Conflict(
                "tool ID is reserved for built-in capabilities".into(),
            ));
        }
        if self
            .tool_versions
            .contains_key(&(definition.id.clone(), definition.version.clone()))
        {
            return Err(Error::Conflict("tool version is already registered".into()));
        }
        let input = Arc::new(crate::schema::compile(&definition.input_schema)?);
        let output = Arc::new(crate::schema::compile(&definition.output_schema)?);
        let validator_schema = input.clone();
        let input_validator = move |value: &Value| {
            validator_schema
                .validate(value)
                .map_err(|_| Error::Invalid("tool data does not match type or schema".into()))
        };
        let f = Arc::new(f);
        let handler =
            move |context, value: Value| -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> {
                let input = input.clone();
                let output = output.clone();
                let f = f.clone();
                Box::pin(async move {
                    input.validate(&value).map_err(|_| {
                        Error::Invalid("tool data does not match type or schema".into())
                    })?;
                    let value = f(context, value).await?;
                    output.validate(&value).map_err(|_| {
                        Error::Invalid("tool data does not match type or schema".into())
                    })?;
                    Ok(value)
                })
            };
        self.insert_tool(Tool {
            definition,
            handler: Arc::new(handler),
            execution: ToolExecution::External,
            background_workflow: None,
            #[cfg(feature = "code-mode")]
            code_mode_backend: None,
            #[cfg(feature = "wasm")]
            wasm_sha256: None,
            input_validator: Arc::new(input_validator),
            request_context_validator: None,
            model_output_formatter: None,
            model_text,
        })?;
        Ok(())
    }
    /// Registers a trusted working memory update capability; its side effect commits in the same transaction as the call ledger.
    pub fn register_working_memory_tool(
        &mut self,
        target: crate::memory::WorkingMemoryTarget,
        require_approval: bool,
    ) -> Result<()> {
        let input_schema =
            serde_json::to_value(schemars::schema_for!(crate::memory::MemoryUpdateInput))?;
        let output_schema =
            serde_json::to_value(schemars::schema_for!(crate::memory::MemoryUpdateOutput))?;
        let validator = Arc::new(crate::schema::compile(&input_schema)?);
        crate::schema::compile(&output_schema)?;
        let input_validator = move |value: &Value| -> Result<()> {
            validator
                .validate(value)
                .map_err(|_| Error::Invalid("tool data does not match type or schema".into()))?;
            serde_json::from_value::<crate::memory::MemoryUpdateInput>(value.clone())
                .map_err(|_| Error::Invalid("tool data does not match type or schema".into()))?;
            Ok(())
        };
        let handler =
            |_: ToolContext, _: Value| -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> {
                Box::pin(async {
                    Err(Error::Internal(
                        "built-in tools can only be executed by the durable driver".into(),
                    ))
                })
            };
        self.insert_tool(Tool {
            definition: ToolDefinition {
                id: "ruza_memory_update".into(),
                version: "1".into(),
                description: "Update working memory by version within the current resource scope"
                    .into(),
                title: None,
                request_context_schema: None,
                input_schema,
                output_schema,
                require_approval,
                read_only: false,
                strict: false,
            },
            handler: Arc::new(handler),
            execution: ToolExecution::WorkingMemoryUpdate { target },
            background_workflow: None,
            #[cfg(feature = "code-mode")]
            code_mode_backend: None,
            #[cfg(feature = "wasm")]
            wasm_sha256: None,
            input_validator: Arc::new(input_validator),
            request_context_validator: None,
            model_output_formatter: None,
            model_text,
        })
    }
    /// Grants a tool permission to launch one exact local workflow in the background.
    /// Bind the tool to a top-level Agent with `with_tools`; arguments wrap workflow data in `input`.
    pub fn register_background_workflow(
        &mut self,
        tool_id: impl Into<String>,
        tool_version: impl Into<String>,
        workflow: crate::DefinitionRef,
    ) -> Result<()> {
        if is_background_agent_workflow(&workflow.id) {
            return Err(Error::Invalid(
                "internal background workflow cannot be rebound".into(),
            ));
        }
        self.register_background_workflow_inner(tool_id.into(), tool_version.into(), workflow)
    }

    /// Registers a sandboxed JavaScript tool. Grant this tool and its permitted inner
    /// dependencies to an Agent with `with_tools`; direct invocation is not supported.
    #[cfg(feature = "code-mode")]
    pub fn register_code_mode(
        &mut self,
        tool_id: impl Into<String>,
        version: impl Into<String>,
    ) -> Result<()> {
        self.register_code_mode_with_backend(
            tool_id,
            version,
            Arc::new(crate::code_mode::QuickJsBackend),
        )
    }

    /// Registers an isolated script backend whose stable identity is frozen in run snapshots.
    #[cfg(feature = "code-mode")]
    pub fn register_code_mode_with_backend(
        &mut self,
        tool_id: impl Into<String>,
        version: impl Into<String>,
        backend: Arc<dyn crate::code_mode::CodeModeBackend>,
    ) -> Result<()> {
        let tool_id = tool_id.into();
        if tool_id == "ruza_memory_update" || backend.identity().is_empty() {
            return Err(Error::Invalid(
                "reserved tool ID or empty backend identity".into(),
            ));
        }
        let input_schema = serde_json::json!({
            "type": "object", "properties": {"code": {"type": "string", "maxLength": 65536}},
            "required": ["code"], "additionalProperties": false
        });
        let validator = Arc::new(crate::schema::compile(&input_schema)?);
        self.insert_tool(Tool {
            definition: ToolDefinition {
                id: tool_id,
                version: version.into(),
                description: CODE_MODE_FROZEN_DESCRIPTION.into(),
                title: None,
                request_context_schema: None,
                input_schema,
                output_schema: serde_json::json!({}),
                require_approval: false,
                read_only: false,
                strict: false,
            },
            handler: Arc::new(|_, _| {
                Box::pin(async {
                    Err(Error::Invalid(
                        "code mode requires an Agent permission scope".into(),
                    ))
                })
            }),
            execution: ToolExecution::CodeMode,
            background_workflow: None,
            #[cfg(feature = "code-mode")]
            code_mode_backend: Some(backend),
            #[cfg(feature = "wasm")]
            wasm_sha256: None,
            input_validator: Arc::new(move |input| {
                validator
                    .validate(input)
                    .map_err(|_| Error::Invalid("code mode input does not match schema".into()))?;
                if input["code"].as_str().is_none_or(|code| code.len() > 65536) {
                    return Err(Error::Invalid("code mode source exceeds byte limit".into()));
                }
                Ok(())
            }),
            request_context_validator: None,
            model_output_formatter: None,
            model_text,
        })
    }

    fn register_background_workflow_inner(
        &mut self,
        tool_id: String,
        tool_version: String,
        workflow: crate::DefinitionRef,
    ) -> Result<()> {
        if workflow.kind != crate::DefinitionKind::Workflow {
            return Err(Error::Invalid(
                "background target must be a workflow".into(),
            ));
        }
        let definition = self
            .workflow_version(&workflow.id, &workflow.version)
            .ok_or_else(|| Error::NotFound("workflow version does not exist".into()))?;
        let remote_agent = is_background_agent_workflow(&workflow.id);
        let input_schema = if remote_agent {
            serde_json::json!({"type":"string", "maxLength":16384})
        } else {
            self.node_boundary_schema(&definition.root, true, &workflow.id, &workflow.version)
        };
        let description = if remote_agent {
            "Start the authorized remote Agent in the background and return its durable task ID. Its result will arrive in a later message."
        } else {
            "Start a background workflow and return its durable task ID. Its result will arrive in a later message."
        };
        let input_schema = serde_json::json!({
            "type": "object", "properties": {"input": input_schema},
            "required": ["input"], "additionalProperties": false
        });
        let validator = Arc::new(crate::schema::compile(&input_schema)?);
        self.insert_tool(Tool {
            definition: ToolDefinition {
                id: tool_id,
                version: tool_version,
                description: description.into(),
                title: None,
                request_context_schema: None,
                input_schema,
                output_schema: serde_json::json!({
                    "type": "object", "properties": {"task_id": {"type": "string"}},
                    "required": ["task_id"], "additionalProperties": false
                }),
                require_approval: false,
                read_only: false,
                strict: false,
            },
            handler: Arc::new(|_, _| {
                Box::pin(async {
                    Err(Error::Invalid(
                        "background workflows require a top-level Agent".into(),
                    ))
                })
            }),
            execution: ToolExecution::BackgroundWorkflow,
            background_workflow: Some(workflow),
            #[cfg(feature = "code-mode")]
            code_mode_backend: None,
            #[cfg(feature = "wasm")]
            wasm_sha256: None,
            input_validator: Arc::new(move |input| {
                validator
                    .validate(input)
                    .map_err(|_| Error::Invalid("background input does not match schema".into()))?;
                if remote_agent
                    && input["input"]
                        .as_str()
                        .is_none_or(|text| text.len() > 16 * 1024)
                {
                    return Err(Error::Invalid(
                        "background agent input exceeds 16 KiB".into(),
                    ));
                }
                Ok(())
            }),
            request_context_validator: None,
            model_output_formatter: None,
            model_text,
        })
    }

    /// Grants a top-level Agent tool access to one frozen remote Agent in the background.
    /// Arguments must be `{"input":"text"}`, with at most 16 KiB of UTF-8 text.
    /// Register the tool before binding it to an Agent with `with_tools`.
    pub fn register_background_agent(
        &mut self,
        tool_id: impl Into<String>,
        tool_version: impl Into<String>,
        binding: crate::delegation::DelegateBinding,
    ) -> Result<()> {
        binding.validate()?;
        let crate::delegation::AgentAddress::Remote { node, .. } = &binding.address else {
            return Err(Error::Invalid(
                "background agent requires a remote binding".into(),
            ));
        };
        if node.public_key.len() != 64
            || !node.public_key.bytes().all(|b| b.is_ascii_hexdigit())
            || node.workspace.workspace_id.is_empty()
            || node.workspace.workspace_id.len() > 256
            || node.workspace.incarnation.is_empty()
            || node.workspace.incarnation.len() > 256
        {
            return Err(Error::Invalid(
                "background agent requires a frozen remote identity".into(),
            ));
        }
        #[cfg(feature = "iroh")]
        node.public_key.parse::<iroh::EndpointId>().map_err(|_| {
            Error::Invalid("background agent requires a valid remote public key".into())
        })?;
        let tool_id = tool_id.into();
        let tool_version = tool_version.into();
        if tool_id.is_empty() || tool_version.is_empty() {
            return Err(Error::Invalid(
                "background tool ID and version cannot be empty".into(),
            ));
        }
        // Include every frozen binding field in the identity persisted by the launching tool.
        let digest =
            crate::digest::sha256_hex(serde_json::to_vec(&(&tool_id, &tool_version, &binding))?);
        let workflow = Workflow::new(
            format!("{BACKGROUND_AGENT_WORKFLOW_PREFIX}{digest}"),
            &tool_version,
            WorkflowNode::delegate("remote_agent", binding),
        );
        let target = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: workflow.id.clone(),
            version: workflow.version.clone(),
        };
        // Publish both definitions together, including current-version selection changes.
        let mut staged = self.clone();
        staged.register_workflow_inner(workflow)?;
        staged.register_background_workflow_inner(tool_id, tool_version, target)?;
        *self = staged;
        Ok(())
    }

    fn insert_tool(&mut self, mut tool: Tool) -> Result<()> {
        let validator = tool
            .definition
            .request_context_schema
            .as_ref()
            .map(crate::schema::compile)
            .transpose()?
            .map(Arc::new);
        tool.request_context_validator = validator.clone();
        if let Some(validator) = validator {
            let handler = tool.handler.clone();
            tool.handler = Arc::new(move |context, input| {
                let validator = validator.clone();
                let handler = handler.clone();
                Box::pin(async move {
                    validator.validate(context.request_context()).map_err(|_| {
                        Error::Invalid("tool private context does not match schema".into())
                    })?;
                    handler(context, input).await
                })
            });
        }
        let id = tool.definition.id.clone();
        let version = tool.definition.version.clone();
        match self.tool_versions.entry((id.clone(), version)) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(tool.clone());
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(Error::Conflict("tool version is already registered".into()));
            }
        }
        let count = self
            .tool_versions
            .keys()
            .filter(|(name, _)| name == &id)
            .count();
        if count == 1 {
            self.tools.insert(id, tool);
        } else if !self
            .explicit_current
            .contains(&(crate::DefinitionKind::Tool, id.clone()))
        {
            self.tools.remove(&id);
        }
        Ok(())
    }
    /// Explicitly selects a registered current version; never guesses the latest from version strings.
    pub fn set_current_definition(&mut self, reference: &crate::DefinitionRef) -> Result<()> {
        let key = (reference.id.clone(), reference.version.clone());
        match reference.kind {
            crate::DefinitionKind::Tool => {
                let value = self
                    .tool_versions
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| Error::NotFound("tool version does not exist".into()))?;
                self.tools.insert(reference.id.clone(), value);
            }
            crate::DefinitionKind::Workflow => {
                let value = self
                    .workflow_versions
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| Error::NotFound("workflow version does not exist".into()))?;
                self.workflows.insert(reference.id.clone(), value);
            }
            crate::DefinitionKind::Agent => {
                let value = self
                    .agent_versions
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| Error::NotFound("agent version does not exist".into()))?;
                self.agents.insert(reference.id.clone(), value);
            }
            crate::DefinitionKind::Scorer => {
                return Err(Error::NotFound("scorer version does not exist".into()));
            }
        }
        self.explicit_current
            .insert((reference.kind.clone(), reference.id.clone()));
        Ok(())
    }
    /// Registers an immutable model source reference; model credentials are not exposed.
    pub fn register_model_source(
        &mut self,
        reference: crate::config::ModelRef,
        name: impl Into<String>,
        model: crate::AgentModel,
    ) -> Result<()> {
        if reference.id.is_empty() || reference.version.is_empty() {
            return Err(Error::Invalid(
                "model source reference cannot be empty".into(),
            ));
        }
        model.validate()?;
        if self.models.contains_key(&reference) {
            return Err(Error::Conflict(
                "model source reference is already registered".into(),
            ));
        }
        self.models.insert(reference, (name.into(), model));
        Ok(())
    }
    pub(crate) fn model_version(
        &self,
        reference: &crate::config::ModelRef,
    ) -> Option<&crate::AgentModel> {
        self.models.get(reference).map(|(_, model)| model)
    }
    pub(crate) fn model_available(&self, reference: &crate::config::ModelRef) -> bool {
        self.model_version(reference)
            .is_some_and(crate::AgentModel::available)
    }
    /// Loads on another thread what a run is about to need: the facts about known models, which the
    /// first request waits for, and the validators of generated tool schemas.
    pub(crate) fn prepare_in_background(&self) {
        let routed = self
            .agent_versions
            .values()
            .map(|agent| &agent.model)
            .chain(self.models.values().map(|(_, model)| model))
            .any(|model| matches!(model, crate::AgentModel::Router(_)));
        let schemas = self.generated_schemas.clone();
        if !routed && schemas.is_empty() {
            return;
        }
        // Whatever the thread has not done, or when it cannot start, is done on first use.
        let _ = std::thread::Builder::new()
            .name("ruza-prepare".into())
            .spawn(move || {
                if routed {
                    rig_core::catalog::Catalog::builtin();
                }
                for schema in schemas {
                    if let Err(error) = schema.compiled() {
                        tracing::error!(%error, "a tool type has an invalid schema");
                    }
                }
            });
    }

    pub(crate) fn registered_models(
        &self,
    ) -> impl Iterator<Item = (&crate::config::ModelRef, &crate::AgentModel)> {
        self.models
            .iter()
            .map(|(reference, (_, model))| (reference, model))
    }
    pub(crate) fn has_static_agent_id(&self, id: &str) -> bool {
        self.agent_versions.keys().any(|(name, _)| name == id)
    }
    /// Enumerates redacted model source metadata; available only means configured by the host.
    pub fn model_sources(&self) -> Vec<crate::config::ModelSource> {
        let mut sources: Vec<_> = self
            .models
            .iter()
            .filter(|(reference, _)| {
                !crate::memory::observations::semantic::is_internal_agent(&reference.id)
            })
            .map(|(reference, (name, model))| {
                let (provider, model_name) = model.provider_model();
                let available = model.available();
                crate::config::ModelSource {
                    reference: reference.clone(),
                    name: name.clone(),
                    provider: provider.into(),
                    model: if provider == "scripted" {
                        "scripted".into()
                    } else {
                        model_name.into()
                    },
                    available,
                }
            })
            .collect();
        sources.sort_by(|a, b| {
            (&a.reference.id, &a.reference.version).cmp(&(&b.reference.id, &b.reference.version))
        });
        sources
    }
    /// Unifies processor phase constraints across host definitions, published configuration and draft trial runs.
    pub(crate) fn validate_agent_processors(
        &self,
        input: &[crate::processors::ProcessorRef],
        output: &[crate::processors::ProcessorRef],
        tool_result: &[crate::processors::ProcessorRef],
        llm_response: &[crate::processors::ProcessorRef],
        ruza_max_output_retries: usize,
    ) -> Result<()> {
        use crate::processors::ProcessorStage;
        const SYNC_STAGES: &[ProcessorStage] = &[
            ProcessorStage::Input,
            ProcessorStage::Output,
            ProcessorStage::InputStep,
            ProcessorStage::LlmRequest,
            ProcessorStage::LlmResponse,
            ProcessorStage::ToolResult,
        ];
        self.processors.validate_stages(
            input,
            &[
                ProcessorStage::Input,
                ProcessorStage::Output,
                ProcessorStage::InputStep,
                ProcessorStage::LlmRequest,
                ProcessorStage::InputReview,
            ],
        )?;
        if self
            .processors
            .has_stage(output, ProcessorStage::InputReview)?
        {
            return Err(Error::Invalid(
                "processor stage is not applicable to this pipeline".into(),
            ));
        }
        self.processors.validate_stages(tool_result, SYNC_STAGES)?;
        self.processors.validate_stages(llm_response, SYNC_STAGES)?;
        if ruza_max_output_retries > 0
            && self.processors.has_stage(output, ProcessorStage::Output)?
        {
            return Err(Error::Invalid(
                "output processor cannot be combined with structured retry".into(),
            ));
        }
        Ok(())
    }

    /// Registers an Agent; the tools it references must already be registered.
    pub fn register_agent(&mut self, agent: crate::AgentDefinition) -> Result<()> {
        let agent = self.prepare_tool_search(agent)?;
        let key = (agent.id.clone(), agent.version.clone());
        if self.agent_versions.contains_key(&key) {
            return Err(Error::Conflict(
                "agent version is already registered".into(),
            ));
        }
        agent.model.validate()?;
        for fallback in &agent.fallback_models {
            if matches!(fallback, crate::AgentModel::Scripted { .. }) {
                return Err(Error::Invalid(
                    "scripted models cannot be fallback models".into(),
                ));
            }
            fallback.validate()?;
        }
        validate_agent_delegates(&agent.delegates, agent.tools.iter().map(String::as_str))?;
        for (alias, description) in &agent.delegate_descriptions {
            if !agent.delegates.iter().any(|it| it.alias == *alias) {
                return Err(Error::Invalid(format!(
                    "a description is given for {alias}, which is no delegate of the agent"
                )));
            }
            if description.trim().is_empty() || description.len() > MAX_DELEGATE_DESCRIPTION_BYTES {
                return Err(Error::Invalid(format!(
                    "the description of delegate {alias} must have 1 to {MAX_DELEGATE_DESCRIPTION_BYTES} bytes"
                )));
            }
        }
        if agent.max_steps == 0
            || agent.max_steps > crate::agent::MAX_AGENT_STEPS
            || agent.max_concurrent_tools == 0
            || agent.max_concurrent_tools > crate::agent::MAX_CONCURRENT_TOOLS
        {
            return Err(Error::Invalid("invalid model execution limits".into()));
        }
        agent.model_settings.validate()?;
        if let Some(budget) = &agent.context_budget {
            budget.validate()?;
        }
        if let Some(cache) = &agent.response_cache {
            cache.validate()?;
        }
        self.validate_agent_processors(
            &agent.input_processors,
            &agent.output_processors,
            &agent.tool_result_processors,
            &agent.llm_response_processors,
            agent.ruza_max_output_retries,
        )?;
        if let Some(output) = &agent.structured_output {
            crate::schema::compile(&output.schema)?;
        }
        if agent.tools.iter().any(|id| !self.tools.contains_key(id)) {
            return Err(Error::Invalid(
                "agent uses a tool that is unregistered or has no current version selected".into(),
            ));
        }
        let bindings = agent
            .tools
            .iter()
            .map(|id| {
                self.tools
                    .get(id)
                    .map(|tool| (id.clone(), tool.definition.version.clone()))
                    .ok_or_else(|| Error::Conflict("current tool version is not selected".into()))
            })
            .collect::<Result<std::collections::BTreeMap<_, _>>>()?;
        let id = agent.id.clone();
        let model_ref = crate::config::ModelRef {
            id: id.clone(),
            version: agent.version.clone(),
        };
        self.register_model_source(model_ref, id.clone(), agent.model.clone())?;
        self.agent_tool_bindings.insert(key.clone(), bindings);
        self.agent_versions.insert(key, agent.clone());
        let count = self
            .agent_versions
            .keys()
            .filter(|(name, _)| name == &id)
            .count();
        if count == 1 {
            self.agents.insert(id, agent);
        } else if !self
            .explicit_current
            .contains(&(crate::DefinitionKind::Agent, id.clone()))
        {
            self.agents.remove(&id);
        }
        Ok(())
    }
    /// Builds a local binding from a registered static exact version without opening a workspace or selecting a current version.
    pub fn local_delegate_binding(
        &self,
        alias: impl Into<String>,
        child: &crate::DefinitionRef,
    ) -> Result<crate::delegation::DelegateBinding> {
        crate::delegation::validate_agent(child)?;
        let agent = self
            .agent_version(&child.id, &child.version)
            .ok_or_else(|| {
                Error::NotFound("static agent exact version is not registered".into())
            })?;
        let snapshot = self.agent_definition_snapshot_version(&child.id, &child.version)?;
        let binding = crate::delegation::DelegateBinding {
            alias: alias.into(),
            address: crate::delegation::AgentAddress::Local {
                agent: child.clone(),
            },
            definition_hash: crate::delegation::agent_definition_hash(&snapshot)?,
            max_steps: agent.max_steps,
        };
        binding.validate()?;
        Ok(binding)
    }
    /// Registers a sequential workflow; step IDs must be unique and referenced tools registered.
    /// Data compatibility between adjacent steps is checked at execution time, not guaranteed at compile time.
    pub fn register_workflow(&mut self, workflow: Workflow) -> Result<()> {
        if is_background_agent_workflow(&workflow.id) {
            return Err(Error::Invalid(
                "workflow ID uses a reserved background namespace".into(),
            ));
        }
        self.register_workflow_inner(workflow)
    }
    fn register_workflow_inner(&mut self, workflow: Workflow) -> Result<()> {
        workflow.validate()?;
        self.validate_node(&workflow.root)?;
        let key = (workflow.id.clone(), workflow.version.clone());
        if self.workflow_versions.contains_key(&key) {
            return Err(Error::Conflict(
                "workflow version is already registered".into(),
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        Self::collect_direct_tools(&workflow.root, &mut ids);
        let bindings = ids
            .into_iter()
            .map(|id| {
                self.tools
                    .get(&id)
                    .map(|tool| (id.clone(), tool.definition.version.clone()))
                    .ok_or_else(|| Error::Conflict("current tool version is not selected".into()))
            })
            .collect::<Result<std::collections::BTreeMap<_, _>>>()?;
        let id = workflow.id.clone();
        self.workflow_tool_bindings.insert(key.clone(), bindings);
        self.workflow_versions.insert(key, workflow.clone());
        let count = self
            .workflow_versions
            .keys()
            .filter(|(name, _)| name == &id)
            .count();
        if count == 1 {
            self.workflows.insert(id, workflow);
        } else if !self
            .explicit_current
            .contains(&(crate::DefinitionKind::Workflow, id.clone()))
        {
            self.workflows.remove(&id);
        }
        Ok(())
    }
    fn collect_direct_tools(node: &WorkflowNode, ids: &mut std::collections::BTreeSet<String>) {
        match node {
            WorkflowNode::Map { .. } | WorkflowNode::Delegate { .. } => {}
            WorkflowNode::ForEach { body, .. } => Self::collect_direct_tools(body, ids),
            WorkflowNode::Tool { tool_id, .. } => {
                ids.insert(tool_id.clone());
            }
            WorkflowNode::Sequence { steps, .. } => {
                for node in steps {
                    Self::collect_direct_tools(node, ids);
                }
            }
            WorkflowNode::Parallel { branches, .. } => {
                for node in branches {
                    Self::collect_direct_tools(node, ids);
                }
            }
            WorkflowNode::Branch {
                predicate,
                on_true,
                on_false,
                ..
            } => {
                Self::collect_direct_tools(predicate, ids);
                Self::collect_direct_tools(on_true, ids);
                Self::collect_direct_tools(on_false, ids);
            }
            WorkflowNode::DoUntil {
                body, condition, ..
            }
            | WorkflowNode::While {
                body, condition, ..
            }
            | WorkflowNode::DoWhile {
                body, condition, ..
            } => {
                Self::collect_direct_tools(body, ids);
                Self::collect_direct_tools(condition, ids);
            }
            WorkflowNode::Workflow { .. }
            | WorkflowNode::Agent { .. }
            | WorkflowNode::Wait { .. }
            | WorkflowNode::Sleep { .. } => {}
        }
    }
    pub(crate) fn agent_bindings(
        &self,
        id: &str,
        version: &str,
    ) -> Result<&std::collections::BTreeMap<String, String>> {
        self.agent_tool_bindings
            .get(&(id.to_owned(), version.to_owned()))
            .ok_or_else(|| Error::Conflict("agent tool binding does not exist".into()))
    }
    pub(crate) fn workflow_bindings(
        &self,
        id: &str,
        version: &str,
    ) -> Result<&std::collections::BTreeMap<String, String>> {
        self.workflow_tool_bindings
            .get(&(id.to_owned(), version.to_owned()))
            .ok_or_else(|| Error::Conflict("workflow tool binding does not exist".into()))
    }
    fn validate_node(&self, node: &WorkflowNode) -> Result<()> {
        match node {
            WorkflowNode::Delegate { binding, .. } => binding.validate()?,
            WorkflowNode::Map { .. } | WorkflowNode::Sleep { .. } => {}
            WorkflowNode::ForEach { body, .. } => self.validate_node(body)?,
            WorkflowNode::Wait { condition, .. } => {
                crate::suspension::validate_condition(condition)?
            }
            WorkflowNode::Tool { tool_id, .. } => {
                #[cfg(feature = "code-mode")]
                if self
                    .tools
                    .get(tool_id)
                    .is_some_and(|tool| tool.execution == ToolExecution::CodeMode)
                {
                    return Err(Error::Invalid(
                        "code mode requires an Agent permission scope".into(),
                    ));
                }
                if self
                    .tools
                    .get(tool_id)
                    .is_some_and(|tool| tool.execution == ToolExecution::BackgroundWorkflow)
                {
                    return Err(Error::Invalid(
                        "background workflow tools require a top-level Agent".into(),
                    ));
                }
                if !self.tools.contains_key(tool_id) {
                    if self.has_any_version(&crate::DefinitionKind::Tool, tool_id) {
                        return Err(Error::Conflict(format!(
                            "tool has multiple versions and no current version is set: {tool_id}"
                        )));
                    }
                    return Err(Error::Invalid(format!("tool does not exist: {tool_id}")));
                }
            }
            WorkflowNode::Sequence { steps, .. } => {
                for node in steps {
                    self.validate_node(node)?;
                }
            }
            WorkflowNode::Parallel { branches, .. } => {
                for node in branches {
                    self.validate_node(node)?;
                }
            }
            WorkflowNode::Branch {
                predicate,
                on_true,
                on_false,
                ..
            } => {
                self.validate_node(predicate)?;
                self.validate_node(on_true)?;
                self.validate_node(on_false)?;
            }
            WorkflowNode::DoUntil {
                body, condition, ..
            }
            | WorkflowNode::While {
                body, condition, ..
            }
            | WorkflowNode::DoWhile {
                body, condition, ..
            } => {
                self.validate_node(body)?;
                self.validate_node(condition)?;
            }
            WorkflowNode::Workflow {
                workflow_id,
                version,
                ..
            } => {
                if is_background_agent_workflow(workflow_id) {
                    return Err(Error::Invalid(
                        "internal background workflow cannot be nested".into(),
                    ));
                }
                self.workflow_version(workflow_id, version).ok_or_else(|| {
                    Error::Conflict("nested workflow version is not registered".into())
                })?;
            }
            WorkflowNode::Agent {
                agent_id, version, ..
            } => {
                if self.has_static_agent_id(agent_id) {
                    self.agent_version(agent_id, version).ok_or_else(|| {
                        Error::Conflict("nested agent version is not registered".into())
                    })?;
                }
            }
        }
        Ok(())
    }
    fn node_require_approval_bound(
        &self,
        node: &WorkflowNode,
        bindings: &std::collections::BTreeMap<String, String>,
    ) -> Result<bool> {
        Ok(match node {
            WorkflowNode::Delegate { .. } => true,
            WorkflowNode::Map { .. } => false,
            WorkflowNode::ForEach { body, .. } => {
                self.node_require_approval_bound(body, bindings)?
            }
            WorkflowNode::Wait { .. } | WorkflowNode::Sleep { .. } => false,
            WorkflowNode::Tool { tool_id, .. } => {
                let version = bindings
                    .get(tool_id)
                    .ok_or_else(|| Error::Conflict("tool binding does not exist".into()))?;
                self.tool_version(tool_id, version)
                    .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?
                    .definition
                    .require_approval
            }
            WorkflowNode::Sequence { steps, .. } => {
                let mut yes = false;
                for node in steps {
                    yes |= self.node_require_approval_bound(node, bindings)?;
                }
                yes
            }
            WorkflowNode::Parallel { branches, .. } => {
                let mut yes = false;
                for node in branches {
                    yes |= self.node_require_approval_bound(node, bindings)?;
                }
                yes
            }
            WorkflowNode::Branch {
                predicate,
                on_true,
                on_false,
                ..
            } => {
                self.node_require_approval_bound(predicate, bindings)?
                    | self.node_require_approval_bound(on_true, bindings)?
                    | self.node_require_approval_bound(on_false, bindings)?
            }
            WorkflowNode::DoUntil {
                body, condition, ..
            }
            | WorkflowNode::While {
                body, condition, ..
            }
            | WorkflowNode::DoWhile {
                body, condition, ..
            } => {
                self.node_require_approval_bound(body, bindings)?
                    | self.node_require_approval_bound(condition, bindings)?
            }
            WorkflowNode::Workflow {
                workflow_id,
                version,
                ..
            } => self.require_approval(&crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: workflow_id.clone(),
                version: version.clone(),
            })?,
            WorkflowNode::Agent {
                agent_id, version, ..
            } => self.require_approval(&crate::DefinitionRef {
                kind: crate::DefinitionKind::Agent,
                id: agent_id.clone(),
                version: version.clone(),
            })?,
        })
    }
    pub(crate) fn node_has_wait(&self, node: &WorkflowNode) -> Result<bool> {
        Ok(match node {
            WorkflowNode::Delegate { .. } => true,
            WorkflowNode::Map { .. } => false,
            WorkflowNode::ForEach { body, .. } => self.node_has_wait(body)?,
            WorkflowNode::Wait { .. } | WorkflowNode::Sleep { .. } => true,
            WorkflowNode::Tool { .. } | WorkflowNode::Agent { .. } => false,
            WorkflowNode::Sequence { steps, .. } => {
                let mut yes = false;
                for child in steps {
                    yes |= self.node_has_wait(child)?;
                }
                yes
            }
            WorkflowNode::Parallel { branches, .. } => {
                let mut yes = false;
                for child in branches {
                    yes |= self.node_has_wait(child)?;
                }
                yes
            }
            WorkflowNode::Branch {
                predicate,
                on_true,
                on_false,
                ..
            } => {
                self.node_has_wait(predicate)?
                    | self.node_has_wait(on_true)?
                    | self.node_has_wait(on_false)?
            }
            WorkflowNode::DoUntil {
                body, condition, ..
            }
            | WorkflowNode::While {
                body, condition, ..
            }
            | WorkflowNode::DoWhile {
                body, condition, ..
            } => self.node_has_wait(body)? | self.node_has_wait(condition)?,
            WorkflowNode::Workflow {
                workflow_id,
                version,
                ..
            } => self.node_has_wait(
                &self
                    .workflow_version(workflow_id, version)
                    .ok_or_else(|| {
                        Error::Conflict("nested workflow version does not exist".into())
                    })?
                    .root,
            )?,
        })
    }
    /// Whether an exact version requires tool approval or input waits.
    pub fn requires_interaction(&self, reference: &crate::DefinitionRef) -> Result<bool> {
        let approval = self.require_approval(reference)?;
        let wait = if reference.kind == crate::DefinitionKind::Workflow {
            self.node_has_wait(
                &self
                    .workflow_version(&reference.id, &reference.version)
                    .ok_or_else(|| Error::NotFound("workflow version does not exist".into()))?
                    .root,
            )?
        } else {
            false
        };
        Ok(approval || wait)
    }
    /// Recursively checks whether an exact version and its bound dependencies require approval.
    pub fn require_approval(&self, reference: &crate::DefinitionRef) -> Result<bool> {
        match reference.kind {
            crate::DefinitionKind::Tool => Ok(self
                .tool_version(&reference.id, &reference.version)
                .ok_or_else(|| Error::NotFound("tool version does not exist".into()))?
                .definition
                .require_approval),
            crate::DefinitionKind::Agent => {
                let bindings = self.agent_bindings(&reference.id, &reference.version)?;
                let mut yes = false;
                for (id, version) in bindings {
                    yes |= self
                        .tool_version(id, version)
                        .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?
                        .definition
                        .require_approval;
                }
                Ok(yes)
            }
            crate::DefinitionKind::Workflow => {
                let workflow = self
                    .workflow_version(&reference.id, &reference.version)
                    .ok_or_else(|| Error::NotFound("workflow version does not exist".into()))?;
                self.node_require_approval_bound(
                    &workflow.root,
                    self.workflow_bindings(&reference.id, &reference.version)?,
                )
            }
            crate::DefinitionKind::Scorer => {
                Err(Error::NotFound("scorer version does not exist".into()))
            }
        }
    }
    /// Sets the description of a registered tool version for catalogs and model tool definitions.
    pub fn describe_tool(
        &mut self,
        id: &str,
        version: &str,
        description: impl Into<String>,
    ) -> Result<()> {
        let description = description.into();
        let tool = self
            .tool_versions
            .get_mut(&(id.to_owned(), version.to_owned()))
            .ok_or_else(|| Error::NotFound("tool version does not exist".into()))?;
        tool.definition.description = description.clone();
        if let Some(current) = self.tools.get_mut(id)
            && current.definition.version == version
        {
            current.definition.description = description;
        }
        Ok(())
    }
    /// Marks a registered tool version as read-only: it changes nothing anywhere. Unguarded calls
    /// can then execute concurrently, and any error the tool returns goes to the model with its
    /// message instead of leaving the outcome unknown.
    pub fn set_tool_read_only(&mut self, id: &str, version: &str, read_only: bool) -> Result<()> {
        let tool = self
            .tool_versions
            .get_mut(&(id.to_owned(), version.to_owned()))
            .ok_or_else(|| Error::NotFound("tool version does not exist".into()))?;
        if read_only && !matches!(tool.execution, ToolExecution::External) {
            return Err(Error::Invalid(
                "built-in state-changing tool cannot be marked read-only".into(),
            ));
        }
        tool.definition.read_only = read_only;
        if let Some(current) = self.tools.get_mut(id)
            && current.definition.version == version
        {
            current.definition.read_only = read_only;
        }
        Ok(())
    }
    /// Replaces [`model_text`] for a tool whose outputs have an envelope around their text.
    #[cfg(feature = "mcp")]
    pub(crate) fn set_model_text(&mut self, id: &str, read: fn(&Value) -> Result<String>) {
        if let Some(tool) = self.tools.get_mut(id) {
            tool.model_text = read;
            let version = (id.to_owned(), tool.definition.version.clone());
            if let Some(tool) = self.tool_versions.get_mut(&version) {
                tool.model_text = read;
            }
        }
    }
    /// Attaches a model-output formatter to a registered tool version; durable ledgers and events still store the full JSON output.
    pub fn set_tool_model_output_formatter<F>(
        &mut self,
        id: &str,
        version: &str,
        formatter: F,
    ) -> Result<()>
    where
        F: Fn(&Value) -> String + Send + Sync + 'static,
    {
        let formatter: Arc<ModelOutputFormatter> = Arc::new(formatter);
        let tool = self
            .tool_versions
            .get_mut(&(id.to_owned(), version.to_owned()))
            .ok_or_else(|| Error::NotFound("tool version does not exist".into()))?;
        tool.model_output_formatter = Some(formatter.clone());
        if let Some(current) = self.tools.get_mut(id)
            && current.definition.version == version
        {
            current.model_output_formatter = Some(formatter);
        }
        Ok(())
    }
    pub(crate) fn agent_version(&self, id: &str, version: &str) -> Option<&crate::AgentDefinition> {
        self.agent_versions
            .get(&(id.to_owned(), version.to_owned()))
    }
    pub(crate) fn workflow_version(&self, id: &str, version: &str) -> Option<&Workflow> {
        self.workflow_versions
            .get(&(id.to_owned(), version.to_owned()))
    }
    /// Registers the search tool over the agent's searchable tools and grants it to the agent.
    fn prepare_tool_search(
        &mut self,
        mut agent: crate::AgentDefinition,
    ) -> Result<crate::AgentDefinition> {
        let Some(search) = agent.tool_search.clone() else {
            return Ok(agent);
        };
        agent
            .tools
            .retain(|tool| tool != crate::tool_search::SEARCH_TOOL);
        search.validate(&agent.tools)?;
        let mut catalog = Vec::new();
        for id in &agent.tools {
            if search.always.contains(id) {
                continue;
            }
            let tool = self.tools.get(id).ok_or_else(|| {
                Error::Invalid(
                    "agent uses a tool that is unregistered or has no current version selected"
                        .into(),
                )
            })?;
            catalog.push(crate::tool_search::CatalogEntry {
                name: id.clone(),
                description: tool.display_description().to_owned(),
            });
        }
        let version = crate::tool_search::catalog_version(&catalog);
        if self
            .tool_version(crate::tool_search::SEARCH_TOOL, &version)
            .is_none()
        {
            let limit = search.max_results;
            let catalog = Arc::new(catalog);
            self.register_tool::<crate::tool_search::SearchInput, serde_json::Value, _>(
                crate::tool_search::SEARCH_TOOL,
                version.clone(),
                false,
                move |_, input| {
                    if input.query.trim().is_empty() {
                        return Err(Error::Invalid("search query is empty".into()));
                    }
                    Ok(crate::tool_search::search(&catalog, &input.query, limit))
                },
            )?;
            self.describe_tool(
                crate::tool_search::SEARCH_TOOL,
                &version,
                "Find tools by keywords. Tools in the result can be called from your next step.",
            )?;
            self.set_tool_read_only(crate::tool_search::SEARCH_TOOL, &version, true)?;
        }
        // The agent binds exactly this catalog's search tool.
        self.set_current_definition(&crate::DefinitionRef {
            kind: crate::DefinitionKind::Tool,
            id: crate::tool_search::SEARCH_TOOL.into(),
            version,
        })?;
        agent.tools.push(crate::tool_search::SEARCH_TOOL.to_owned());
        Ok(agent)
    }

    pub(crate) fn tool_version(&self, id: &str, version: &str) -> Option<&Tool> {
        self.tool_versions.get(&(id.to_owned(), version.to_owned()))
    }
    pub(crate) fn registered_refs(&self) -> Vec<crate::DefinitionRef> {
        let mut refs = Vec::new();
        for (id, version) in self.tool_versions.keys() {
            refs.push(crate::DefinitionRef {
                kind: crate::DefinitionKind::Tool,
                id: id.clone(),
                version: version.clone(),
            });
        }
        for (id, version) in self.workflow_versions.keys() {
            refs.push(crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: id.clone(),
                version: version.clone(),
            });
        }
        for (id, version) in self.agent_versions.keys() {
            refs.push(crate::DefinitionRef {
                kind: crate::DefinitionKind::Agent,
                id: id.clone(),
                version: version.clone(),
            });
        }
        refs
    }
    pub(crate) fn current_refs(&self) -> Vec<crate::DefinitionRef> {
        let mut refs = Vec::new();
        for (id, tool) in &self.tools {
            refs.push(crate::DefinitionRef {
                kind: crate::DefinitionKind::Tool,
                id: id.clone(),
                version: tool.definition.version.clone(),
            });
        }
        for (id, workflow) in &self.workflows {
            refs.push(crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: id.clone(),
                version: workflow.version.clone(),
            });
        }
        for (id, agent) in &self.agents {
            refs.push(crate::DefinitionRef {
                kind: crate::DefinitionKind::Agent,
                id: id.clone(),
                version: agent.version.clone(),
            });
        }
        refs
    }
    pub(crate) fn has_version(&self, reference: &crate::DefinitionRef) -> bool {
        let key = (reference.id.clone(), reference.version.clone());
        match reference.kind {
            crate::DefinitionKind::Tool => self.tool_versions.contains_key(&key),
            crate::DefinitionKind::Workflow => self.workflow_versions.contains_key(&key),
            crate::DefinitionKind::Agent => self.agent_versions.contains_key(&key),
            crate::DefinitionKind::Scorer => false,
        }
    }
    pub(crate) fn has_any_version(&self, kind: &crate::DefinitionKind, id: &str) -> bool {
        match kind {
            crate::DefinitionKind::Tool => self.tool_versions.keys().any(|(name, _)| name == id),
            crate::DefinitionKind::Workflow => {
                self.workflow_versions.keys().any(|(name, _)| name == id)
            }
            crate::DefinitionKind::Agent => self.agent_versions.keys().any(|(name, _)| name == id),
            crate::DefinitionKind::Scorer => false,
        }
    }
    pub(crate) fn definition_versions(
        &self,
        kind: &crate::DefinitionKind,
        id: &str,
    ) -> Vec<CatalogDefinition> {
        let mut definitions = match kind {
            crate::DefinitionKind::Tool => self
                .tool_versions
                .iter()
                .filter(|((name, _), _)| name == id)
                .map(|(_, tool)| CatalogDefinition {
                    id: tool.definition.id.clone(),
                    name: tool.definition.id.clone(),
                    description: tool.display_description().to_owned(),
                    title: tool.definition.title.clone(),
                    request_context_schema: tool.definition.request_context_schema.clone(),
                    version: tool.definition.version.clone(),
                    input_schema: tool.definition.input_schema.clone(),
                    output_schema: tool.definition.output_schema.clone(),
                    require_approval: Some(tool.definition.require_approval),
                    unavailable_reason: None,
                })
                .collect::<Vec<_>>(),
            crate::DefinitionKind::Agent => self
                .agent_versions
                .iter()
                .filter(|((name, _), _)| name == id)
                .map(|(_, agent)| CatalogDefinition {
                    id: agent.id.clone(),
                    name: agent.id.clone(),
                    description: String::new(),
                    version: agent.version.clone(),
                    title: None,
                    request_context_schema: None,
                    input_schema: serde_json::json!({"type":"string"}),
                    output_schema: agent
                        .structured_output
                        .as_ref()
                        .map(|output| output.schema.clone())
                        .unwrap_or_else(|| serde_json::json!({"type":"string"})),
                    require_approval: None,
                    unavailable_reason: None,
                })
                .collect(),
            crate::DefinitionKind::Workflow => self
                .workflow_versions
                .iter()
                .filter(|((name, _), _)| name == id)
                .map(|(_, workflow)| CatalogDefinition {
                    id: workflow.id.clone(),
                    name: workflow.id.clone(),
                    description: String::new(),
                    version: workflow.version.clone(),
                    title: None,
                    request_context_schema: None,
                    input_schema: self.node_boundary_schema(
                        &workflow.root,
                        true,
                        &workflow.id,
                        &workflow.version,
                    ),
                    output_schema: self.node_boundary_schema(
                        &workflow.root,
                        false,
                        &workflow.id,
                        &workflow.version,
                    ),
                    require_approval: self
                        .require_approval(&crate::DefinitionRef {
                            kind: crate::DefinitionKind::Workflow,
                            id: workflow.id.clone(),
                            version: workflow.version.clone(),
                        })
                        .ok(),
                    unavailable_reason: None,
                })
                .collect(),
            crate::DefinitionKind::Scorer => Vec::new(),
        };
        definitions.sort_by(|a, b| a.version.cmp(&b.version));
        definitions
    }
    pub(crate) fn validate_initial_workflow_input(
        &self,
        id: &str,
        version: &str,
        input: &Value,
    ) -> Result<()> {
        let workflow = self
            .workflow_version(id, version)
            .ok_or_else(|| Error::Conflict("workflow version does not exist".into()))?;
        self.validate_initial_node(&workflow.root, id, version, input)
    }
    fn validate_initial_node(
        &self,
        node: &WorkflowNode,
        owner_id: &str,
        owner_version: &str,
        input: &Value,
    ) -> Result<()> {
        match node {
            WorkflowNode::Tool { tool_id, .. } => {
                let version = self
                    .workflow_bindings(owner_id, owner_version)?
                    .get(tool_id)
                    .ok_or_else(|| Error::Conflict("tool binding does not exist".into()))?;
                self.tool_version(tool_id, version)
                    .ok_or_else(|| Error::Conflict("tool version does not exist".into()))?
                    .validate_input(input)
            }
            WorkflowNode::Sequence { steps, .. } => {
                if let Some(first) = steps.first() {
                    self.validate_initial_node(first, owner_id, owner_version, input)
                } else {
                    Ok(())
                }
            }
            WorkflowNode::Workflow {
                workflow_id,
                version,
                ..
            } => self.validate_initial_workflow_input(workflow_id, version, input),
            _ => Ok(()),
        }
    }
    fn node_boundary_schema(
        &self,
        node: &WorkflowNode,
        input: bool,
        owner_id: &str,
        owner_version: &str,
    ) -> Value {
        match node {
            WorkflowNode::ForEach { .. } => serde_json::json!({"type":"array"}),
            WorkflowNode::Tool { tool_id, .. } => self
                .workflow_bindings(owner_id, owner_version)
                .ok()
                .and_then(|bindings| bindings.get(tool_id))
                .and_then(|version| self.tool_version(tool_id, version))
                .map(|tool| {
                    if input {
                        tool.definition.input_schema.clone()
                    } else {
                        tool.definition.output_schema.clone()
                    }
                })
                .unwrap_or_else(|| serde_json::json!({})),
            WorkflowNode::Sequence { steps, .. } => {
                (if input { steps.first() } else { steps.last() })
                    .map(|node| self.node_boundary_schema(node, input, owner_id, owner_version))
                    .unwrap_or_else(|| serde_json::json!({}))
            }
            WorkflowNode::Workflow {
                workflow_id,
                version,
                ..
            } => self
                .workflow_version(workflow_id, version)
                .map(|workflow| {
                    self.node_boundary_schema(&workflow.root, input, workflow_id, version)
                })
                .unwrap_or_else(|| serde_json::json!({})),
            _ => serde_json::json!({}),
        }
    }
    pub fn catalog(&self) -> Catalog {
        let mut tools: Vec<_> = self
            .tools
            .values()
            .map(|t| CatalogDefinition {
                id: t.definition.id.clone(),
                name: t.definition.id.clone(),
                description: t.display_description().to_owned(),
                title: t.definition.title.clone(),
                request_context_schema: t.definition.request_context_schema.clone(),
                version: t.definition.version.clone(),
                input_schema: t.definition.input_schema.clone(),
                output_schema: t.definition.output_schema.clone(),
                require_approval: Some(t.definition.require_approval),
                unavailable_reason: None,
            })
            .collect();
        tools.sort_by(|a, b| a.id.cmp(&b.id));
        let mut workflows: Vec<_> = self
            .workflows
            .values()
            .filter(|w| !is_background_agent_workflow(&w.id))
            .map(|w| CatalogDefinition {
                id: w.id.clone(),
                name: w.id.clone(),
                description: String::new(),
                version: w.version.clone(),
                title: None,
                request_context_schema: None,
                input_schema: self.node_boundary_schema(&w.root, true, &w.id, &w.version),
                output_schema: self.node_boundary_schema(&w.root, false, &w.id, &w.version),
                require_approval: self
                    .require_approval(&crate::DefinitionRef {
                        kind: crate::DefinitionKind::Workflow,
                        id: w.id.clone(),
                        version: w.version.clone(),
                    })
                    .ok(),
                unavailable_reason: None,
            })
            .collect();
        workflows.sort_by(|a, b| a.id.cmp(&b.id));
        Catalog {
            agents: self
                .agents
                .values()
                .filter(|agent| {
                    !crate::memory::observations::semantic::is_internal_agent(&agent.id)
                })
                .map(|a| {
                    let (provider, model) = a.model.provider_model();
                    CatalogDefinition {
                        id: a.id.clone(),
                        name: a.id.clone(),
                        description: String::new(),
                        version: a.version.clone(),
                        title: Some(format!("{provider}/{model}")),
                        request_context_schema: None,
                        input_schema: serde_json::json!({"type":"string"}),
                        output_schema: a
                            .structured_output
                            .as_ref()
                            .map(|output| output.schema.clone())
                            .unwrap_or_else(|| serde_json::json!({"type":"string"})),
                        require_approval: self
                            .require_approval(&crate::DefinitionRef {
                                kind: crate::DefinitionKind::Agent,
                                id: a.id.clone(),
                                version: a.version.clone(),
                            })
                            .ok(),
                        unavailable_reason: None,
                    }
                })
                .collect(),
            workflows,
            tools,
        }
    }
}

#[cfg(test)]
mod registration_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn agent_step_and_tool_concurrency_limits_are_bounded() {
        let agent = |id: &str| {
            crate::AgentDefinition::new(
                id,
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("ok")],
                },
            )
        };
        let mut registry = Registry::new();
        registry
            .register_agent(
                agent("largest")
                    .with_max_steps(crate::MAX_AGENT_STEPS)
                    .with_max_concurrent_tools(crate::MAX_CONCURRENT_TOOLS),
            )
            .unwrap();
        for invalid in [
            agent("too-many-steps").with_max_steps(crate::MAX_AGENT_STEPS + 1),
            agent("too-many-tools").with_max_concurrent_tools(crate::MAX_CONCURRENT_TOOLS + 1),
            agent("no-steps").with_max_steps(0),
        ] {
            assert!(matches!(
                registry.register_agent(invalid),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn approval_fields_read_old_names_and_write_only_new_names() {
        for approved in [false, true] {
            let old = json!({
                "id":"tool", "version":"1", "input_schema":{}, "output_schema":{},
                "requires_approval":approved
            });
            let tool: ToolDefinition = serde_json::from_value(old).unwrap();
            assert_eq!(tool.require_approval, approved);
            let wire = serde_json::to_value(&tool).unwrap();
            assert_eq!(wire["require_approval"], approved);
            assert!(wire.get("requires_approval").is_none());
            for duplicate in [json!(approved), Value::Null] {
                let mut wire = wire.clone();
                wire["requires_approval"] = duplicate;
                assert!(serde_json::from_value::<ToolDefinition>(wire).is_err());
            }
            let mut missing = wire.clone();
            missing.as_object_mut().unwrap().remove("require_approval");
            assert!(serde_json::from_value::<ToolDefinition>(missing).is_err());
            let mut invalid = wire;
            invalid["require_approval"] = Value::Null;
            assert!(serde_json::from_value::<ToolDefinition>(invalid).is_err());
        }
        for approved in [Value::Bool(true), Value::Bool(false), Value::Null] {
            let catalog: CatalogDefinition = serde_json::from_value(json!({
                "id":"tool", "name":"tool", "description":"", "version":"1",
                "input_schema":{}, "output_schema":{}, "requires_approval":approved.clone()
            }))
            .unwrap();
            let wire = serde_json::to_value(catalog).unwrap();
            assert_eq!(wire["require_approval"], approved);
            assert!(wire.get("requires_approval").is_none());
            let mut duplicate = wire;
            duplicate["requires_approval"] = Value::Null;
            assert!(serde_json::from_value::<CatalogDefinition>(duplicate).is_err());
        }
    }

    #[test]
    fn loops_keep_condition_tool_bindings_and_sleep_interaction() {
        let mut registry = Registry::new();
        registry
            .register_tool::<bool, bool, _>("condition", "1", true, |_, value| Ok(value))
            .unwrap();
        for (id, root) in [
            (
                "until",
                WorkflowNode::dountil(
                    "loop",
                    WorkflowNode::sleep("pause", 0),
                    WorkflowNode::tool("check", "condition"),
                    2,
                ),
            ),
            (
                "while",
                WorkflowNode::dowhile(
                    "loop",
                    WorkflowNode::sleep("pause", 0),
                    WorkflowNode::tool("check", "condition"),
                    2,
                ),
            ),
        ] {
            registry
                .register_workflow(crate::Workflow::new(id, "1", root))
                .unwrap();
        }
        registry
            .register_tool::<bool, bool, _>("condition", "2", false, |_, value| Ok(value))
            .unwrap();
        for id in ["until", "while"] {
            let reference = crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: id.into(),
                version: "1".into(),
            };
            assert_eq!(
                registry.workflow_bindings(id, "1").unwrap()["condition"],
                "1"
            );
            assert!(registry.require_approval(&reference).unwrap());
            assert!(registry.requires_interaction(&reference).unwrap());
        }
        assert!(
            registry
                .node_has_wait(&WorkflowNode::sleep("pause", 0))
                .unwrap()
        );
    }

    #[cfg(feature = "code-mode")]
    #[test]
    fn code_mode_registration_freezes_backend_and_rejects_workflow_use() {
        let mut registry = Registry::new();
        registry.register_code_mode("execute_js", "1").unwrap();
        let tool = registry.tool_version("execute_js", "1").unwrap();
        assert!(!tool.definition.read_only);
        assert_eq!(
            tool.snapshot().unwrap()["_ruza_execution"]["backend"],
            "quickjs:rquickjs-0.14.0:bridge-v1"
        );
        assert!(tool.validate_input(&json!({"code": "return 1;"})).is_ok());
        assert!(
            tool.validate_input(&json!({"code": "return 1;", "tools": []}))
                .is_err()
        );
        assert!(
            registry
                .set_tool_read_only("execute_js", "1", true)
                .is_err()
        );
        assert!(registry.register_code_mode("execute_js", "1").is_err());
        assert!(
            registry
                .register_workflow(Workflow::new(
                    "script",
                    "1",
                    WorkflowNode::tool("run", "execute_js")
                ))
                .is_err()
        );
    }

    #[tokio::test]
    async fn duplicate_tool_rejection_preserves_original_handler() {
        let mut registry = Registry::new();
        registry
            .register_tool::<String, String, _>("example", "1", false, |_, _| Ok("first".into()))
            .unwrap();
        assert!(matches!(
            registry.register_tool::<String, String, _>("example", "1", false, |_, _| Ok(
                "second".into()
            )),
            Err(Error::Conflict(_))
        ));
        let tool = registry.tool_version("example", "1").unwrap();
        let context = ToolContext {
            tool_call_id: "call".into(),
            agent_id: None,
            workflow_id: None,
            run_id: "".into(),
            thread_id: "".into(),
            resource_id: String::new(),
            request_context: serde_json::json!({}),
            cancelled: tokio_util::sync::CancellationToken::new(),
            workflow_state: None,
            progress: None,
        };
        assert_eq!(context.tool_call_id(), "call");
        assert_eq!(context.agent_id(), None);
        assert_eq!(context.workflow_id(), None);
        assert_eq!(
            (tool.handler)(context, json!("input")).await.unwrap(),
            json!("first")
        );
        assert_eq!(
            registry.tools["example"].snapshot().unwrap(),
            tool.snapshot().unwrap()
        );
    }
    #[test]
    fn reserved_memory_tool_conflicts_do_not_change_snapshot() {
        let mut registry = Registry::new();
        assert!(matches!(
            registry.register_tool::<String, String, _>(
                "ruza_memory_update",
                "1",
                false,
                |_, v| Ok(v)
            ),
            Err(Error::Conflict(_))
        ));
        registry
            .register_working_memory_tool(crate::memory::WorkingMemoryTarget::Thread, true)
            .unwrap();
        let before = registry
            .tool_version("ruza_memory_update", "1")
            .unwrap()
            .snapshot()
            .unwrap();
        assert!(matches!(
            registry
                .register_working_memory_tool(crate::memory::WorkingMemoryTarget::Resource, false),
            Err(Error::Conflict(_))
        ));
        let definition = ToolDefinition {
            id: "ruza_memory_update".into(),
            version: "2".into(),
            title: None,
            request_context_schema: None,
            description: String::new(),
            input_schema: json!({}),
            output_schema: json!({}),
            require_approval: false,
            read_only: false,
            strict: false,
        };
        assert!(matches!(
            registry.register_dynamic_tool(definition, |_, v| async move { Ok(v) }),
            Err(Error::Conflict(_))
        ));
        assert!(
            registry
                .set_tool_read_only("ruza_memory_update", "1", true)
                .is_err()
        );
        let tool = registry.tool_version("ruza_memory_update", "1").unwrap();
        assert_eq!(
            tool.execution,
            ToolExecution::WorkingMemoryUpdate {
                target: crate::memory::WorkingMemoryTarget::Thread
            }
        );
        assert_eq!(tool.snapshot().unwrap(), before);
    }

    #[test]
    fn tool_read_only_strict_and_model_output_formatter_preserve_default_snapshots() {
        let mut registry = Registry::new();
        registry
            .register_tool::<String, Value, _>("read", "1", false, |_, path| {
                Ok(json!({"path": path, "lines": 42}))
            })
            .unwrap();
        let default_snap = registry
            .tool_version("read", "1")
            .unwrap()
            .snapshot()
            .unwrap();
        assert!(default_snap.get("read_only").is_none());
        assert!(default_snap.get("strict").is_none());
        registry.set_tool_read_only("read", "1", true).unwrap();
        registry
            .set_tool_model_output_formatter("read", "1", |value| {
                format!(
                    "{}: {} lines",
                    value["path"].as_str().unwrap_or(""),
                    value["lines"]
                )
            })
            .unwrap();
        let updated = registry.tool_version("read", "1").unwrap();
        assert!(updated.definition.read_only);
        assert_eq!(updated.snapshot().unwrap()["read_only"], json!(true));
        assert_eq!(
            updated
                .format_model_output(&json!({"path": "src/lib.rs", "lines": 42}))
                .unwrap(),
            "src/lib.rs: 42 lines"
        );
    }

    #[test]
    fn the_model_reads_text_as_it_is_and_other_values_as_json() {
        let code = "fn main() {\n\tprintln!(\"hi\");\n}\n";
        assert_eq!(model_text(&json!(code)).unwrap(), code);
        assert_eq!(model_text(&json!("")).unwrap(), r#""""#);
        assert_eq!(model_text(&json!({"a": "b"})).unwrap(), r#"{"a":"b"}"#);
        assert_eq!(model_text(&json!(["a"])).unwrap(), r#"["a"]"#);
    }
}
