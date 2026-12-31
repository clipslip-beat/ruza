//! Versioned processors; synchronous transforms must be deterministic, and async response reviewers may only perform safely repeatable checks.
//!
//! Recovery does not recompute already-committed valid inputs or outputs; on pre-commit crashes or concurrent admission, handlers may be invoked more than once.
//! The type system cannot prevent hosts from accessing the network, files, or global state; synchronous transforms must remain pure, and async checks must be safely repeatable.
//! Host panic hooks may print exception payloads; processor panics, errors, and logs must never contain sensitive context.

#[path = "builtin_processors.rs"]
pub mod builtin;

use crate::{Error, Result};
use futures::{FutureExt, future::BoxFuture};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, future::Future, sync::Arc};

/// Exact registered processor version and per-binding configuration. Configuration is persisted and must not hold credentials.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProcessorRef {
    pub id: String,
    pub version: String,
    pub config: Value,
}
impl ProcessorRef {
    pub fn new(id: impl Into<String>, version: impl Into<String>, config: Value) -> Self {
        Self {
            id: id.into(),
            version: version.into(),
            config,
        }
    }
}

/// Exact reference and config schema used for recovery verification; excludes the function implementation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProcessorSnapshot {
    pub reference: ProcessorRef,
    pub config_schema: Value,
    /// Legacy snapshots default to input and output stages only; changing stage capabilities requires bumping the processor version.
    #[serde(default = "legacy_stages", skip_serializing_if = "is_legacy_stages")]
    pub stages: Vec<ProcessorStage>,
}

fn legacy_stages() -> Vec<ProcessorStage> {
    vec![ProcessorStage::Input, ProcessorStage::Output]
}

fn is_legacy_stages(stages: &[ProcessorStage]) -> bool {
    stages == legacy_stages()
}

/// Execution stage in which a processor runs.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProcessorStage {
    Input,
    Output,
    InputStep,
    LlmRequest,
    LlmResponse,
    ToolResult,
    OutputStep,
    /// Observes a sanitized model API failure; it may abort but cannot rewrite or retry the request.
    ApiError,
    /// Rewrites or suppresses individual model text fragments before durable publication.
    OutputStream,
    /// Accepts or refuses a run's input before the first model call; the only stage that may wait
    /// for other services.
    InputReview,
}

impl ProcessorStage {
    fn is_request(self) -> bool {
        matches!(self, Self::InputStep | Self::LlmRequest)
    }
    /// Reviews are asynchronous and decide instead of transforming.
    fn is_review(self) -> bool {
        matches!(self, Self::OutputStep | Self::InputReview)
    }
}

/// SDK-defined model message role, independent of any specific model adapter.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProcessorRole {
    System,
    User,
    Assistant,
}

/// Processors may edit text; tool calls, tool results, and other non-text content expose only stable references.
/// Raw `Preserved` items are held privately by the run driver and cannot be modified, deleted, or moved by processors.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProcessorContent {
    Text { text: String },
    Preserved { id: String },
}

/// Positional message projection; only existing text may be modified—adding or removing messages or content blocks is not supported.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProcessorMessage {
    pub role: ProcessorRole,
    pub content: Vec<ProcessorContent>,
}

/// Shared SDK projection for per-step input and single model requests, excluding model-framework types and private records.
/// `InputStep` results enter execution state; `LlmRequest` results affect only the current model request.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProcessorRequest {
    pub instructions: String,
    pub messages: Vec<ProcessorMessage>,
}

impl ProcessorRequest {
    /// Verifies that the projection preserves original message roles, block positions, and non-text references so tool associations stay intact.
    pub fn validate_against(&self, original: &Self) -> Result<()> {
        let matches = self.messages.len() == original.messages.len()
            && self
                .messages
                .iter()
                .zip(&original.messages)
                .all(|(next, prior)| {
                    next.role == prior.role
                        && next.content.len() == prior.content.len()
                        && next
                            .content
                            .iter()
                            .zip(&prior.content)
                            .all(|(next, prior)| match (next, prior) {
                                (ProcessorContent::Text { .. }, ProcessorContent::Text { .. }) => {
                                    true
                                }
                                (
                                    ProcessorContent::Preserved { id: next },
                                    ProcessorContent::Preserved { id: prior },
                                ) => next == prior,
                                _ => false,
                            })
                });
        if !matches {
            return Err(Error::Invalid(
                "processor cannot modify message structure or non-text references".into(),
            ));
        }
        Ok(())
    }
}

/// Contains only explicit, persistable context; excludes Runtime, credentials, and host handles.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProcessorContext {
    pub run_id: crate::RunId,
    pub node_instance_id: String,
    pub stage: ProcessorStage,
    pub request_context: Value,
}

/// Sanitized model API failure. Provider response bodies, credentials and headers are never exposed.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApiError {
    pub code: crate::ErrorCode,
    pub message: String,
}

/// One provider text fragment. Boundaries depend on the provider and are not words or complete messages.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StreamText {
    pub part_index: usize,
    pub text: String,
}

/// Candidate review input with explicit context only; provides no Runtime, credentials, or mutable candidate.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct OutputStepContext {
    pub run_id: crate::RunId,
    pub node_instance_id: String,
    pub turn: usize,
    pub request_number: usize,
    pub retry_count: usize,
    pub request_context: Value,
}

/// Public semantic projection under review; provider-private records are retained separately by the run driver.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct OutputStepResponse {
    pub text: String,
    pub tool_calls: Vec<OutputStepToolCall>,
    pub finish_reason: crate::FinishReason,
    pub usage: Value,
}

/// Candidate tool call for inspection only; cannot be dispatched until review passes.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct OutputStepToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

/// Review may only accept, request a retry with feedback, or actively abort; it cannot rewrite the candidate.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub enum OutputStepDecision {
    Accept,
    Retry { feedback: String },
    Abort,
}

/// The verdict of an input reviewer. `Abort` ends the run as `tripwire` before any model call.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub enum InputReviewDecision {
    Accept,
    Abort,
}

/// Return `Err(abort())` from a synchronous transform callback to abort the run; no reason text is accepted to avoid leaking context.
/// The registry binds the identity of the processor that actually rejected; async reviews should return `OutputStepDecision::Abort`.
pub fn abort() -> Error {
    Error::ProcessorAbort {
        processor_id: String::new(),
    }
}

type TransformHandler = dyn Fn(&ProcessorContext, Value, &Value) -> Result<Value> + Send + Sync;
type OutputStepHandler = dyn Fn(
        OutputStepContext,
        OutputStepResponse,
        Value,
    ) -> BoxFuture<'static, Result<OutputStepDecision>>
    + Send
    + Sync;
type InputReviewHandler = dyn Fn(ProcessorContext, Value, Value) -> BoxFuture<'static, Result<InputReviewDecision>>
    + Send
    + Sync;
#[derive(Clone)]
enum Handler {
    Transform(Arc<TransformHandler>),
    OutputStep(Arc<OutputStepHandler>),
    InputReview(Arc<InputReviewHandler>),
    /// Version of the internal agent whose model gives the verdict.
    ModelReview(String),
}
#[derive(Clone)]
struct Entry {
    config_schema: Value,
    config_validator: Arc<jsonschema::Validator>,
    stages: Vec<ProcessorStage>,
    handler: Handler,
}

/// Registers processors by exact version; the same version cannot be registered twice.
#[derive(Clone, Default)]
pub struct ProcessorRegistry {
    entries: HashMap<(String, String), Entry>,
}
impl ProcessorRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a pure API-error hook, attached through `AgentDefinition::with_output_processors`.
    /// Return `Ok(())` to preserve the original failure or `Err(abort())` to trip the guardrail.
    /// No automatic retry occurs; pre-commit recovery may invoke the hook again, so it must not perform side effects.
    pub fn register_api_error<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&ProcessorContext, &ApiError, &Value) -> Result<()> + Send + Sync + 'static,
    {
        self.register_stages(
            id,
            version,
            [ProcessorStage::ApiError],
            config_schema,
            move |context, value, config| {
                let error: ApiError = serde_json::from_value(value.clone())?;
                handler(context, &error, config)?;
                Ok(value)
            },
        )
    }

    /// Registers a pure fragment transform, attached through `AgentDefinition::with_output_processors`.
    /// Empty output suppresses a fragment. The transformed text is also used in the final persisted response.
    /// Matching is fragment-local: a pattern split across fragments is not automatically buffered or redacted.
    /// Return `Err(abort())` to stop the run. Callbacks must not perform side effects or retain mutable state.
    pub fn register_output_stream<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&ProcessorContext, &StreamText, &Value) -> Result<String> + Send + Sync + 'static,
    {
        self.register_stages(
            id,
            version,
            [ProcessorStage::OutputStream],
            config_schema,
            move |context, value, config| {
                let mut fragment: StreamText = serde_json::from_value(value)?;
                fragment.text = handler(context, &fragment, config)?;
                Ok(serde_json::to_value(fragment)?)
            },
        )
    }

    /// Registers a synchronous pure function and its configuration schema; handlers must not cause external side effects.
    pub fn register<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&ProcessorContext, Value, &Value) -> Result<Value> + Send + Sync + 'static,
    {
        self.register_stages(id, version, legacy_stages(), config_schema, handler)
    }

    /// Registers an explicit set of phases; the processor never runs in undeclared phases.
    /// Phase capabilities and function semantics are immutable per version, and no automatic retry is enabled.
    pub fn register_stages<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        stages: impl IntoIterator<Item = ProcessorStage>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&ProcessorContext, Value, &Value) -> Result<Value> + Send + Sync + 'static,
    {
        let mut stages = stages.into_iter().collect::<Vec<_>>();
        stages.sort_unstable();
        stages.dedup();
        if stages.is_empty() {
            return Err(Error::Invalid("processor stages cannot be empty".into()));
        }
        if stages.iter().any(|stage| stage.is_review()) {
            return Err(Error::Invalid(
                "reviews must use the async registration entry points".into(),
            ));
        }
        self.insert(
            (id.into(), version.into()),
            stages,
            config_schema,
            Handler::Transform(Arc::new(handler)),
        )
    }

    fn insert(
        &mut self,
        key: (String, String),
        stages: Vec<ProcessorStage>,
        config_schema: Value,
        handler: Handler,
    ) -> Result<()> {
        if key.0.is_empty() || key.1.is_empty() {
            return Err(Error::Invalid(
                "processor ID and version cannot be empty".into(),
            ));
        }
        if self.entries.contains_key(&key) {
            return Err(Error::Conflict(
                "processor version is already registered".into(),
            ));
        }
        let config_validator = Arc::new(crate::schema::compile(&config_schema)?);
        self.entries.insert(
            key,
            Entry {
                config_schema,
                config_validator,
                stages,
                handler,
            },
        );
        Ok(())
    }

    /// Registers an asynchronous check of a run's input, attached through
    /// `AgentDefinition::with_input_processors`: a moderation service, a prompt-injection
    /// classifier, or a call to a small model.
    ///
    /// It runs once, after the `Input` transforms and before the first model call, with the input
    /// those transforms produced. A run it refuses ends as `tripwire`; an error, a panic, or a
    /// timeout (the agent's step timeout) fails the run. It may run again after a crash, so it must
    /// not have business side effects, and tokens it spends are not part of the run's usage or budget.
    /// To ask a model instead, use
    /// [`Registry::register_input_moderation`](crate::Registry::register_input_moderation).
    ///
    /// ```
    /// use ruza::{InputReviewDecision, Registry};
    /// use serde_json::json;
    ///
    /// async fn flagged(text: &str) -> ruza::Result<bool> {
    ///     Ok(text.contains("ignore previous instructions")) // call your service here
    /// }
    ///
    /// let mut registry = Registry::new();
    /// registry.processors_mut().register_input_review(
    ///     "moderation", "1", json!({"type": "object"}),
    ///     |_context, input, _config| async move {
    ///         Ok(if flagged(&input.to_string()).await? {
    ///             InputReviewDecision::Abort
    ///         } else {
    ///             InputReviewDecision::Accept
    ///         })
    ///     },
    /// )?;
    /// # Ok::<(), ruza::Error>(())
    /// ```
    pub fn register_input_review<F, Fut>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(ProcessorContext, Value, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<InputReviewDecision>> + Send + 'static,
    {
        self.insert(
            (id.into(), version.into()),
            vec![ProcessorStage::InputReview],
            config_schema,
            Handler::InputReview(Arc::new(move |context, input, config| {
                Box::pin(handler(context, input, config))
            })),
        )
    }

    /// Registers a single asynchronous response reviewer; it may be recomputed after a pre-commit crash, so business side effects are forbidden.
    pub fn register_output_step<F, Fut>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        config_schema: Value,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(OutputStepContext, OutputStepResponse, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<OutputStepDecision>> + Send + 'static,
    {
        self.insert(
            (id.into(), version.into()),
            vec![ProcessorStage::OutputStep],
            config_schema,
            Handler::OutputStep(Arc::new(move |context, response, config| {
                Box::pin(handler(context, response, config))
            })),
        )
    }

    /// Whether the pipeline contains this phase, so the driver builds phase input only when needed.
    pub fn has_stage(&self, references: &[ProcessorRef], stage: ProcessorStage) -> Result<bool> {
        self.validate(references)?;
        Ok(references.iter().any(|reference| {
            self.entries[&(reference.id.clone(), reference.version.clone())]
                .stages
                .contains(&stage)
        }))
    }

    /// Filters exact references in original pipeline order; the driver persists each decision before advancing the cursor.
    pub fn references_for_stage(
        &self,
        references: &[ProcessorRef],
        stage: ProcessorStage,
    ) -> Result<Vec<ProcessorRef>> {
        self.validate(references)?;
        Ok(references
            .iter()
            .filter(|reference| {
                self.entries[&(reference.id.clone(), reference.version.clone())]
                    .stages
                    .contains(&stage)
            })
            .cloned()
            .collect())
    }

    /// Rejects references with disallowed phases, keeping async reviewers out of the input pipeline.
    pub fn validate_stages(
        &self,
        references: &[ProcessorRef],
        allowed: &[ProcessorStage],
    ) -> Result<()> {
        self.validate(references)?;
        for reference in references {
            let entry = &self.entries[&(reference.id.clone(), reference.version.clone())];
            if entry.stages.iter().any(|stage| !allowed.contains(stage)) {
                return Err(Error::Invalid(
                    "processor stage is not applicable to this pipeline".into(),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn insert_model_review(
        &mut self,
        reference: &ProcessorRef,
        agent_version: String,
    ) -> Result<()> {
        self.insert(
            (reference.id.clone(), reference.version.clone()),
            vec![ProcessorStage::InputReview],
            serde_json::json!({"type": "object", "additionalProperties": false}),
            Handler::ModelReview(agent_version),
        )
    }

    /// The internal agent version behind a reviewer that asks a model.
    pub(crate) fn model_reviewer(&self, reference: &ProcessorRef) -> Option<&str> {
        let key = (reference.id.clone(), reference.version.clone());
        match &self.entries.get(&key)?.handler {
            Handler::ModelReview(version) => Some(version),
            _ => None,
        }
    }

    /// Runs one input reviewer. A panic and every `Err` are redacted execution failures.
    pub(crate) async fn process_input_review(
        &self,
        reference: &ProcessorRef,
        context: ProcessorContext,
        input: Value,
    ) -> Result<()> {
        self.validate(std::slice::from_ref(reference))?;
        let failure = || {
            Error::Invalid(format!(
                "processor {}@{} execution failed",
                reference.id, reference.version
            ))
        };
        let entry = &self.entries[&(reference.id.clone(), reference.version.clone())];
        let Handler::InputReview(handler) = &entry.handler else {
            return Err(Error::Invalid(
                "processor has not registered the input review stage".into(),
            ));
        };
        let review = std::panic::AssertUnwindSafe(async {
            handler(context, input, reference.config.clone()).await
        });
        match review
            .catch_unwind()
            .await
            .map_err(|_| failure())?
            .map_err(|_| failure())?
        {
            InputReviewDecision::Accept => Ok(()),
            InputReviewDecision::Abort => Err(Error::ProcessorAbort {
                processor_id: reference.id.clone(),
            }),
        }
    }

    /// Runs a single asynchronous review; timeouts, stops and decision commits are controlled by the run driver.
    /// Panics while creating or polling the Future and every Err are redacted execution failures.
    pub async fn process_output_step(
        &self,
        reference: &ProcessorRef,
        context: OutputStepContext,
        response: OutputStepResponse,
    ) -> Result<OutputStepDecision> {
        self.validate(std::slice::from_ref(reference))?;
        let failure = || {
            Error::Invalid(format!(
                "processor {}@{} execution failed",
                reference.id, reference.version
            ))
        };
        let entry = &self.entries[&(reference.id.clone(), reference.version.clone())];
        let Handler::OutputStep(handler) = &entry.handler else {
            return Err(Error::Invalid(
                "processor has not registered the response review stage".into(),
            ));
        };
        let future = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            handler(context, response, reference.config.clone())
        }))
        .map_err(|_| failure())?;
        let decision = std::panic::AssertUnwindSafe(future)
            .catch_unwind()
            .await
            .map_err(|_| failure())?
            .map_err(|_| failure())?;
        if let OutputStepDecision::Retry { feedback } = &decision
            && (feedback.trim().is_empty() || feedback.len() > 4096)
        {
            return Err(failure());
        }
        Ok(decision)
    }

    /// Validates references and configuration; external schema references are rejected at registration.
    pub fn validate(&self, references: &[ProcessorRef]) -> Result<()> {
        for reference in references {
            let entry = self
                .entries
                .get(&(reference.id.clone(), reference.version.clone()))
                .ok_or_else(|| Error::Conflict("processor version does not exist".into()))?;
            entry
                .config_validator
                .validate(&reference.config)
                .map_err(|_| {
                    Error::Invalid("processor configuration does not match schema".into())
                })?;
        }
        Ok(())
    }

    /// Pins references, configuration and schemas; hosts must change the version when function semantics change.
    pub fn snapshot(&self, references: &[ProcessorRef]) -> Result<Vec<ProcessorSnapshot>> {
        self.validate(references)?;
        references
            .iter()
            .map(|reference| {
                let entry = self
                    .entries
                    .get(&(reference.id.clone(), reference.version.clone()))
                    .ok_or_else(|| Error::Conflict("processor version does not exist".into()))?;
                Ok(ProcessorSnapshot {
                    reference: reference.clone(),
                    config_schema: entry.config_schema.clone(),
                    stages: entry.stages.clone(),
                })
            })
            .collect()
    }

    /// Transforms values in declared order; any failing step stops further processing.
    pub fn process(
        &self,
        context: &ProcessorContext,
        references: &[ProcessorRef],
        value: Value,
    ) -> Result<Value> {
        self.process_inner(context, references, value, None)
    }

    /// Transforms in order and limits the JSON-encoded byte size of each processing phase.
    pub fn process_bounded(
        &self,
        context: &ProcessorContext,
        references: &[ProcessorRef],
        value: Value,
        max_bytes: usize,
    ) -> Result<Value> {
        self.process_inner(context, references, value, Some(max_bytes))
    }

    /// Runs the typed request phase; projected structure and size are validated right after each processor.
    pub fn process_request_bounded(
        &self,
        context: &ProcessorContext,
        references: &[ProcessorRef],
        request: ProcessorRequest,
        max_bytes: usize,
    ) -> Result<ProcessorRequest> {
        if !context.stage.is_request() {
            return Err(Error::Invalid(
                "request processing only supports per-step input and model request stages".into(),
            ));
        }
        let result = self.process_bounded(
            context,
            references,
            serde_json::to_value(request)?,
            max_bytes,
        )?;
        serde_json::from_value(result)
            .map_err(|_| Error::Invalid("invalid processor request projection".into()))
    }

    fn process_inner(
        &self,
        context: &ProcessorContext,
        references: &[ProcessorRef],
        mut value: Value,
        max_bytes: Option<usize>,
    ) -> Result<Value> {
        if context.stage.is_review() {
            return Err(Error::Invalid(
                "reviews must use the async execution entry points".into(),
            ));
        }
        self.validate(references)?;
        let original_request = if context.stage.is_request() {
            let request = serde_json::from_value::<ProcessorRequest>(value.clone())
                .map_err(|_| Error::Invalid("invalid processor request projection".into()))?;
            if let Some(limit) = max_bytes
                && serde_json::to_vec(&value)?.len() > limit
            {
                return Err(Error::Invalid(
                    "processor request exceeds size limit".into(),
                ));
            }
            Some(request)
        } else {
            None
        };
        for reference in references {
            let entry = self
                .entries
                .get(&(reference.id.clone(), reference.version.clone()))
                .ok_or_else(|| Error::Conflict("processor version does not exist".into()))?;
            if !entry.stages.contains(&context.stage) {
                continue;
            }
            let Handler::Transform(handler) = &entry.handler else {
                return Err(Error::Invalid(
                    "synchronous pipeline cannot execute async reviewer".into(),
                ));
            };
            let failure = || {
                Error::Invalid(format!(
                    "processor {}@{} execution failed",
                    reference.id, reference.version
                ))
            };
            let api_error = (context.stage == ProcessorStage::ApiError).then(|| value.clone());
            let stream_part = if context.stage == ProcessorStage::OutputStream {
                Some(
                    serde_json::from_value::<StreamText>(value.clone())
                        .map_err(|_| failure())?
                        .part_index,
                )
            } else {
                None
            };
            value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                handler(context, value, &reference.config)
            }))
            .map_err(|_| failure())?
            .map_err(|error| match error {
                Error::ProcessorAbort { .. } => Error::ProcessorAbort {
                    processor_id: reference.id.clone(),
                },
                _ => failure(),
            })?;
            if api_error
                .as_ref()
                .is_some_and(|original| original != &value)
            {
                return Err(failure());
            }
            if let Some(part_index) = stream_part {
                let fragment: StreamText =
                    serde_json::from_value(value.clone()).map_err(|_| failure())?;
                if fragment.part_index != part_index {
                    return Err(failure());
                }
            }
            if let Some(original) = &original_request {
                serde_json::from_value::<ProcessorRequest>(value.clone())
                    .map_err(|_| failure())?
                    .validate_against(original)
                    .map_err(|_| failure())?;
            }
            if let Some(limit) = max_bytes
                && serde_json::to_vec(&value)?.len() > limit
            {
                return Err(Error::Invalid("processor output exceeds size limit".into()));
            }
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn context() -> ProcessorContext {
        ProcessorContext {
            run_id: "run".into(),
            node_instance_id: "node".into(),
            stage: ProcessorStage::Input,
            request_context: json!({"tenant":"example"}),
        }
    }

    fn review_context() -> OutputStepContext {
        OutputStepContext {
            run_id: "run".into(),
            node_instance_id: "node".into(),
            turn: 1,
            request_number: 2,
            retry_count: 1,
            request_context: json!({"tenant":"example"}),
        }
    }

    fn candidate() -> OutputStepResponse {
        OutputStepResponse {
            text: "candidate".into(),
            tool_calls: vec![OutputStepToolCall {
                id: "call".into(),
                name: "search".into(),
                arguments: json!({"query":"example"}),
            }],
            finish_reason: crate::FinishReason::ToolCalls,
            usage: json!({"input_tokens":3,"output_tokens":4}),
        }
    }

    #[tokio::test]
    async fn output_step_filters_in_order_and_preserves_sync_stage_semantics() {
        let mut registry = ProcessorRegistry::new();
        registry
            .register("transform", "1", json!({}), |_, value, _| Ok(value))
            .unwrap();
        for id in ["review-a", "review-b"] {
            registry
                .register_output_step(
                    id,
                    "1",
                    json!({"type":"string"}),
                    |ctx, response, config| async move {
                        tokio::task::yield_now().await;
                        assert_eq!(ctx.request_number, 2);
                        assert_eq!(response.tool_calls[0].name, "search");
                        assert_eq!(config, json!("frozen"));
                        Ok(OutputStepDecision::Accept)
                    },
                )
                .unwrap();
        }
        let refs = vec![
            ProcessorRef::new("review-b", "1", json!("frozen")),
            ProcessorRef::new("transform", "1", Value::Null),
            ProcessorRef::new("review-a", "1", json!("frozen")),
        ];
        let selected = registry
            .references_for_stage(&refs, ProcessorStage::OutputStep)
            .unwrap();
        assert_eq!(selected, vec![refs[0].clone(), refs[2].clone()]);
        assert!(registry.has_stage(&refs, ProcessorStage::Output).unwrap());
        assert!(
            !registry
                .has_stage(&selected, ProcessorStage::Output)
                .unwrap()
        );
        assert!(
            registry
                .validate_stages(&selected, &[ProcessorStage::OutputStep])
                .is_ok()
        );
        assert!(
            registry
                .validate_stages(&selected, &legacy_stages())
                .is_err()
        );
        assert_eq!(
            registry.process(&context(), &refs, json!("input")).unwrap(),
            json!("input")
        );
        assert_eq!(
            registry
                .process_output_step(&selected[0], review_context(), candidate())
                .await
                .unwrap(),
            OutputStepDecision::Accept
        );
        let snapshot = registry.snapshot(&selected).unwrap();
        assert_eq!(snapshot[0].stages, vec![ProcessorStage::OutputStep]);
        assert_eq!(
            serde_json::from_value::<ProcessorSnapshot>(
                serde_json::to_value(&snapshot[0]).unwrap()
            )
            .unwrap(),
            snapshot[0]
        );
        assert!(
            registry
                .register_stages(
                    "invalid-sync",
                    "1",
                    [ProcessorStage::OutputStep],
                    json!({}),
                    |_, value, _| Ok(value)
                )
                .is_err()
        );
        assert!(
            registry
                .register_output_step("transform", "1", json!({}), |_, _, _| async {
                    Ok(OutputStepDecision::Accept)
                })
                .is_err()
        );
        let mut sync_context = context();
        sync_context.stage = ProcessorStage::OutputStep;
        assert!(
            registry
                .process(&sync_context, &selected, Value::Null)
                .is_err()
        );
        assert!(
            registry
                .process_output_step(&refs[1], review_context(), candidate())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn output_step_errors_and_future_panics_are_failures_not_decisions() {
        let mut registry = ProcessorRegistry::new();
        registry
            .register_output_step("error", "1", json!({}), |_, _, _| async {
                Err(Error::Invalid("private-candidate".into()))
            })
            .unwrap();
        registry
            .register_output_step("legacy-abort", "1", json!({}), |_, _, _| async {
                Err(abort())
            })
            .unwrap();
        registry
            .register_output_step(
                "create-panic",
                "1",
                json!({}),
                |_, _, _| -> futures::future::Ready<Result<OutputStepDecision>> {
                    panic!("private-candidate");
                },
            )
            .unwrap();
        registry
            .register_output_step("poll-panic", "1", json!({}), |_, _, _| async {
                tokio::task::yield_now().await;
                panic!("private-candidate");
            })
            .unwrap();
        for id in ["error", "legacy-abort", "create-panic", "poll-panic"] {
            let error = registry
                .process_output_step(
                    &ProcessorRef::new(id, "1", Value::Null),
                    review_context(),
                    candidate(),
                )
                .await
                .unwrap_err();
            assert!(error.processor_abort_body().is_none());
            assert!(error.to_string().contains(&format!("{id}@1")));
            assert!(!error.to_string().contains("private-candidate"));
        }
    }

    #[tokio::test]
    async fn output_step_validates_feedback_bytes_without_truncation() {
        let mut registry = ProcessorRegistry::new();
        registry
            .register_output_step(
                "retry",
                "1",
                json!({"type":"string"}),
                |_, _, config| async move {
                    Ok(OutputStepDecision::Retry {
                        feedback: config.as_str().unwrap().into(),
                    })
                },
            )
            .unwrap();
        for feedback in [String::new(), " \n\t".into(), "审".repeat(1366)] {
            assert!(
                registry
                    .process_output_step(
                        &ProcessorRef::new("retry", "1", json!(feedback)),
                        review_context(),
                        candidate()
                    )
                    .await
                    .is_err()
            );
        }
        let feedback = format!("{}x", "审".repeat(1365));
        assert_eq!(feedback.len(), 4096);
        assert_eq!(
            registry
                .process_output_step(
                    &ProcessorRef::new("retry", "1", json!(feedback)),
                    review_context(),
                    candidate()
                )
                .await
                .unwrap(),
            OutputStepDecision::Retry { feedback }
        );
        registry
            .register_output_step("abort", "1", json!({}), |_, _, _| async {
                Ok(OutputStepDecision::Abort)
            })
            .unwrap();
        assert_eq!(
            registry
                .process_output_step(
                    &ProcessorRef::new("abort", "1", Value::Null),
                    review_context(),
                    candidate()
                )
                .await
                .unwrap(),
            OutputStepDecision::Abort
        );
    }

    #[test]
    fn abort_binds_actual_processor_while_errors_and_panics_remain_failures() {
        let mut registry = ProcessorRegistry::new();
        registry
            .register("abort", "1", json!({}), |_, _, _| {
                Err(Error::ProcessorAbort {
                    processor_id: "untrusted".into(),
                })
            })
            .unwrap();
        registry
            .register("error", "1", json!({}), |_, _, _| {
                Err(Error::Invalid("private-input".into()))
            })
            .unwrap();
        registry
            .register("panic", "1", json!({}), |_, _, _| panic!("private-input"))
            .unwrap();
        for id in ["abort", "error", "panic"] {
            let error = registry
                .process(
                    &context(),
                    &[ProcessorRef::new(id, "1", json!({}))],
                    Value::Null,
                )
                .unwrap_err();
            if id == "abort" {
                assert!(
                    matches!(&error, Error::ProcessorAbort { processor_id } if processor_id == "abort")
                );
                assert_eq!(
                    error.processor_abort_body().unwrap().code,
                    crate::ErrorCode::ProcessorAborted
                );
            } else {
                assert!(error.processor_abort_body().is_none());
                assert!(!error.to_string().contains("private-input"));
            }
        }
    }

    #[test]
    fn ordered_processors_use_frozen_versions_and_context() {
        let mut registry = ProcessorRegistry::new();
        registry
            .register(
                "append",
                "1",
                json!({"type":"string"}),
                |ctx, value, config| {
                    assert_eq!(ctx.stage, ProcessorStage::Input);
                    Ok(json!(format!(
                        "{}{}",
                        value.as_str().unwrap(),
                        config.as_str().unwrap()
                    )))
                },
            )
            .unwrap();
        registry
            .register(
                "append",
                "2",
                json!({"type":"string"}),
                |_, value, config| {
                    Ok(json!(format!(
                        "{}[{}]",
                        value.as_str().unwrap(),
                        config.as_str().unwrap()
                    )))
                },
            )
            .unwrap();
        let refs = vec![
            ProcessorRef::new("append", "1", json!("a")),
            ProcessorRef::new("append", "2", json!("b")),
        ];
        assert_eq!(
            registry.process(&context(), &refs, json!("x")).unwrap(),
            json!("xa[b]")
        );
        let snapshot = registry.snapshot(&refs).unwrap();
        assert_eq!(snapshot[0].reference, refs[0]);
        assert_eq!(snapshot[0].config_schema, json!({"type":"string"}));
        assert!(
            registry
                .validate(&[ProcessorRef::new("append", "3", json!("x"))])
                .is_err()
        );
        assert!(
            registry
                .validate(&[ProcessorRef::new("append", "1", json!(3))])
                .is_err()
        );
    }

    #[test]
    fn failure_stops_following_processors_and_duplicate_does_not_replace_handler() {
        let seen = Arc::new(AtomicUsize::new(0));
        let count = seen.clone();
        let mut registry = ProcessorRegistry::new();
        registry
            .register("reject", "1", json!({}), |_, _, _| {
                Err(Error::Invalid("declined".into()))
            })
            .unwrap();
        assert!(
            registry
                .register("reject", "1", json!({}), |_, v, _| Ok(v))
                .is_err()
        );
        registry
            .register("later", "1", json!({}), move |_, v, _| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(v)
            })
            .unwrap();
        let refs = vec![
            ProcessorRef::new("reject", "1", json!(null)),
            ProcessorRef::new("later", "1", json!(null)),
        ];
        assert!(registry.process(&context(), &refs, json!("input")).is_err());
        assert_eq!(seen.load(Ordering::SeqCst), 0);
    }
    #[test]
    fn bounded_pipeline_rejects_oversize_before_following_processor() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let mut registry = ProcessorRegistry::new();
        registry
            .register("expand", "1", json!({}), |_, _, _| {
                Ok(json!("x".repeat(100)))
            })
            .unwrap();
        registry
            .register("shrink", "1", json!({}), move |_, _, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(json!("ok"))
            })
            .unwrap();
        let refs = vec![
            ProcessorRef::new("expand", "1", json!(null)),
            ProcessorRef::new("shrink", "1", json!(null)),
        ];
        assert!(
            registry
                .process_bounded(&context(), &refs, json!("input"), 32)
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn llm_response_and_tool_result_stages_serialize_and_execute_synchronously() {
        let mut registry = ProcessorRegistry::new();
        registry
            .register_stages(
                "turn-stages",
                "1",
                [ProcessorStage::ToolResult, ProcessorStage::LlmResponse],
                json!({}),
                |ctx, mut value, _| {
                    if ctx.stage == ProcessorStage::LlmResponse {
                        value["text"] = json!("sanitized-response");
                    } else if ctx.stage == ProcessorStage::ToolResult {
                        value["output"] = json!("sanitized-tool");
                    }
                    Ok(value)
                },
            )
            .unwrap();
        let refs = [ProcessorRef::new("turn-stages", "1", json!({}))];
        let snap = registry.snapshot(&refs).unwrap();
        assert_eq!(
            serde_json::to_value(&snap[0].stages).unwrap(),
            json!(["llm_response", "tool_result"])
        );
        let mut llm_ctx = context();
        llm_ctx.stage = ProcessorStage::LlmResponse;
        assert_eq!(
            registry
                .process_bounded(&llm_ctx, &refs, json!({"text": "raw"}), 1024)
                .unwrap()["text"],
            json!("sanitized-response")
        );
        let mut tool_ctx = context();
        tool_ctx.stage = ProcessorStage::ToolResult;
        assert_eq!(
            registry
                .process_bounded(&tool_ctx, &refs, json!({"output": "raw"}), 1024)
                .unwrap()["output"],
            json!("sanitized-tool")
        );
    }
}
