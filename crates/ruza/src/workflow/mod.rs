//! Serializable workflow definitions; execution and checkpointing are handled by the same SDK runtime.

mod executor;
mod owner;
mod state;
mod typed;

pub(crate) use owner::tool_owner;
pub(crate) use state::{StateAccess, state_access_for_context};
pub use state::{StepContext, WorkflowState, WorkflowStateDefinition};
pub use typed::{TypedChain, TypedStep};

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

/// Largest `max_concurrency` a parallel or for-each node accepts.
pub const MAX_NODE_CONCURRENCY: usize = 1024;
/// Largest `max_attempts` a retry policy accepts.
pub const MAX_RETRY_ATTEMPTS: u32 = 1_000;
/// Largest `max_iterations` a loop node accepts; every iteration is persisted, so a runaway loop
/// must stop long before it exhausts storage.
pub const MAX_LOOP_ITERATIONS: u32 = 100_000;

fn check_concurrency(limit: usize) -> Result<()> {
    if limit == 0 || limit > MAX_NODE_CONCURRENCY {
        return Err(Error::Invalid(format!(
            "concurrency limit must be between 1 and {MAX_NODE_CONCURRENCY}"
        )));
    }
    Ok(())
}

/// Workflow definition and immutable version.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Workflow {
    pub id: String,
    pub version: String,
    pub root: WorkflowNode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<WorkflowStateDefinition>,
}

/// Bounded retry and timeout policy for tool calls.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff_ms: u64,
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multiplier: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_backoff_ms: Option<u64>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            backoff_ms: 0,
            timeout_ms: None,
            multiplier: None,
            max_backoff_ms: None,
        }
    }
}

impl RetryPolicy {
    /// Creates a retry policy with fixed backoff and no per-attempt timeout.
    pub fn new(max_attempts: u32, backoff_ms: u64) -> Self {
        Self {
            max_attempts,
            backoff_ms,
            ..Self::default()
        }
    }

    /// Sets the per-attempt execution timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Configures exponential backoff `backoff_ms * multiplier^(attempt - 1)`, optionally clamped to `max_backoff_ms`.
    pub fn with_exponential_backoff(
        mut self,
        multiplier: f64,
        max_backoff_ms: Option<u64>,
    ) -> Self {
        self.multiplier = Some(multiplier);
        self.max_backoff_ms = max_backoff_ms;
        self
    }

    /// Computes the backoff delay in milliseconds after `attempt` (1-based) fails.
    pub(crate) fn backoff_for_attempt(&self, attempt: u32) -> u64 {
        if self.backoff_ms == 0 {
            return 0;
        }
        let exponent = attempt.saturating_sub(1);
        let base = match self.multiplier {
            Some(multiplier) if exponent > 0 => {
                let scaled = (self.backoff_ms as f64) * multiplier.powf(f64::from(exponent));
                if !scaled.is_finite() || scaled >= u64::MAX as f64 {
                    u64::MAX
                } else if scaled <= 0.0 {
                    0
                } else {
                    scaled.round() as u64
                }
            }
            _ => self.backoff_ms,
        };
        match self.max_backoff_ms {
            Some(max_ms) => base.min(max_ms),
            None => base,
        }
    }

    /// Validates bounds on attempt count, backoff intervals, multiplier, and timeout.
    pub fn validate(&self) -> Result<()> {
        if self.max_attempts == 0 || self.timeout_ms == Some(0) {
            return Err(Error::Invalid(
                "retry count and timeout must be greater than zero".into(),
            ));
        }
        if self.max_attempts > MAX_RETRY_ATTEMPTS {
            return Err(Error::Invalid(format!(
                "retry count must not exceed {MAX_RETRY_ATTEMPTS}"
            )));
        }
        if self
            .multiplier
            .is_some_and(|multiplier| !multiplier.is_finite() || multiplier < 1.0)
        {
            return Err(Error::Invalid(
                "retry backoff multiplier must be finite and at least 1.0".into(),
            ));
        }
        let valid_millis = |millis: u64| {
            i64::try_from(millis)
                .ok()
                .and_then(chrono::TimeDelta::try_milliseconds)
                .is_some()
        };
        let max_scheduled_delay = self.backoff_for_attempt(self.max_attempts.saturating_sub(1));
        if !valid_millis(self.backoff_ms)
            || self
                .max_backoff_ms
                .is_some_and(|millis| !valid_millis(millis))
            || (self.max_attempts > 1 && !valid_millis(max_scheduled_delay))
            || self.timeout_ms.is_some_and(|millis| {
                std::time::Instant::now()
                    .checked_add(std::time::Duration::from_millis(millis))
                    .is_none()
            })
        {
            return Err(Error::Invalid(
                "retry interval or timeout out of range".into(),
            ));
        }
        Ok(())
    }
}

fn deserialize_explicit_option_value<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

/// A declarative object field.
///
/// String pointers preserve the compact wire format and read the mapping node's input. Defaults
/// apply only to missing paths; an explicit JSON null remains null. Literal values are never
/// interpreted. [`MapField::Reference`] reads other sources, and [`MapField::Template`] builds a
/// string from several.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(untagged, deny_unknown_fields)]
pub enum MapField {
    Pointer(String),
    Literal {
        value: Value,
    },
    WithDefault {
        pointer: String,
        default: Value,
    },
    /// A JSON Pointer into `from`, with an optional default for missing paths.
    Reference {
        from: MapSource,
        pointer: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default: Option<Value>,
    },
    /// Text with `{{source:pointer}}` placeholders, where source is `input`, `initial`, `context`
    /// or `step:<node id>` (`{{/a}}` is short for `{{input:/a}}`). Strings are inserted as they
    /// are and other values as JSON; a missing value fails the node.
    Template {
        template: String,
    },
}

/// Where a [`MapField::Reference`] reads from. Every source is durable, so replanning after a
/// restart sees the same values.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MapSource {
    /// The mapping node's input.
    Input,
    /// The workflow run's input.
    Initial,
    /// The private request context of the run.
    Context,
    /// The output of an earlier node with this ID (in the same loop iteration when inside one).
    Step(String),
}

/// Values a mapping can read besides its own input.
pub(crate) struct MapSources<'a> {
    pub initial: &'a Value,
    pub context: &'a Value,
    pub step: &'a dyn Fn(&str) -> Option<Value>,
}

impl MapSources<'_> {
    fn read(&self, source: &MapSource, input: &Value, pointer: &str) -> Option<Value> {
        match source {
            MapSource::Input => input.pointer(pointer).cloned(),
            MapSource::Initial => self.initial.pointer(pointer).cloned(),
            MapSource::Context => self.context.pointer(pointer).cloned(),
            MapSource::Step(id) => {
                (self.step)(id).and_then(|output| output.pointer(pointer).cloned())
            }
        }
    }
}

/// Splits `source:pointer` (or a bare pointer) from a template placeholder.
fn template_reference(spec: &str) -> Option<(MapSource, &str)> {
    let spec = spec.trim();
    if spec.starts_with('/') || spec.is_empty() {
        return Some((MapSource::Input, spec));
    }
    let (source, rest) = spec.split_once(':')?;
    Some(match source {
        "input" => (MapSource::Input, rest),
        "initial" => (MapSource::Initial, rest),
        "context" => (MapSource::Context, rest),
        "step" => {
            let (id, pointer) = rest.split_once(':')?;
            (MapSource::Step(id.to_owned()), pointer)
        }
        _ => return None,
    })
}

/// Placeholders of a template in order, as `(start, end, inner)` byte ranges.
fn template_placeholders(template: &str) -> Result<Vec<(usize, usize, &str)>> {
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(open) = template[from..].find("{{") {
        let open = from + open;
        let close = template[open..]
            .find("}}")
            .map(|close| open + close)
            .ok_or_else(|| Error::Invalid("unclosed template placeholder".into()))?;
        found.push((open, close + 2, &template[open + 2..close]));
        from = close + 2;
    }
    Ok(found)
}

impl MapField {
    fn validate(&self) -> Result<()> {
        let pointers: Vec<&str> = match self {
            Self::Pointer(pointer)
            | Self::WithDefault { pointer, .. }
            | Self::Reference { pointer, .. } => vec![pointer],
            Self::Literal { .. } => return Ok(()),
            Self::Template { template } => {
                let mut pointers = Vec::new();
                for (_, _, inner) in template_placeholders(template)? {
                    let (_, pointer) = template_reference(inner)
                        .ok_or_else(|| Error::Invalid("invalid template placeholder".into()))?;
                    pointers.push(pointer);
                }
                pointers
            }
        };
        if let Self::Reference {
            from: MapSource::Step(id),
            ..
        } = self
            && id.is_empty()
        {
            return Err(Error::Invalid("step reference needs a node ID".into()));
        }
        if pointers.iter().any(|pointer| !valid_pointer(pointer)) {
            return Err(Error::Invalid("invalid JSON Pointer format".into()));
        }
        Ok(())
    }

    pub(crate) fn resolve(&self, input: &Value, sources: &MapSources<'_>) -> Option<Value> {
        match self {
            Self::Pointer(pointer) => input.pointer(pointer).cloned(),
            Self::Literal { value } => Some(value.clone()),
            Self::WithDefault { pointer, default } => {
                Some(input.pointer(pointer).unwrap_or(default).clone())
            }
            Self::Reference {
                from,
                pointer,
                default,
            } => sources
                .read(from, input, pointer)
                .or_else(|| default.clone()),
            Self::Template { template } => {
                let mut out = String::with_capacity(template.len());
                let mut last = 0;
                for (start, end, inner) in template_placeholders(template).ok()? {
                    out.push_str(&template[last..start]);
                    let (source, pointer) = template_reference(inner)?;
                    match sources.read(&source, input, pointer)? {
                        Value::String(text) => out.push_str(&text),
                        other => out.push_str(&other.to_string()),
                    }
                    last = end;
                }
                out.push_str(&template[last..]);
                Some(Value::String(out))
            }
        }
    }
}

/// Structured combinator nodes. Condition and exit predicates are nodes returning booleans and cannot hold closures.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkflowNode {
    Tool {
        id: String,
        tool_id: String,
        #[serde(default)]
        retry: RetryPolicy,
    },
    Wait {
        id: String,
        prompt: String,
        condition: crate::suspension::WaitCondition,
    },
    Sleep {
        id: String,
        duration_ms: u64,
    },
    Sequence {
        id: String,
        steps: Vec<WorkflowNode>,
    },
    Branch {
        id: String,
        predicate: Box<WorkflowNode>,
        on_true: Box<WorkflowNode>,
        on_false: Box<WorkflowNode>,
    },
    /// Extracts values from the input using one or more JSON Pointers, with an optional fallback.
    Map {
        id: String,
        #[serde(default)]
        pointer: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fields: Option<BTreeMap<String, MapField>>,
        #[serde(
            default,
            deserialize_with = "deserialize_explicit_option_value",
            skip_serializing_if = "Option::is_none"
        )]
        default: Option<Value>,
    },
    /// Executes the same node for each item in the input array and joins results in original order.
    ForEach {
        id: String,
        body: Box<WorkflowNode>,
        max_concurrency: usize,
    },
    #[serde(rename = "dountil", alias = "repeat")]
    DoUntil {
        id: String,
        body: Box<WorkflowNode>,
        #[serde(alias = "until")]
        condition: Box<WorkflowNode>,
        max_iterations: u32,
    },
    #[serde(rename = "dowhile")]
    DoWhile {
        id: String,
        body: Box<WorkflowNode>,
        condition: Box<WorkflowNode>,
        max_iterations: u32,
    },
    /// Checks the condition before each iteration; executes the body zero times if initially false.
    While {
        id: String,
        body: Box<WorkflowNode>,
        condition: Box<WorkflowNode>,
        max_iterations: u32,
    },
    Parallel {
        id: String,
        branches: Vec<WorkflowNode>,
        max_concurrency: usize,
    },
    Workflow {
        id: String,
        workflow_id: String,
        version: String,
    },
    Agent {
        id: String,
        agent_id: String,
        version: String,
    },
    /// Delegates to an exact version of a local or remote agent via the durable sub-call coordinator.
    Delegate {
        id: String,
        binding: crate::delegation::DelegateBinding,
    },
}

impl WorkflowNode {
    /// Creates a tool node with the default policy.
    pub fn tool(id: impl Into<String>, tool_id: impl Into<String>) -> Self {
        Self::Tool {
            id: id.into(),
            tool_id: tool_id.into(),
            retry: RetryPolicy::default(),
        }
    }

    /// Sets the retry policy when this node is a `WorkflowNode::Tool`; leaves other node kinds unchanged.
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        if let Self::Tool {
            retry: existing, ..
        } = &mut self
        {
            *existing = retry;
        }
        self
    }

    /// Sets `retry.timeout_ms` when this node is a `WorkflowNode::Tool`; leaves other node kinds unchanged.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        if let Self::Tool { retry, .. } = &mut self {
            retry.timeout_ms = Some(timeout_ms);
        }
        self
    }

    /// Extracts the value targeted by a JSON Pointer from the input.
    pub fn map(id: impl Into<String>, pointer: impl Into<String>) -> Self {
        Self::Map {
            id: id.into(),
            pointer: pointer.into(),
            fields: None,
            default: None,
        }
    }

    /// Extracts the value targeted by a JSON Pointer, falling back to `default` when missing.
    pub fn map_default(id: impl Into<String>, pointer: impl Into<String>, default: Value) -> Self {
        Self::Map {
            id: id.into(),
            pointer: pointer.into(),
            fields: None,
            default: Some(default),
        }
    }

    /// Projects multiple JSON Pointers into a JSON object keyed by target field names.
    pub fn map_fields(
        id: impl Into<String>,
        fields: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        Self::Map {
            id: id.into(),
            pointer: String::new(),
            fields: Some(
                fields
                    .into_iter()
                    .map(|(key, pointer)| (key.into(), MapField::Pointer(pointer.into())))
                    .collect(),
            ),
            default: None,
        }
    }

    /// Projects multiple JSON Pointers into a JSON object, using `default` for any missing pointer.
    pub fn map_fields_with_default(
        id: impl Into<String>,
        fields: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
        default: Value,
    ) -> Self {
        Self::Map {
            id: id.into(),
            pointer: String::new(),
            fields: Some(
                fields
                    .into_iter()
                    .map(|(key, pointer)| (key.into(), MapField::Pointer(pointer.into())))
                    .collect(),
            ),
            default: Some(default),
        }
    }

    /// Builds an object from input pointers, literal values, and field-specific defaults.
    ///
    /// This uses the same durable mapping checkpoints as `map_fields` and requires no
    /// registered tool. Use a versioned `TypedStep` for mappings that execute code.
    pub fn map_object(
        id: impl Into<String>,
        fields: impl IntoIterator<Item = (impl Into<String>, MapField)>,
    ) -> Self {
        Self::Map {
            id: id.into(),
            pointer: String::new(),
            fields: Some(
                fields
                    .into_iter()
                    .map(|(key, field)| (key.into(), field))
                    .collect(),
            ),
            default: None,
        }
    }

    /// Executes the same node across array items with bounded in-flight concurrency.
    pub fn for_each(id: impl Into<String>, body: Self, max_concurrency: usize) -> Self {
        Self::ForEach {
            id: id.into(),
            body: Box::new(body),
            max_concurrency,
        }
    }

    /// Creates a node that waits for the caller to submit typed input.
    pub fn wait_input<T: schemars::JsonSchema>(
        id: impl Into<String>,
        prompt: impl Into<String>,
    ) -> Self {
        Self::Wait {
            id: id.into(),
            prompt: prompt.into(),
            condition: crate::suspension::WaitCondition::Input {
                schema: serde_json::json!(schemars::schema_for!(T)),
            },
        }
    }

    /// Waits for a durable signal with the given name and prompt, validating its payload type.
    pub fn wait_signal<T: schemars::JsonSchema>(
        id: impl Into<String>,
        signal_name: impl Into<String>,
        prompt: impl Into<String>,
    ) -> Self {
        Self::Wait {
            id: id.into(),
            prompt: prompt.into(),
            condition: crate::suspension::WaitCondition::Signal {
                name: signal_name.into(),
                schema: serde_json::json!(schemars::schema_for!(T)),
            },
        }
    }

    /// Waits for a durable signal with the given name and validates its payload type.
    pub fn ruza_wait_signal<T: schemars::JsonSchema>(
        id: impl Into<String>,
        name: impl Into<String>,
    ) -> Self {
        Self::Wait {
            id: id.into(),
            prompt: String::new(),
            condition: crate::suspension::WaitCondition::Signal {
                name: name.into(),
                schema: serde_json::json!(schemars::schema_for!(T)),
            },
        }
    }

    /// Waits until the specified RFC 3339 timestamp.
    pub fn sleep_until(id: impl Into<String>, wake_at: impl Into<String>) -> Self {
        Self::Wait {
            id: id.into(),
            prompt: String::new(),
            condition: crate::suspension::WaitCondition::Timer {
                wake_at: wake_at.into(),
            },
        }
    }

    /// Waits for the specified milliseconds starting from when the durable ticket is first created; zero is valid.
    pub fn sleep(id: impl Into<String>, duration_ms: u64) -> Self {
        Self::Sleep {
            id: id.into(),
            duration_ms,
        }
    }

    /// Executes the body at least once and exits when the condition is true; iteration count has an explicit cap.
    pub fn dountil(
        id: impl Into<String>,
        body: Self,
        condition: Self,
        max_iterations: u32,
    ) -> Self {
        Self::DoUntil {
            id: id.into(),
            body: Box::new(body),
            condition: Box::new(condition),
            max_iterations,
        }
    }

    /// Executes the body at least once and exits when the condition is false; iteration count has an explicit cap.
    pub fn dowhile(
        id: impl Into<String>,
        body: Self,
        condition: Self,
        max_iterations: u32,
    ) -> Self {
        Self::DoWhile {
            id: id.into(),
            body: Box::new(body),
            condition: Box::new(condition),
            max_iterations,
        }
    }

    /// Pre-condition loop; still checks the exit condition after reaching the body iteration cap.
    pub fn while_loop(
        id: impl Into<String>,
        condition: Self,
        body: Self,
        max_iterations: u32,
    ) -> Self {
        Self::While {
            id: id.into(),
            body: Box::new(body),
            condition: Box::new(condition),
            max_iterations,
        }
    }

    /// Constructs a node that passes outputs sequentially.
    pub fn sequence(id: impl Into<String>, steps: Vec<Self>) -> Self {
        Self::Sequence {
            id: id.into(),
            steps,
        }
    }

    /// Executes branches concurrently up to `max_concurrency` and joins outputs by branch ID.
    pub fn parallel(id: impl Into<String>, max_concurrency: usize, branches: Vec<Self>) -> Self {
        Self::Parallel {
            id: id.into(),
            branches,
            max_concurrency,
        }
    }

    /// Evaluates `condition`; runs `when_true` on `true`, or `when_false` (defaulting to input pass-through) on `false`.
    pub fn branch(
        id: impl Into<String>,
        condition: Self,
        when_true: Self,
        when_false: Option<Self>,
    ) -> Self {
        let id = id.into();
        let on_false = when_false.unwrap_or_else(|| {
            let mut fallback_id = format!("{id}_else");
            while fallback_id == condition.id() || fallback_id == when_true.id() {
                fallback_id.push('_');
            }
            Self::map(fallback_id, "")
        });
        Self::Branch {
            id,
            predicate: Box::new(condition),
            on_true: Box::new(when_true),
            on_false: Box::new(on_false),
        }
    }

    /// Invokes a registered sub-workflow by ID and version (defaulting to `"1"` when `version` is `None`).
    pub fn sub_workflow(
        id: impl Into<String>,
        workflow_id: impl Into<String>,
        version: Option<String>,
    ) -> Self {
        Self::Workflow {
            id: id.into(),
            workflow_id: workflow_id.into(),
            version: version.unwrap_or_else(|| "1".into()),
        }
    }

    /// Invokes a registered or published agent by ID and version (defaulting to `"1"` when `version` is `None`).
    pub fn agent(
        id: impl Into<String>,
        agent_id: impl Into<String>,
        version: Option<String>,
    ) -> Self {
        Self::Agent {
            id: id.into(),
            agent_id: agent_id.into(),
            version: version.unwrap_or_else(|| "1".into()),
        }
    }

    /// The sub-call receives only this node's string input and does not automatically propagate parent run context.
    pub fn delegate(id: impl Into<String>, binding: crate::delegation::DelegateBinding) -> Self {
        Self::Delegate {
            id: id.into(),
            binding,
        }
    }

    /// Returns the author-assigned stable node ID.
    pub fn id(&self) -> &str {
        match self {
            Self::Tool { id, .. }
            | Self::Wait { id, .. }
            | Self::Sequence { id, .. }
            | Self::Branch { id, .. }
            | Self::Map { id, .. }
            | Self::ForEach { id, .. }
            | Self::DoUntil { id, .. }
            | Self::DoWhile { id, .. }
            | Self::While { id, .. }
            | Self::Sleep { id, .. }
            | Self::Parallel { id, .. }
            | Self::Workflow { id, .. }
            | Self::Agent { id, .. }
            | Self::Delegate { id, .. } => id,
        }
    }

    /// Validates local structure; reference resolution and cycle detection are handled by the registry.
    pub fn validate(&self) -> Result<()> {
        nonempty(self.id(), "node ID")?;
        match self {
            Self::Tool { tool_id, retry, .. } => {
                nonempty(tool_id, "tool ID")?;
                retry.validate()
            }
            Self::Wait { condition, .. } => crate::suspension::validate_condition(condition),
            Self::Sleep { duration_ms, .. } => {
                if i64::try_from(*duration_ms)
                    .ok()
                    .and_then(chrono::TimeDelta::try_milliseconds)
                    .is_none()
                {
                    return Err(Error::Invalid("sleep duration out of range".into()));
                }
                Ok(())
            }
            Self::Workflow {
                workflow_id,
                version,
                ..
            } => {
                nonempty(workflow_id, "workflow ID")?;
                nonempty(version, "workflow version")
            }
            Self::Agent {
                agent_id, version, ..
            } => {
                nonempty(agent_id, "Agent ID")?;
                nonempty(version, "agent version")
            }
            Self::Delegate { binding, .. } => binding.validate(),
            Self::Sequence { steps, .. } => children(steps),
            Self::Parallel {
                branches,
                max_concurrency,
                ..
            } => {
                check_concurrency(*max_concurrency)?;
                children(branches)
            }
            Self::Branch {
                predicate,
                on_true,
                on_false,
                ..
            } => child_refs(&[predicate, on_true, on_false]),
            Self::Map {
                pointer, fields, ..
            } => {
                if !valid_pointer(pointer) {
                    return Err(Error::Invalid("invalid JSON Pointer format".into()));
                }
                if let Some(field_map) = fields {
                    for (key, field) in field_map {
                        nonempty(key, "map field name")?;
                        field.validate()?;
                    }
                }
                Ok(())
            }
            Self::ForEach {
                body,
                max_concurrency,
                ..
            } => {
                check_concurrency(*max_concurrency)?;
                body.validate()
            }
            Self::DoUntil {
                body,
                condition,
                max_iterations,
                ..
            }
            | Self::While {
                body,
                condition,
                max_iterations,
                ..
            }
            | Self::DoWhile {
                body,
                condition,
                max_iterations,
                ..
            } => {
                if *max_iterations == 0 || *max_iterations > MAX_LOOP_ITERATIONS {
                    return Err(Error::Invalid(format!(
                        "loop limit must be between 1 and {MAX_LOOP_ITERATIONS}"
                    )));
                }
                child_refs(&[body, condition])
            }
        }
    }
}

impl Workflow {
    /// Constructs a workflow with a stable ID and version.
    pub fn new(id: impl Into<String>, version: impl Into<String>, root: WorkflowNode) -> Self {
        Self {
            id: id.into(),
            version: version.into(),
            root,
            state: None,
        }
    }

    /// Freezes initial business state and schema, independent of workflow input.
    pub fn with_state<S: serde::Serialize + schemars::JsonSchema>(
        mut self,
        initial: S,
    ) -> Result<Self> {
        self.state = Some(WorkflowStateDefinition {
            initial: serde_json::to_value(initial)?,
            schema: serde_json::json!(schemars::schema_for!(S)),
        });
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(state) = &self.state {
            state.validate()?;
        }
        nonempty(&self.id, "workflow ID")?;
        nonempty(&self.version, "workflow version")?;
        self.root.validate()
    }
}

fn valid_pointer(pointer: &str) -> bool {
    if pointer.is_empty() {
        return true;
    }
    if !pointer.starts_with('/') {
        return false;
    }
    let mut chars = pointer.chars();
    while let Some(ch) = chars.next() {
        if ch == '~' && !matches!(chars.next(), Some('0' | '1')) {
            return false;
        }
    }
    true
}

fn nonempty(value: &str, label: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::Invalid(format!("{label} cannot be empty")));
    }
    Ok(())
}

fn children(nodes: &[WorkflowNode]) -> Result<()> {
    if nodes.is_empty() {
        return Err(Error::Invalid("composite node cannot be empty".into()));
    }
    child_refs(&nodes.iter().collect::<Vec<_>>())
}

fn child_refs(nodes: &[&WorkflowNode]) -> Result<()> {
    let mut ids = HashSet::new();
    for node in nodes {
        if !ids.insert(node.id()) {
            return Err(Error::Invalid(format!(
                "duplicate sibling node ID: {}",
                node.id()
            )));
        }
        node.validate()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(id: &str) -> WorkflowNode {
        WorkflowNode::Tool {
            id: id.into(),
            tool_id: id.into(),
            retry: Default::default(),
        }
    }

    #[test]
    fn concurrency_loop_and_retry_limits_have_upper_bounds() {
        let branches = || vec![tool("a"), tool("b")];
        WorkflowNode::parallel("p", MAX_NODE_CONCURRENCY, branches())
            .validate()
            .unwrap();
        assert!(
            WorkflowNode::parallel("p", MAX_NODE_CONCURRENCY + 1, branches())
                .validate()
                .is_err()
        );
        WorkflowNode::for_each("each", tool("a"), MAX_NODE_CONCURRENCY)
            .validate()
            .unwrap();
        assert!(
            WorkflowNode::for_each("each", tool("a"), MAX_NODE_CONCURRENCY + 1)
                .validate()
                .is_err()
        );
        WorkflowNode::while_loop("loop", tool("c"), tool("a"), MAX_LOOP_ITERATIONS)
            .validate()
            .unwrap();
        assert!(
            WorkflowNode::while_loop("loop", tool("c"), tool("a"), MAX_LOOP_ITERATIONS + 1)
                .validate()
                .is_err()
        );
        RetryPolicy::new(MAX_RETRY_ATTEMPTS, 0).validate().unwrap();
        assert!(
            RetryPolicy::new(MAX_RETRY_ATTEMPTS + 1, 0)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn delegation_preserves_frozen_binding_and_requires_valid_limits() {
        let binding = crate::delegation::DelegateBinding {
            alias: "research".into(),
            address: crate::delegation::AgentAddress::Local {
                agent: crate::DefinitionRef {
                    kind: crate::DefinitionKind::Agent,
                    id: "researcher".into(),
                    version: "1".into(),
                },
            },
            definition_hash: "a".repeat(64),
            max_steps: 3,
        };
        let node = WorkflowNode::delegate("research", binding.clone());
        node.validate().unwrap();
        let serialized = serde_json::to_value(&node).unwrap();
        assert_eq!(serialized["kind"], "delegate");
        assert_eq!(serialized["binding"]["address"]["agent"]["version"], "1");
        assert_eq!(
            serde_json::from_value::<WorkflowNode>(serialized).unwrap(),
            node
        );
        let mut invalid = binding;
        invalid.max_steps = 0;
        assert!(
            WorkflowNode::delegate("research", invalid)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn validates_bounded_composition_and_roundtrips() {
        let workflow = Workflow {
            id: "review".into(),
            version: "1".into(),
            state: None,
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::DoUntil {
                    id: "repeat".into(),
                    body: Box::new(WorkflowNode::Parallel {
                        id: "parallel".into(),
                        branches: vec![tool("left"), tool("right")],
                        max_concurrency: 2,
                    }),
                    condition: Box::new(tool("finished")),
                    max_iterations: 3,
                }],
            },
        };
        workflow.validate().unwrap();
        let json = serde_json::to_string(&workflow).unwrap();
        assert_eq!(serde_json::from_str::<Workflow>(&json).unwrap(), workflow);
    }

    #[test]
    fn validates_signal_and_timer_waits() {
        let signal = WorkflowNode::ruza_wait_signal::<String>("signal", "ready");
        assert!(signal.validate().is_ok());
        assert!(
            WorkflowNode::ruza_wait_signal::<String>("signal", " ")
                .validate()
                .is_err()
        );
        let timer = WorkflowNode::sleep_until("timer", "2030-01-01T00:00:00Z");
        assert!(timer.validate().is_ok());
        assert!(
            WorkflowNode::sleep_until("timer", "not-a-time")
                .validate()
                .is_err()
        );
        let encoded = serde_json::to_value(&signal).unwrap();
        assert_eq!(encoded["condition"]["kind"], "signal");
        assert_eq!(
            serde_json::from_value::<WorkflowNode>(encoded).unwrap(),
            signal
        );
    }

    #[test]
    fn authoring_sleep_and_loops_validate_and_read_old_repeat() {
        assert!(WorkflowNode::sleep("sleep", 0).validate().is_ok());
        assert!(WorkflowNode::sleep("sleep", u64::MAX).validate().is_err());
        let until = WorkflowNode::dountil("loop", tool("body"), tool("condition"), 2);
        let mut old = serde_json::to_value(&until).unwrap();
        assert_eq!(old["kind"], "dountil");
        old["kind"] = serde_json::json!("repeat");
        let condition = old.as_object_mut().unwrap().remove("condition").unwrap();
        old["until"] = condition;
        assert_eq!(serde_json::from_value::<WorkflowNode>(old).unwrap(), until);
        let while_node = WorkflowNode::dowhile("loop", tool("body"), tool("condition"), 2);
        assert_eq!(
            serde_json::to_value(&while_node).unwrap()["kind"],
            "dowhile"
        );
        assert!(while_node.validate().is_ok());
        assert!(
            WorkflowNode::dowhile("loop", tool("body"), tool("condition"), 0)
                .validate()
                .is_err()
        );
        assert!(
            WorkflowNode::dountil("loop", tool("same"), tool("same"), 1)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn validates_pointer_escapes_and_foreach_limit() {
        assert!(WorkflowNode::map("map", "").validate().is_ok());
        assert!(WorkflowNode::map("map", "/a~1b/~0").validate().is_ok());
        assert!(WorkflowNode::map("map", "a/b").validate().is_err());
        assert!(WorkflowNode::map("map", "/a~2b").validate().is_err());
        assert!(WorkflowNode::map("map", "/a~").validate().is_err());
        assert!(
            WorkflowNode::for_each("each", tool("item"), 0)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn rejects_ambiguous_siblings_and_unbounded_nodes() {
        let duplicate = WorkflowNode::Sequence {
            id: "root".into(),
            steps: vec![tool("same"), tool("same")],
        };
        assert!(duplicate.validate().is_err());
        let unbounded = WorkflowNode::DoUntil {
            id: "loop".into(),
            body: Box::new(tool("body")),
            condition: Box::new(tool("until")),
            max_iterations: 0,
        };
        assert!(unbounded.validate().is_err());
        let parallel = WorkflowNode::Parallel {
            id: "parallel".into(),
            branches: vec![tool("one")],
            max_concurrency: 0,
        };
        assert!(parallel.validate().is_err());
    }

    #[test]
    fn map_variants_preserve_legacy_wire_format_and_validate_pointers() {
        let plain = WorkflowNode::map("extract", "/items");
        let wire = serde_json::to_value(&plain).unwrap();
        assert_eq!(
            wire,
            serde_json::json!({"kind":"map","id":"extract","pointer":"/items"})
        );
        assert_eq!(serde_json::from_value::<WorkflowNode>(wire).unwrap(), plain);

        let fallback = WorkflowNode::map_default("fallback", "/missing", serde_json::json!(42));
        fallback.validate().unwrap();
        let fallback_wire = serde_json::to_value(&fallback).unwrap();
        assert!(fallback_wire.get("fields").is_none());
        assert_eq!(fallback_wire["default"], 42);
        assert_eq!(
            serde_json::from_value::<WorkflowNode>(fallback_wire).unwrap(),
            fallback
        );

        let multi = WorkflowNode::map_fields_with_default(
            "shape",
            [("name", "/user/name"), ("role", "/user/role")],
            serde_json::Value::Null,
        );
        multi.validate().unwrap();
        let multi_wire = serde_json::to_value(&multi).unwrap();
        assert_eq!(multi_wire["fields"]["name"], "/user/name");
        assert!(multi_wire["default"].is_null());
        assert_eq!(
            serde_json::from_value::<WorkflowNode>(multi_wire).unwrap(),
            multi
        );

        assert!(
            WorkflowNode::map_fields("bad-ptr", [("name", "missing-slash")])
                .validate()
                .is_err()
        );
        assert!(
            WorkflowNode::map_fields("bad-key", [(" ", "/ok")])
                .validate()
                .is_err()
        );
    }

    #[test]
    fn ergonomic_builders_and_exponential_retry_policy_validate_and_roundtrip() {
        let default_retry = serde_json::to_value(RetryPolicy::default()).unwrap();
        assert_eq!(
            default_retry,
            serde_json::json!({"max_attempts":1,"backoff_ms":0,"timeout_ms":null})
        );
        let policy = RetryPolicy::new(4, 100)
            .with_exponential_backoff(2.0, Some(500))
            .with_timeout_ms(2_000);
        policy.validate().unwrap();
        assert_eq!(policy.backoff_for_attempt(1), 100);
        assert_eq!(policy.backoff_for_attempt(2), 200);
        assert_eq!(policy.backoff_for_attempt(3), 400);
        assert_eq!(policy.backoff_for_attempt(4), 500);
        assert_eq!(
            RetryPolicy::new(4, 0)
                .with_exponential_backoff(2.0, None)
                .backoff_for_attempt(2_000),
            0
        );
        for invalid_multiplier in [0.0, 0.5, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                RetryPolicy::new(2, 10)
                    .with_exponential_backoff(invalid_multiplier, None)
                    .validate()
                    .is_err()
            );
        }

        let retried = WorkflowNode::tool("step", "my_tool")
            .with_retry(policy.clone())
            .with_timeout_ms(3_000);
        retried.validate().unwrap();
        if let WorkflowNode::Tool { retry, .. } = &retried {
            assert_eq!(retry.multiplier, Some(2.0));
            assert_eq!(retry.max_backoff_ms, Some(500));
            assert_eq!(retry.timeout_ms, Some(3_000));
        } else {
            panic!("expected tool node");
        }

        let signal = WorkflowNode::wait_signal::<String>("gate", "approved", "Awaiting signal");
        signal.validate().unwrap();
        if let WorkflowNode::Wait { prompt, .. } = &signal {
            assert_eq!(prompt, "Awaiting signal");
        } else {
            panic!("expected wait node");
        }

        let composed = WorkflowNode::sequence(
            "root",
            vec![
                WorkflowNode::parallel(
                    "fanout",
                    2,
                    vec![
                        WorkflowNode::sub_workflow("sub_default", "child", None),
                        WorkflowNode::agent("agent_v2", "helper", Some("2".into())),
                    ],
                ),
                WorkflowNode::branch("decide", tool("decide_else"), retried, None),
            ],
        );
        composed.validate().unwrap();
        let encoded = serde_json::to_string(&composed).unwrap();
        assert_eq!(
            serde_json::from_str::<WorkflowNode>(&encoded).unwrap(),
            composed
        );
    }
}
