//! Model invocation parameters and structured output options for agents.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Timeout for a single model invocation, in milliseconds.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct ModelTimeoutSettings {
    pub step_ms: u64,
}

impl Default for ModelTimeoutSettings {
    fn default() -> Self {
        Self { step_ms: 120_000 }
    }
}

/// Model settings actually supported by existing drivers, excluding credentials or endpoints.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct ModelSettings {
    pub max_output_tokens: u64,
    pub timeout: ModelTimeoutSettings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    /// How often a call is sent again after a rate limit, an overload or a dropped connection, as
    /// long as none of its output was published. Waits follow the provider's `Retry-After`, or back
    /// off exponentially, and count toward the step timeout. 0 turns retries off.
    // Omitted at its default so definitions stored before this option existed still match.
    #[serde(
        default = "default_max_retries",
        skip_serializing_if = "is_default_max_retries"
    )]
    pub max_retries: u32,
}

const MAX_MODEL_RETRIES: u32 = 20;

fn default_max_retries() -> u32 {
    2
}

fn is_default_max_retries(value: &u32) -> bool {
    *value == default_max_retries()
}

impl Default for ModelSettings {
    fn default() -> Self {
        Self {
            max_output_tokens: 1024,
            timeout: ModelTimeoutSettings::default(),
            temperature: None,
            top_p: None,
            max_retries: default_max_retries(),
        }
    }
}

impl ModelSettings {
    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = max_output_tokens;
        self
    }

    pub fn with_step_timeout_ms(mut self, step_ms: u64) -> Self {
        self.timeout.step_ms = step_ms;
        self
    }

    pub fn with_temperature(mut self, temperature: f64) -> Self {
        self.temperature = Some(temperature);
        self
    }

    pub fn with_top_p(mut self, top_p: f64) -> Self {
        self.top_p = Some(top_p);
        self
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Validates token limits, step timeout, retry count, and finite sampling bounds.
    pub fn validate(&self) -> Result<()> {
        if self.max_output_tokens == 0 || self.timeout.step_ms == 0 {
            return Err(Error::Invalid("invalid model execution limits".into()));
        }
        if self.max_retries > MAX_MODEL_RETRIES {
            return Err(Error::Invalid(format!(
                "model max_retries must be at most {MAX_MODEL_RETRIES}"
            )));
        }
        if let Some(temperature) = self.temperature
            && (!temperature.is_finite() || !(0.0..=2.0).contains(&temperature))
        {
            return Err(Error::Invalid(
                "model temperature must be a finite number between 0.0 and 2.0".into(),
            ));
        }
        if let Some(top_p) = self.top_p
            && (!top_p.is_finite() || !(0.0..=1.0).contains(&top_p))
        {
            return Err(Error::Invalid(
                "model top_p must be a finite number between 0.0 and 1.0".into(),
            ));
        }
        Ok(())
    }
}

/// JSON Schema for final structured output; retry count uses a separate Ruza extension option.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StructuredOutput {
    pub schema: Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub strict: bool,
}

impl StructuredOutput {
    pub fn new(schema: Value) -> Self {
        Self {
            schema,
            strict: false,
        }
    }

    pub fn with_strict(mut self, strict: bool) -> Self {
        self.strict = strict;
        self
    }
}

/// Execution resource budgets for model dispatches, tool attempts, child runs, tokens, and cost.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BudgetSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_model_dispatches: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tool_attempts: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_child_runs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_tokens: Option<u64>,
    /// Spending limit in millionths of a US dollar: `500_000` is $0.50.
    ///
    /// Checked before each model call against what finished calls cost, so the call that crosses
    /// the limit still completes. Prices are those of [`crate::UsageTotals::cost_usd`]; once a call
    /// has no complete price, no further call starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost_micro_usd: Option<u64>,
}

impl BudgetSpec {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub fn with_max_model_dispatches(mut self, limit: u64) -> Self {
        self.max_model_dispatches = Some(limit);
        self
    }

    pub fn with_max_tool_attempts(mut self, limit: u64) -> Self {
        self.max_tool_attempts = Some(limit);
        self
    }

    pub fn with_max_child_runs(mut self, limit: u64) -> Self {
        self.max_child_runs = Some(limit);
        self
    }

    pub fn with_max_total_tokens(mut self, limit: u64) -> Self {
        self.max_total_tokens = Some(limit);
        self
    }

    /// Sets the spending limit in millionths of a US dollar; see [`Self::max_cost_micro_usd`].
    pub fn with_max_cost_micro_usd(mut self, limit: u64) -> Self {
        self.max_cost_micro_usd = Some(limit);
        self
    }

    /// Ensures every configured budget ceiling is strictly positive.
    pub fn validate(&self) -> Result<()> {
        for limit in [
            self.max_model_dispatches,
            self.max_tool_attempts,
            self.max_child_runs,
            self.max_total_tokens,
            self.max_cost_micro_usd,
        ]
        .into_iter()
        .flatten()
        {
            if limit == 0 {
                return Err(Error::Invalid(
                    "budget limits must be greater than zero".into(),
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn default_max_steps() -> usize {
    3
}

/// Normalizes only top-level approval fields on a validated tool snapshot, preserving all schemas and extension fields verbatim.
pub(crate) fn normalize_tool_snapshot_fields(value: &mut Value) -> Result<()> {
    let object = value
        .as_object_mut()
        .ok_or_else(|| Error::Conflict("invalid tool snapshot format".into()))?;
    if object.contains_key("requires_approval") && object.contains_key("require_approval") {
        return Err(Error::Conflict(
            "tool snapshot contains duplicate legacy and current approval fields".into(),
        ));
    }
    let approval = object
        .get("requires_approval")
        .or_else(|| object.get("require_approval"));
    if approval.and_then(Value::as_bool).is_none() {
        return Err(Error::Conflict(
            "invalid approval field in tool snapshot".into(),
        ));
    }
    if let Some(approval) = object.remove("requires_approval") {
        object.insert("require_approval".into(), approval);
    }
    for flag in ["read_only", "strict"] {
        match object.get(flag) {
            None | Some(Value::Bool(true)) => {}
            Some(Value::Bool(false)) => {
                object.remove(flag);
            }
            Some(_) => {
                return Err(Error::Conflict(format!(
                    "invalid {flag} field in tool snapshot"
                )));
            }
        }
    }
    Ok(())
}

/// Callers must already verify this is an agent snapshot; does not traverse model raw text, schemas, or user data.
pub(crate) fn normalize_agent_snapshot_fields(value: &mut Value) -> Result<()> {
    let object = value
        .as_object_mut()
        .ok_or_else(|| Error::Conflict("invalid agent snapshot format".into()))?;
    for (legacy, current) in [
        (&["max_turns"][..], &["max_steps"][..]),
        (
            &["max_output_tokens", "model_timeout_millis"],
            &["model_settings"],
        ),
        (
            &["output_schema", "max_output_retries"],
            &["structured_output", "ruza_max_output_retries"],
        ),
    ] {
        if legacy.iter().any(|key| object.contains_key(*key))
            && current.iter().any(|key| object.contains_key(*key))
        {
            return Err(Error::Conflict(
                "agent snapshot contains duplicate legacy and current options".into(),
            ));
        }
    }
    if let Some(steps) = object.remove("max_turns") {
        object.insert("max_steps".into(), steps);
    }
    let tokens = object.remove("max_output_tokens");
    let timeout = object.remove("model_timeout_millis");
    if tokens.is_some() || timeout.is_some() {
        let mut settings = serde_json::Map::new();
        if let Some(tokens) = tokens {
            settings.insert("max_output_tokens".into(), tokens);
        }
        if let Some(timeout) = timeout {
            settings.insert("timeout".into(), json!({"step_ms":timeout}));
        }
        object.insert("model_settings".into(), Value::Object(settings));
    }
    if let Some(schema) = object.remove("output_schema") {
        object.insert(
            "structured_output".into(),
            if schema.is_null() {
                Value::Null
            } else {
                json!({"schema":schema})
            },
        );
    }
    if let Some(retries) = object.remove("max_output_retries") {
        object.insert("ruza_max_output_retries".into(), retries);
    }
    if let Some(structured) = object
        .get_mut("structured_output")
        .and_then(Value::as_object_mut)
        && structured.get("strict").and_then(Value::as_bool) == Some(false)
    {
        structured.remove("strict");
    }
    if let Some(settings) = object
        .get_mut("model_settings")
        .and_then(Value::as_object_mut)
    {
        for field in ["temperature", "top_p"] {
            if settings.get(field).is_some_and(Value::is_null) {
                settings.remove(field);
            }
        }
    }
    if object.get("max_concurrent_tools").and_then(Value::as_u64)
        == Some(crate::agent::DEFAULT_MAX_CONCURRENT_TOOLS as u64)
    {
        object.remove("max_concurrent_tools");
    }
    for key in ["tool_result_processors", "llm_response_processors"] {
        if object
            .get(key)
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
        {
            object.remove(key);
        }
    }
    Ok(())
}

/// Normalizes only the root and explicit combinator nodes in a workflow snapshot; all other JSON is preserved verbatim.
pub(crate) fn normalize_workflow_snapshot_fields(value: &mut Value) -> Result<()> {
    fn normalize_node(node: &mut Value) -> Result<()> {
        let Some(object) = node.as_object_mut() else {
            return Ok(());
        };
        let kind = object
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if matches!(kind.as_str(), "repeat" | "dountil") {
            if object.contains_key("until") && object.contains_key("condition") {
                return Err(Error::Conflict(
                    "loop snapshot contains duplicate legacy and current conditions".into(),
                ));
            }
            if kind == "repeat" {
                object.insert("kind".into(), json!("dountil"));
            }
            if let Some(condition) = object.remove("until") {
                object.insert("condition".into(), condition);
            }
        }
        match kind.as_str() {
            "sequence" | "parallel" => {
                let key = if kind == "sequence" {
                    "steps"
                } else {
                    "branches"
                };
                if let Some(children) = object.get_mut(key).and_then(Value::as_array_mut) {
                    for child in children {
                        normalize_node(child)?;
                    }
                }
            }
            "branch" => {
                for key in ["predicate", "on_true", "on_false"] {
                    if let Some(child) = object.get_mut(key) {
                        normalize_node(child)?;
                    }
                }
            }
            "for_each" => {
                if let Some(body) = object.get_mut("body") {
                    normalize_node(body)?;
                }
            }
            "repeat" | "dountil" | "dowhile" | "while" => {
                for key in ["body", "condition"] {
                    if let Some(child) = object.get_mut(key) {
                        normalize_node(child)?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    if let Some(root) = value.pointer_mut("/workflow/root") {
        normalize_node(root)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_normalization_preserves_user_values_and_null_retry_pair() {
        let private = json!({"output_schema":"max_turns","max_output_retries":9});
        let mut old = json!({"max_turns":3,"max_output_tokens":100,"model_timeout_millis":234,"output_schema":null,"max_output_retries":7,"model":private,"extra":private});
        normalize_agent_snapshot_fields(&mut old).unwrap();
        assert_eq!(
            old,
            json!({"max_steps":3,"model_settings":{"max_output_tokens":100,"timeout":{"step_ms":234}},"structured_output":null,"ruza_max_output_retries":7,"model":private,"extra":private})
        );
        let again = old.clone();
        normalize_agent_snapshot_fields(&mut old).unwrap();
        assert_eq!(old, again);
        let mut schema = json!({"output_schema":private});
        normalize_agent_snapshot_fields(&mut schema).unwrap();
        assert_eq!(schema["structured_output"]["schema"], private);
    }

    #[test]
    fn retry_count_is_bounded_and_absent_from_stored_defaults() {
        let stored = json!({"max_output_tokens":1024,"timeout":{"step_ms":120000}});
        assert_eq!(
            serde_json::to_value(ModelSettings::default()).unwrap(),
            stored
        );
        let read: ModelSettings = serde_json::from_value(stored).unwrap();
        assert_eq!(read, ModelSettings::default());
        let custom = ModelSettings::default().with_max_retries(20);
        custom.validate().unwrap();
        assert_eq!(serde_json::to_value(&custom).unwrap()["max_retries"], 20);
        assert!(custom.with_max_retries(21).validate().is_err());
    }

    #[test]
    fn snapshot_normalization_rejects_mixed_null_fields() {
        for mut value in [
            json!({"max_turns":3,"max_steps":3}),
            json!({"max_output_tokens":100,"model_settings":null}),
            json!({"model_timeout_millis":100,"model_settings":null}),
            json!({"output_schema":null,"structured_output":null}),
            json!({"max_output_retries":0,"ruza_max_output_retries":0}),
            json!({"output_schema":null,"ruza_max_output_retries":0}),
        ] {
            assert!(normalize_agent_snapshot_fields(&mut value).is_err());
        }
    }

    #[test]
    fn settings_defaults_and_unknown_keys_are_explicit() {
        let settings: ModelSettings = serde_json::from_value(json!({})).unwrap();
        assert_eq!(settings.max_output_tokens, 1024);
        assert_eq!(settings.timeout.step_ms, 120_000);
        assert_eq!(settings.temperature, None);
        assert_eq!(settings.top_p, None);
        assert_eq!(
            serde_json::to_value(&settings).unwrap(),
            json!({"max_output_tokens": 1024, "timeout": {"step_ms": 120_000}})
        );
        let sampled: ModelSettings =
            serde_json::from_value(json!({"temperature": 0.5, "top_p": 0.9})).unwrap();
        sampled.validate().unwrap();
        assert_eq!(sampled.temperature, Some(0.5));
        assert_eq!(sampled.top_p, Some(0.9));
        for bad_temp in [-0.01, 2.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                ModelSettings::default()
                    .with_temperature(bad_temp)
                    .validate()
                    .is_err()
            );
        }
        for bad_top_p in [-0.01, 1.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                ModelSettings::default()
                    .with_top_p(bad_top_p)
                    .validate()
                    .is_err()
            );
        }
        assert!(
            serde_json::from_value::<ModelSettings>(json!({"frequency_penalty": 0.5})).is_err()
        );
        assert!(serde_json::from_value::<ModelTimeoutSettings>(json!({"total_ms":1})).is_err());
        assert!(
            serde_json::from_value::<StructuredOutput>(json!({"schema":{},"retry":1})).is_err()
        );
        let non_strict = StructuredOutput::new(json!({"type": "object"}));
        assert_eq!(
            serde_json::to_value(&non_strict).unwrap(),
            json!({"schema": {"type": "object"}})
        );
        let strict = non_strict.with_strict(true);
        assert_eq!(
            serde_json::to_value(&strict).unwrap(),
            json!({"schema": {"type": "object"}, "strict": true})
        );
        let empty_budget = BudgetSpec::new();
        assert!(empty_budget.is_empty());
        assert_eq!(serde_json::to_value(&empty_budget).unwrap(), json!({}));
        let budget = BudgetSpec::new()
            .with_max_model_dispatches(4)
            .with_max_tool_attempts(8)
            .with_max_child_runs(2)
            .with_max_total_tokens(16_384);
        budget.validate().unwrap();
        assert!(
            BudgetSpec::new()
                .with_max_model_dispatches(0)
                .validate()
                .is_err()
        );
        assert!(serde_json::from_value::<BudgetSpec>(json!({"unknown_budget": 1})).is_err());
    }

    #[test]
    fn workflow_normalization_only_follows_known_node_positions() {
        let private = json!({"kind":"repeat","until":{"kind":"repeat"},"condition":null});
        let loop_node = json!({"kind":"repeat","id":"loop","body":{"kind":"map","id":"body","pointer":""},"until":{"kind":"map","id":"condition","pointer":""},"max_iterations":3});
        let mut snapshot = json!({"workflow":{"root":{"kind":"sequence","steps":[{"kind":"parallel","branches":[{"kind":"branch","predicate":loop_node,"on_true":{"kind":"for_each","body":loop_node},"on_false":{"kind":"dowhile","body":loop_node,"condition":loop_node}}]}]},"extra":private},"input":private,"model":private,"schema":private});
        normalize_workflow_snapshot_fields(&mut snapshot).unwrap();
        let branch = &snapshot["workflow"]["root"]["steps"][0]["branches"][0];
        for node in [
            &branch["predicate"],
            &branch["on_true"]["body"],
            &branch["on_false"]["body"],
            &branch["on_false"]["condition"],
        ] {
            assert_eq!(node["kind"], "dountil");
            assert!(node.get("until").is_none());
            assert_eq!(node["condition"]["id"], "condition");
        }
        for key in ["input", "model", "schema"] {
            assert_eq!(snapshot[key], private);
        }
        assert_eq!(snapshot["workflow"]["extra"], private);
        let mut wait = json!({"workflow":{"root":{"kind":"wait","prompt":"repeat until","condition":{"kind":"input","schema":private}}}});
        let original = wait.clone();
        normalize_workflow_snapshot_fields(&mut wait).unwrap();
        assert_eq!(wait, original);
    }

    #[test]
    fn workflow_normalization_rejects_dual_conditions_and_preserves_changes() {
        let mut collision =
            json!({"workflow":{"root":{"kind":"repeat","until":null,"condition":null}}});
        assert!(normalize_workflow_snapshot_fields(&mut collision).is_err());
        let mut old =
            json!({"workflow":{"root":{"kind":"repeat","until":{"kind":"map","pointer":"/old"}}}});
        let mut changed = json!({"workflow":{"root":{"kind":"dountil","condition":{"kind":"map","pointer":"/new"}}}});
        normalize_workflow_snapshot_fields(&mut old).unwrap();
        normalize_workflow_snapshot_fields(&mut changed).unwrap();
        assert_ne!(old, changed);
    }

    #[test]
    fn tool_snapshot_normalization_preserves_permissions_schemas_and_extensions() {
        for approval in [false, true] {
            let schema = json!({"type":"object","properties":{"requires_approval":{"const":true},"require_approval":{"const":false}}});
            let extra = json!({"requires_approval":true,"require_approval":null});
            let mut old = json!({"id":"tool","version":"1","requires_approval":approval,"input_schema":schema,"output_schema":schema,"_ruza_execution":extra,"unknown":extra});
            let mut expected = old.clone();
            expected
                .as_object_mut()
                .unwrap()
                .remove("requires_approval");
            expected["require_approval"] = json!(approval);
            normalize_tool_snapshot_fields(&mut old).unwrap();
            assert_eq!(old, expected);
            normalize_tool_snapshot_fields(&mut old).unwrap();
            assert_eq!(old, expected);
            let mut explicit_defaults = expected.clone();
            explicit_defaults["read_only"] = json!(false);
            explicit_defaults["strict"] = json!(false);
            normalize_tool_snapshot_fields(&mut explicit_defaults).unwrap();
            assert_eq!(explicit_defaults, expected);
            let mut explicit_true = expected.clone();
            explicit_true["read_only"] = json!(true);
            explicit_true["strict"] = json!(true);
            let expected_true = explicit_true.clone();
            normalize_tool_snapshot_fields(&mut explicit_true).unwrap();
            assert_eq!(explicit_true, expected_true);
        }
    }

    #[test]
    fn tool_snapshot_normalization_rejects_duplicate_or_invalid_permissions() {
        for mut invalid in [
            json!({"requires_approval":true,"require_approval":true}),
            json!({"requires_approval":true,"require_approval":null}),
            json!({"requires_approval":null,"require_approval":false}),
            json!({"requires_approval":null}),
            json!({"require_approval":"false"}),
            json!({}),
        ] {
            assert!(normalize_tool_snapshot_fields(&mut invalid).is_err());
        }
    }

    #[test]
    fn definition_normalization_preserves_real_tool_changes_in_every_known_position() {
        let tool = json!({"id":"tool","version":"1","description":"","input_schema":{"type":"object","properties":{"requires_approval":{"type":"boolean"}}},"output_schema":{},"require_approval":true,"_ruza_execution":{"kind":"working_memory_update","target":"thread"},"unknown":"original"});
        let mut legacy_tool = tool.clone();
        legacy_tool
            .as_object_mut()
            .unwrap()
            .remove("require_approval");
        legacy_tool["requires_approval"] = json!(true);
        for (new, old) in [
            (tool.clone(), legacy_tool.clone()),
            (
                json!({"model":{},"instructions":"","max_steps":3,"tools":[tool]}),
                json!({"model":{},"instructions":"","max_steps":3,"tools":[legacy_tool]}),
            ),
            (
                json!({"workflow":{"root":{"kind":"tool","id":"step","tool_id":"tool"}},"tools":[tool],"dependencies":{"agent":{"model":{},"instructions":"","max_steps":3,"tools":[tool]}}}),
                json!({"workflow":{"root":{"kind":"tool","id":"step","tool_id":"tool"}},"tools":[legacy_tool],"dependencies":{"agent":{"model":{},"instructions":"","max_steps":3,"tools":[legacy_tool]}}}),
            ),
        ] {
            assert_eq!(
                crate::runtime::normalize_definition_snapshot(old).unwrap(),
                crate::runtime::normalize_definition_snapshot(new).unwrap()
            );
        }
        for pointer in [
            "/require_approval",
            "/input_schema",
            "/unknown",
            "/_ruza_execution",
        ] {
            let mut changed = tool.clone();
            *changed.pointer_mut(pointer).unwrap() = if pointer == "/require_approval" {
                json!(false)
            } else {
                json!("changed")
            };
            assert_ne!(
                crate::runtime::normalize_definition_snapshot(legacy_tool.clone()).unwrap(),
                crate::runtime::normalize_definition_snapshot(changed).unwrap(),
                "{pointer}"
            );
        }
    }
}
