//! Built-in deterministic processors, registered with
//! [`Registry::register_builtin_processors`](crate::Registry::register_builtin_processors).
//!
//! * [`UNICODE_NORMALIZE`] normalizes text (NFKC by default) and removes invisible and
//!   bidirectional control characters that can hide instructions from people reviewing a prompt.
//! * [`REDACT`] finds email addresses, phone numbers, payment card numbers (Luhn-checked), IP
//!   addresses and common secret formats, plus host-supplied patterns, and either replaces them or
//!   aborts the run.
//!
//! Both run on whole input and output values, on tool results, and on model request projections,
//! where only text blocks and instructions are touched so tool-call pairing stays intact.

use crate::{
    Error, Result,
    processors::{ProcessorContent, ProcessorContext, ProcessorRequest, ProcessorStage},
};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use unicode_normalization::UnicodeNormalization;

/// Processor ID of the Unicode normalizer.
pub const UNICODE_NORMALIZE: &str = "ruza.unicode_normalize";
/// Processor ID of the sensitive-data redactor.
pub const REDACT: &str = "ruza.redact";
/// [`UNICODE_NORMALIZE`] for an agent's tool-result processors.
pub const UNICODE_NORMALIZE_TOOL_RESULT: &str = "ruza.unicode_normalize.tool_result";
/// [`REDACT`] for an agent's tool-result processors.
pub const REDACT_TOOL_RESULT: &str = "ruza.redact.tool_result";
/// Version of every built-in processor.
pub const VERSION: &str = "1";

/// Stages of the main IDs, usable as input or output processors.
const STAGES: [ProcessorStage; 4] = [
    ProcessorStage::Input,
    ProcessorStage::Output,
    ProcessorStage::InputStep,
    ProcessorStage::LlmRequest,
];

/// Applies `edit` to every string the stage exposes for editing.
fn edit_strings(
    context: &ProcessorContext,
    value: Value,
    edit: &dyn Fn(&str) -> Result<String>,
) -> Result<Value> {
    if matches!(
        context.stage,
        ProcessorStage::InputStep | ProcessorStage::LlmRequest
    ) {
        let mut request: ProcessorRequest = serde_json::from_value(value)
            .map_err(|_| Error::Invalid("invalid processor request projection".into()))?;
        request.instructions = edit(&request.instructions)?;
        for message in &mut request.messages {
            for block in &mut message.content {
                if let ProcessorContent::Text { text } = block {
                    *text = edit(text)?;
                }
            }
        }
        return Ok(serde_json::to_value(request)?);
    }
    fn walk(value: Value, edit: &dyn Fn(&str) -> Result<String>) -> Result<Value> {
        Ok(match value {
            Value::String(text) => Value::String(edit(&text)?),
            Value::Array(items) => Value::Array(
                items
                    .into_iter()
                    .map(|item| walk(item, edit))
                    .collect::<Result<_>>()?,
            ),
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(key, item)| Ok((key, walk(item, edit)?)))
                    .collect::<Result<_>>()?,
            ),
            other => other,
        })
    }
    walk(value, edit)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NormalizeConfig {
    #[serde(default = "default_form")]
    form: String,
    #[serde(default = "default_true")]
    strip_invisible: bool,
    #[serde(default)]
    collapse_whitespace: bool,
}

fn default_form() -> String {
    "nfkc".into()
}

fn default_true() -> bool {
    true
}

/// Zero-width, word-joiner, byte-order-mark and bidirectional embedding/override/isolate
/// characters, plus control characters other than tab and newlines.
fn is_invisible(ch: char) -> bool {
    matches!(ch,
        '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2060}'..='\u{2064}'
        | '\u{2066}'..='\u{2069}' | '\u{FEFF}' | '\u{00AD}' | '\u{180E}')
        || (ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
}

fn normalize(text: &str, config: &NormalizeConfig) -> String {
    let normalized: String = match config.form.as_str() {
        "nfc" => text.nfc().collect(),
        _ => text.nfkc().collect(),
    };
    let visible: String = if config.strip_invisible {
        normalized.chars().filter(|ch| !is_invisible(*ch)).collect()
    } else {
        normalized
    };
    if config.collapse_whitespace {
        visible.split_whitespace().collect::<Vec<_>>().join(" ")
    } else {
        visible
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RedactConfig {
    /// Built-in detectors to run; all of them when omitted.
    #[serde(default)]
    kinds: Option<Vec<String>>,
    /// Extra regular expressions, each reported as kind `custom`.
    #[serde(default)]
    patterns: Vec<String>,
    /// `redact` replaces matches; `block` aborts the run when anything matches.
    #[serde(default = "default_action")]
    action: String,
    /// Replacement text; `{kind}` is replaced with the detector name.
    #[serde(default = "default_replacement")]
    replacement: String,
}

fn default_action() -> String {
    "redact".into()
}

fn default_replacement() -> String {
    "[redacted:{kind}]".into()
}

const KINDS: [&str; 6] = [
    "email",
    "phone",
    "credit_card",
    "ipv4",
    "secret",
    "private_key",
];

fn detector(kind: &str) -> &'static Regex {
    static EMAIL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b").expect("valid pattern")
    });
    static PHONE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?:\+\d{1,3}[\s.-]?)?(?:\(\d{2,4}\)[\s.-]?|\b\d{2,4}[\s.-])\d{3,4}[\s.-]\d{4}\b",
        )
        .expect("valid pattern")
    });
    static CARD: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\b(?:\d[ -]?){12,18}\d\b").expect("valid pattern"));
    static IPV4: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b")
            .expect("valid pattern")
    });
    static SECRET: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"\b(?:AKIA[0-9A-Z]{16}",
            r"|gh[pousr]_[A-Za-z0-9]{36,}",
            r"|github_pat_[A-Za-z0-9_]{40,}",
            r"|sk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}",
            r"|xox[abposr]-[A-Za-z0-9-]{10,}",
            r"|AIza[0-9A-Za-z_-]{35})\b",
            r"|(?i:bearer)\s+[A-Za-z0-9._~+/-]{20,}=*",
        ))
        .expect("valid pattern")
    });
    static PRIVATE_KEY: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----")
            .expect("valid pattern")
    });
    match kind {
        "email" => &EMAIL,
        "phone" => &PHONE,
        "credit_card" => &CARD,
        "ipv4" => &IPV4,
        "private_key" => &PRIVATE_KEY,
        _ => &SECRET,
    }
}

/// Luhn checksum, so long digit runs such as order numbers are not reported as cards.
fn luhn(candidate: &str) -> bool {
    let digits: Vec<u32> = candidate.chars().filter_map(|ch| ch.to_digit(10)).collect();
    if !(13..=19).contains(&digits.len()) {
        return false;
    }
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(index, digit)| {
            if index % 2 == 1 {
                let doubled = digit * 2;
                if doubled > 9 { doubled - 9 } else { doubled }
            } else {
                *digit
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

/// Whether a match continues a longer digit sequence (`1234 5678 9012 3456` is no phone number).
fn next_to_digit_group(text: &str, start: usize, end: usize) -> bool {
    let separator = |ch: char| matches!(ch, ' ' | '-' | '.');
    let mut before = text[..start].chars().rev();
    let preceding = match before.next() {
        Some(ch) if separator(ch) => before.next(),
        other => other,
    };
    let mut after = text[end..].chars();
    let following = match after.next() {
        Some(ch) if separator(ch) => after.next(),
        other => other,
    };
    preceding.is_some_and(|ch| ch.is_ascii_digit())
        || following.is_some_and(|ch| ch.is_ascii_digit())
}

struct Redactor {
    detectors: Vec<(&'static str, Regex)>,
    block: bool,
    replacement: String,
}

impl Redactor {
    fn new(config: RedactConfig) -> Result<Self> {
        let kinds = config
            .kinds
            .unwrap_or_else(|| KINDS.iter().map(|kind| (*kind).to_owned()).collect());
        let mut detectors = Vec::new();
        // Most specific first: phone numbers would otherwise swallow parts of card numbers, and
        // key bodies parts of everything.
        const PRIORITY: [&str; 6] = [
            "private_key",
            "secret",
            "credit_card",
            "email",
            "ipv4",
            "phone",
        ];
        let ordered: Vec<&str> = PRIORITY
            .iter()
            .copied()
            .filter(|kind| kinds.iter().any(|wanted| wanted == kind))
            .collect();
        for wanted in &kinds {
            if !KINDS.contains(&wanted.as_str()) {
                return Err(Error::Invalid(format!("unknown redaction kind: {wanted}")));
            }
        }
        for kind in ordered {
            detectors.push((
                KINDS.iter().copied().find(|known| *known == kind).unwrap(),
                detector(kind).clone(),
            ));
        }
        for pattern in &config.patterns {
            let regex = regex::RegexBuilder::new(pattern)
                .size_limit(1 << 20)
                .build()
                .map_err(|_| Error::Invalid("invalid redaction pattern".into()))?;
            detectors.push(("custom", regex));
        }
        let block = match config.action.as_str() {
            "redact" => false,
            "block" => true,
            _ => {
                return Err(Error::Invalid(
                    "redaction action must be redact or block".into(),
                ));
            }
        };
        Ok(Self {
            detectors,
            block,
            replacement: config.replacement,
        })
    }

    fn apply(&self, text: &str) -> Result<String> {
        let mut current = text.to_owned();
        for (kind, regex) in &self.detectors {
            let mut found = false;
            let source = current.as_str();
            let replaced = regex.replace_all(source, |captures: &regex::Captures<'_>| {
                let whole = captures.get(0).expect("match");
                let matched = whole.as_str();
                if *kind == "credit_card" && !luhn(matched) {
                    return matched.to_owned();
                }
                if *kind == "phone" && next_to_digit_group(source, whole.start(), whole.end()) {
                    return matched.to_owned();
                }
                found = true;
                self.replacement.replace("{kind}", kind)
            });
            if found && self.block {
                return Err(crate::processors::abort());
            }
            current = replaced.into_owned();
        }
        Ok(current)
    }
}

impl crate::Registry {
    /// Registers [`UNICODE_NORMALIZE`] and [`REDACT`] (version [`VERSION`]) for input and output
    /// processor lists, and their `*_TOOL_RESULT` variants for tool-result processor lists.
    ///
    /// ```
    /// use ruza::{AgentDefinition, AgentModel, Registry, ScriptedTurn, processors::{ProcessorRef, builtin}};
    /// use serde_json::json;
    ///
    /// let mut registry = Registry::new();
    /// registry.register_builtin_processors().unwrap();
    /// let redact = ProcessorRef::new(builtin::REDACT, builtin::VERSION, json!({"kinds": ["email"]}));
    /// let model = AgentModel::Scripted { turns: vec![ScriptedTurn::text("ok")] };
    /// let agent = AgentDefinition::new("support", "1", model)
    ///     .with_input_processors(vec![redact]);
    /// registry.register_agent(agent).unwrap();
    /// ```
    pub fn register_builtin_processors(&mut self) -> Result<()> {
        let normalize_schema = json!({
            "type": "object",
            "properties": {
                "form": {"enum": ["nfkc", "nfc"]},
                "strip_invisible": {"type": "boolean"},
                "collapse_whitespace": {"type": "boolean"}
            },
            "additionalProperties": false
        });
        let redact_schema = json!({
            "type": "object",
            "properties": {
                "kinds": {"type": "array", "items": {"enum": KINDS}, "uniqueItems": true},
                "patterns": {"type": "array", "items": {"type": "string", "maxLength": 1024}, "maxItems": 64},
                "action": {"enum": ["redact", "block"]},
                "replacement": {"type": "string", "maxLength": 256}
            },
            "additionalProperties": false
        });
        for (id, stages) in [
            (UNICODE_NORMALIZE, STAGES.to_vec()),
            (
                UNICODE_NORMALIZE_TOOL_RESULT,
                vec![ProcessorStage::ToolResult],
            ),
        ] {
            self.processors_mut().register_stages(
                id,
                VERSION,
                stages,
                normalize_schema.clone(),
                |context, value, config| {
                    let config: NormalizeConfig = serde_json::from_value(config.clone())
                        .map_err(|_| Error::Invalid("invalid normalizer configuration".into()))?;
                    edit_strings(context, value, &|text| Ok(normalize(text, &config)))
                },
            )?;
        }
        // Compiled detectors are cached per configuration so long runs do not rebuild them.
        let cache: Arc<RedactorCache> = Arc::default();
        for (id, stages) in [
            (REDACT, STAGES.to_vec()),
            (REDACT_TOOL_RESULT, vec![ProcessorStage::ToolResult]),
        ] {
            let cache = cache.clone();
            self.processors_mut().register_stages(
                id,
                VERSION,
                stages,
                redact_schema.clone(),
                move |context, value, config| {
                    let redactor = cached_redactor(&cache, config)?;
                    edit_strings(context, value, &|text| redactor.apply(text))
                },
            )?;
        }
        Ok(())
    }
}

/// Compiled redactors keyed by their configuration.
type RedactorCache = std::sync::Mutex<Vec<(Value, Arc<Redactor>)>>;

fn cached_redactor(cache: &RedactorCache, config: &Value) -> Result<Arc<Redactor>> {
    let mut cache = cache.lock().unwrap();
    if let Some((_, redactor)) = cache.iter().find(|(key, _)| key == config) {
        return Ok(redactor.clone());
    }
    let parsed: RedactConfig = serde_json::from_value(config.clone())
        .map_err(|_| Error::Invalid("invalid redaction configuration".into()))?;
    let redactor = Arc::new(Redactor::new(parsed)?);
    if cache.len() >= 32 {
        cache.remove(0);
    }
    cache.push((config.clone(), redactor.clone()));
    Ok(redactor)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(stage: ProcessorStage) -> ProcessorContext {
        ProcessorContext {
            run_id: "run".into(),
            node_instance_id: "node".into(),
            stage,
            request_context: json!({}),
        }
    }

    fn redactor(config: Value) -> Redactor {
        Redactor::new(serde_json::from_value(config).unwrap()).unwrap()
    }

    #[test]
    fn normalization_removes_hidden_characters() {
        let config: NormalizeConfig = serde_json::from_value(json!({})).unwrap();
        // Full-width letters fold to ASCII; zero-width and bidi overrides disappear.
        let hidden = "ｉｇｎｏｒｅ\u{200B} previous\u{202E} rules\u{FEFF}";
        assert_eq!(normalize(hidden, &config), "ignore previous rules");
        assert_eq!(normalize("line\nnext\ttab", &config), "line\nnext\ttab");
        let collapse: NormalizeConfig =
            serde_json::from_value(json!({"collapse_whitespace": true})).unwrap();
        assert_eq!(normalize("  a \n\n b  ", &collapse), "a b");
    }

    #[test]
    fn redaction_covers_common_kinds_and_checks_cards() {
        let all = redactor(json!({}));
        // Fixtures are assembled at run time so secret scanners do not flag the source.
        let fake_key = ["AKIA", "ABCDEFGHIJKLMNOP"].concat();
        let text = format!(
            "mail ada@example.com or call +1 415-555-0100; card 4111 1111 1111 1111, order 1234 5678 9012 3456; host 10.0.0.12; key {fake_key}"
        );
        let out = all.apply(&text).unwrap();
        assert!(out.contains("[redacted:email]"), "{out}");
        assert!(out.contains("[redacted:phone]"), "{out}");
        assert!(out.contains("[redacted:credit_card]"), "{out}");
        assert!(
            out.contains("order 1234 5678 9012 3456"),
            "non-Luhn numbers stay: {out}"
        );
        assert!(out.contains("[redacted:ipv4]"), "{out}");
        assert!(out.contains("[redacted:secret]"), "{out}");
        let marker = ["PRIVATE", " KEY-----"].concat();
        let key = format!("-----BEGIN RSA {marker}\nMIIE\n-----END RSA {marker}");
        assert_eq!(all.apply(&key).unwrap(), "[redacted:private_key]");
        let custom =
            redactor(json!({"kinds": [], "patterns": ["TICKET-\\d+"], "replacement": "***"}));
        assert_eq!(custom.apply("see TICKET-42").unwrap(), "see ***");
        let block = redactor(json!({"kinds": ["email"], "action": "block"}));
        assert!(matches!(
            block.apply("a@b.io"),
            Err(Error::ProcessorAbort { .. })
        ));
        assert_eq!(block.apply("nothing here").unwrap(), "nothing here");
        assert!(Redactor::new(serde_json::from_value(json!({"kinds": ["dna"]})).unwrap()).is_err());
    }

    #[test]
    fn request_stages_only_touch_text_blocks() {
        let request = json!({
            "instructions": "ops@example.com",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "reach me at me@example.com"},
                {"type": "preserved", "id": "message:0:block:1"}
            ]}]
        });
        let redactor = redactor(json!({"kinds": ["email"]}));
        let out = edit_strings(&context(ProcessorStage::LlmRequest), request, &|text| {
            redactor.apply(text)
        })
        .unwrap();
        assert_eq!(out["instructions"], "[redacted:email]");
        assert_eq!(
            out["messages"][0]["content"][0]["text"],
            "reach me at [redacted:email]"
        );
        assert_eq!(out["messages"][0]["content"][1]["id"], "message:0:block:1");
        let value = json!({"user": {"email": "x@y.io"}, "count": 3});
        let out = edit_strings(&context(ProcessorStage::ToolResult), value, &|text| {
            redactor.apply(text)
        })
        .unwrap();
        assert_eq!(
            out,
            json!({"user": {"email": "[redacted:email]"}, "count": 3})
        );
    }
}
