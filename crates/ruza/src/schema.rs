//! JSON Schema validation pinned to local resources; implicit fetching of external addresses is forbidden.
use crate::{Error, Result};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

const MAX_CACHED_VALIDATORS: usize = 512;

static VALIDATOR_CACHE: OnceLock<RwLock<HashMap<String, Arc<jsonschema::Validator>>>> =
    OnceLock::new();

fn validator_cache() -> &'static RwLock<HashMap<String, Arc<jsonschema::Validator>>> {
    VALIDATOR_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

struct DenyExternalIo;
impl jsonschema::Retrieve for DenyExternalIo {
    fn retrieve(
        &self,
        _uri: &jsonschema::Uri<String>,
    ) -> std::result::Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(std::io::Error::other("reading external schemas is forbidden").into())
    }
}

pub(crate) fn compile(schema: &Value) -> Result<jsonschema::Validator> {
    jsonschema::options()
        .with_retriever(DenyExternalIo)
        .build(schema)
        .map_err(|_| {
            Error::Invalid(
                "invalid JSON Schema or contains unregistered external references".into(),
            )
        })
}

pub(crate) fn compile_cached(schema: &Value) -> Result<Arc<jsonschema::Validator>> {
    let key = serde_json::to_string(schema)?;
    {
        let cache = validator_cache()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(validator) = cache.get(&key) {
            return Ok(Arc::clone(validator));
        }
    }
    let compiled = Arc::new(compile(schema)?);
    let mut cache = validator_cache()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = cache.get(&key) {
        return Ok(Arc::clone(existing));
    }
    if cache.len() >= MAX_CACHED_VALIDATORS {
        cache.clear();
    }
    cache.insert(key, Arc::clone(&compiled));
    Ok(compiled)
}

pub(crate) fn validate(schema: &Value, value: &Value) -> Result<()> {
    compile_cached(schema)?
        .validate(value)
        .map_err(|_| Error::Invalid("data does not conform to JSON Schema".into()))
}

/// Why `value` does not fit `schema`, for the model that wrote it: a few reasons with their paths,
/// without repeating the values. Empty when the schema has no objection.
pub(crate) fn describe_mismatch(schema: &Value, value: &Value) -> String {
    const MAX_REASONS: usize = 5;
    const MAX_REASON_CHARS: usize = 400;
    let Ok(validator) = compile_cached(schema) else {
        return String::new();
    };
    let reasons: Vec<String> = validator
        .iter_errors(value)
        .take(MAX_REASONS)
        .map(|error| {
            let path = error.instance_path.as_str();
            let at = if path.is_empty() { "arguments" } else { path };
            let reason = format!("{at}: {}", error.masked());
            reason.chars().take(MAX_REASON_CHARS).collect()
        })
        .collect();
    reasons.join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn local_references_work_and_http_is_never_requested() {
        let schema = json!({"$defs":{"number":{"type":"integer"}},"$ref":"#/$defs/number"});
        assert!(validate(&schema, &json!(1)).is_ok());
        assert!(validate(&schema, &json!("bad")).is_err());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let schema =
            json!({"$ref":format!("http://{}/secret?key=secret", listener.local_addr().unwrap())});
        let error = compile(&schema).expect_err("external references must be rejected");
        assert!(!error.to_string().contains("secret"));
        let cached_error = validate(&schema, &json!(1)).unwrap_err();
        assert!(!cached_error.to_string().contains("secret"));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn repeated_validate_reuses_cached_validator_and_bounds_cache_size() {
        let schema = json!({
            "type": "object",
            "properties": { "count": { "type": "integer" } },
            "required": ["count"]
        });
        let first = compile_cached(&schema).unwrap();
        assert!(validate(&schema, &json!({ "count": 42 })).is_ok());
        let invalid = validate(&schema, &json!({ "count": "private-secret" })).unwrap_err();
        assert!(!invalid.to_string().contains("private-secret"));
        let second = compile_cached(&schema).unwrap();
        assert!(Arc::ptr_eq(&first, &second));

        for idx in 0..(MAX_CACHED_VALIDATORS + 8) {
            let distinct = json!({
                "type": "integer",
                "minimum": idx
            });
            assert!(validate(&distinct, &json!(idx)).is_ok());
        }
        let len = validator_cache()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len();
        assert!(len <= MAX_CACHED_VALIDATORS);
    }

    #[test]
    fn typed_and_dynamic_validation_errors_do_not_echo_values() {
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<u64, u64, _>("typed", "1", false, |_, value| Ok(value))
            .unwrap();
        let definition = crate::ToolDefinition {
            id: "dynamic".into(),
            title: None,
            request_context_schema: None,
            version: "1".into(),
            description: String::new(),
            input_schema: json!({"type":"integer"}),
            output_schema: json!({"type":"integer"}),
            require_approval: false,
            read_only: false,
            strict: false,
        };
        registry
            .register_dynamic_tool(definition, |_, value| async move { Ok(value) })
            .unwrap();
        for id in ["typed", "dynamic"] {
            let error = registry.tools[id]
                .validate_input(&json!("private-secret-value"))
                .unwrap_err();
            assert!(!error.to_string().contains("private-secret-value"));
        }
    }

    #[test]
    fn a_mismatch_names_places_and_expectations_but_not_values() {
        let schema = json!({
            "type": "object",
            "properties": {
                "quantity": {"type": "integer"},
                "size": {"enum": ["small", "large"]}
            },
            "required": ["quantity", "address"]
        });
        let text = describe_mismatch(
            &schema,
            &json!({"quantity": "secret-1", "size": "secret-2"}),
        );
        for part in ["/quantity", "integer", "/size", "small", "address"] {
            assert!(text.contains(part), "{part} is missing: {text}");
        }
        assert!(!text.contains("secret"), "{text}");
        assert_eq!(
            describe_mismatch(&schema, &json!({"quantity": 1, "address": ""})),
            ""
        );
        let many: Vec<Value> = (0..1000).map(|_| json!("x")).collect();
        let text = describe_mismatch(&json!({"items": {"type": "integer"}}), &json!(many));
        assert!(text.len() < 1000, "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn file_reference_does_not_open_fifo() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("schema.fifo");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let schema = json!({"$ref":format!("file://{}",fifo.display())});
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let err = compile(&schema).unwrap_err();
            let cached_err = validate(&schema, &json!(1)).unwrap_err();
            let safe = !err.to_string().contains("schema.fifo")
                && !cached_err.to_string().contains("schema.fifo");
            let _ = sender.send(safe);
        });
        assert!(
            receiver
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("reading FIFO would block")
        );
    }
}
