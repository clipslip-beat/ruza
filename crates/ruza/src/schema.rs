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

/// The validator of a schema that was generated from a Rust type, compiled on first use.
///
/// Compiling takes long enough to delay the start of a program, above all the first time, when the
/// schema of schemas is compiled as well. A runtime therefore does it on another thread. A generated
/// schema is only invalid when an attribute on its type is, so builds with debug assertions check it
/// at registration, and others report it when the tool is called.
pub(crate) struct Generated {
    schema: Value,
    validator: OnceLock<Result<jsonschema::Validator>>,
}

impl Generated {
    pub(crate) fn new<T: schemars::JsonSchema>() -> Result<Arc<Self>> {
        let generated = Arc::new(Self {
            schema: serde_json::to_value(schemars::schema_for!(T))?,
            validator: OnceLock::new(),
        });
        if cfg!(debug_assertions)
            && let Err(error) = generated.compiled()
        {
            return Err(Error::Invalid(error.to_string()));
        }
        Ok(generated)
    }

    pub(crate) fn schema(&self) -> &Value {
        &self.schema
    }

    pub(crate) fn compiled(&self) -> &Result<jsonschema::Validator> {
        self.validator.get_or_init(|| compile(&self.schema))
    }
}

/// What the data of a tool has to fit: its type, and its declared schema when that is another one.
#[derive(Clone)]
pub(crate) struct ToolData {
    declared: Option<Arc<jsonschema::Validator>>,
    generated: Arc<Generated>,
}

impl ToolData {
    pub(crate) fn new<T: schemars::JsonSchema>(declared: &Value) -> Result<Self> {
        let generated = Generated::new::<T>()?;
        Ok(Self {
            declared: (declared != generated.schema())
                .then(|| compile(declared).map(Arc::new))
                .transpose()?,
            generated,
        })
    }

    pub(crate) fn generated(&self) -> Arc<Generated> {
        self.generated.clone()
    }

    pub(crate) fn validate(&self, value: &Value) -> Result<()> {
        let fits = self
            .declared
            .as_ref()
            .is_none_or(|declared| declared.is_valid(value))
            && match self.generated.compiled() {
                Ok(validator) => validator.is_valid(value),
                Err(error) => return Err(Error::Invalid(error.to_string())),
            };
        if fits {
            Ok(())
        } else {
            Err(Error::Invalid(
                "tool data does not match type or schema".into(),
            ))
        }
    }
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
            let path = error.instance_path().as_str();
            let at = if path.is_empty() { "arguments" } else { path };
            let reason = format!("{at}: {}", error.masked());
            reason.chars().take(MAX_REASON_CHARS).collect()
        })
        .collect();
    reasons.join("; ")
}

/// The input schema of a tool as a model gets it: without what only software reads, because every
/// request carries it. Arguments are still checked against the full schema.
///
/// Left out are the dialect, the title of the whole schema (the tool has a name), number formats of
/// Rust with the lower limit 0 of unsigned ones, and `null` as the default or as another type of a
/// property that can be left out. A definition that is used once stands where it is used.
pub(crate) fn for_model(schema: &Value) -> Value {
    let mut schema = schema.clone();
    if let Some(root) = schema.as_object_mut() {
        root.remove("$schema");
        root.remove("title");
    }
    inline_single_uses(&mut schema);
    remove_annotations(&mut schema);
    schema
}

fn inline_single_uses(schema: &mut Value) {
    let Some(definitions) = schema.get("$defs").and_then(Value::as_object) else {
        return;
    };
    // Other names are escaped in references.
    let plain = |name: &&String| {
        name.bytes()
            .all(|it| it.is_ascii_alphanumeric() || it == b'_')
    };
    let names: Vec<String> = definitions.keys().filter(plain).cloned().collect();
    for name in names {
        let pointer = format!("#/$defs/{name}");
        let mut definition = schema["$defs"][&name].take();
        let recursive = !references(&mut definition, &pointer).is_empty();
        let mut uses = references(schema, &pointer);
        if let [place] = uses.as_mut_slice()
            && !recursive
            && place
                .keys()
                .all(|key| matches!(key.as_str(), "$ref" | "description" | "title" | "default"))
            && let Value::Object(definition) = definition
        {
            place.remove("$ref");
            for (keyword, value) in definition {
                place.entry(keyword).or_insert(value);
            }
            if let Some(definitions) = schema["$defs"].as_object_mut() {
                definitions.remove(&name);
            }
        } else {
            schema["$defs"][&name] = definition;
        }
    }
    if let Some(root) = schema.as_object_mut()
        && root["$defs"].as_object().is_some_and(|it| it.is_empty())
    {
        root.remove("$defs");
    }
}

/// The schemas that refer to `pointer`.
fn references<'a>(
    schema: &'a mut Value,
    pointer: &str,
) -> Vec<&'a mut serde_json::Map<String, Value>> {
    let Some(keywords) = schema.as_object_mut() else {
        return Vec::new();
    };
    if keywords.get("$ref").is_some_and(|it| it == pointer) {
        return vec![keywords];
    }
    subschemas(keywords)
        .into_iter()
        .flat_map(|schema| references(schema, pointer))
        .collect()
}

/// The schemas right below one, only where the standard puts them: a property may be called
/// `default`, and the values of `enum`, `const` and `examples` are data.
fn subschemas(keywords: &mut serde_json::Map<String, Value>) -> Vec<&mut Value> {
    let mut found = Vec::new();
    for (keyword, value) in keywords.iter_mut() {
        match (keyword.as_str(), value) {
            (
                "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas",
                Value::Object(schemas),
            ) => found.extend(schemas.values_mut()),
            ("allOf" | "anyOf" | "oneOf" | "prefixItems" | "items", Value::Array(schemas)) => {
                found.extend(schemas);
            }
            (
                "items"
                | "additionalProperties"
                | "contains"
                | "propertyNames"
                | "not"
                | "if"
                | "then"
                | "else",
                schema,
            ) => found.push(schema),
            _ => {}
        }
    }
    found
}

fn remove_annotations(schema: &mut Value) {
    let Some(keywords) = schema.as_object_mut() else {
        return;
    };
    let format = keywords
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let unsigned = format.starts_with('u');
    let rust_number = format
        .trim_start_matches('u')
        .strip_prefix("int")
        .is_some_and(|bits| bits.bytes().all(|byte| byte.is_ascii_digit()));
    if rust_number {
        keywords.remove("format");
        if unsigned && keywords.get("minimum").is_some_and(|it| *it == 0) {
            keywords.remove("minimum");
        }
    }
    if keywords.get("default").is_some_and(Value::is_null) {
        keywords.remove("default");
    }
    let required = keywords.get("required").cloned().unwrap_or_default();
    if let Some(Value::Object(properties)) = keywords.get_mut("properties") {
        for (name, property) in properties {
            let needed = required
                .as_array()
                .is_some_and(|names| names.iter().any(|it| it == name));
            if !needed {
                remove_null(property);
            }
        }
    }
    subschemas(keywords)
        .into_iter()
        .for_each(remove_annotations);
}

/// Leaves only the other type of `["string", "null"]`.
fn remove_null(property: &mut Value) {
    let listed = property.get("enum").is_some() || property.get("const").is_some();
    if let Some(Value::Array(types)) = property.get_mut("type")
        && !listed
        && types.len() == 2
        && let Some(at) = types.iter().position(|it| it == "null")
    {
        let other = types.remove(1 - at);
        property["type"] = other;
    }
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
    fn a_model_gets_a_schema_without_what_only_software_reads() {
        #[derive(serde::Deserialize, schemars::JsonSchema)]
        #[allow(dead_code)]
        struct Page {
            /// Lines to return.
            #[serde(default)]
            limit: Option<u32>,
            rows: Vec<i64>,
            /// Of a sheet.
            size: Size,
            /// Not a keyword here.
            title: String,
        }
        #[derive(serde::Deserialize, schemars::JsonSchema)]
        #[allow(dead_code)]
        struct Size {
            wide: i64,
        }
        let full = serde_json::to_value(schemars::schema_for!(Page)).unwrap();
        assert_eq!(
            for_model(&full),
            json!({
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "description": "Lines to return."},
                    "rows": {"type": "array", "items": {"type": "integer"}},
                    "size": {"type": "object", "description": "Of a sheet.",
                        "properties": {"wide": {"type": "integer"}}, "required": ["wide"]},
                    "title": {"type": "string", "description": "Not a keyword here."}
                },
                "required": ["rows", "size", "title"]
            })
        );
        // Data and what the author wrote stay as they are.
        let written = json!({
            "type": "object",
            "properties": {
                "default": {"type": "string", "title": "Default branch", "default": "main"},
                "when": {"type": "string", "format": "date-time"},
                "count": {"type": "integer", "minimum": 0},
                "kind": {"enum": [{"$schema": "x", "default": null, "format": "uint8"}, null]}
            },
            "additionalProperties": false
        });
        assert_eq!(for_model(&written), written);
    }

    #[test]
    fn definitions_stay_when_used_twice_or_within_themselves() {
        let node = json!({"type": "object", "properties": {
            "next": {"$ref": "#/$defs/Node"}, "leaf": {"$ref": "#/$defs/Leaf"}
        }});
        let schema = json!({
            "type": "object",
            "properties": {
                "list": {"$ref": "#/$defs/Node"},
                "a": {"$ref": "#/$defs/Pair"}, "b": {"$ref": "#/$defs/Pair"},
                // Data, and a value that has to be there although it may be null.
                "c": {"const": {"$ref": "#/$defs/Leaf"}},
                "d": {"type": ["string", "null"]},
                "e": {"type": ["string", "null"], "enum": ["x", null]}
            },
            "required": ["d"],
            "$defs": {"Node": node, "Pair": {"type": "array"}, "Leaf": {"type": ["string", "null"]}}
        });
        let mut expected = schema.clone();
        expected["$defs"]["Node"]["properties"]["leaf"] = json!({"type": "string"});
        expected["$defs"].as_object_mut().unwrap().remove("Leaf");
        assert_eq!(for_model(&schema), expected);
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
