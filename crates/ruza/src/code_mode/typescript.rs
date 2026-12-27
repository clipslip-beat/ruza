//! TypeScript type erasure and tool declaration generation for Code Mode.
//!
//! Model-written scripts may use TypeScript. Types are erased with the same strip-only approach
//! that JavaScript runtimes use for type stripping: annotations become whitespace, so line and
//! column numbers in runtime errors still point at the original source. Constructs that need a
//! real transform (enums, namespaces, parameter properties) fall back to a full transform.
//! Plain JavaScript is returned unchanged.

use crate::registry::Tool;
use serde_json::Value;
use std::collections::BTreeSet;

/// Wrapper that turns a script body (top-level `await` and `return`) into a parseable program.
const BODY_PREFIX: &str = "async function __ruza_script__() {\n";
const BODY_SUFFIX: &str = "\n}\n";

/// Erases TypeScript types from a script body, keeping runtime semantics and line breaks.
///
/// Input that does not parse is returned unchanged, so the JavaScript engine reports the error.
pub fn strip_typescript(source: &str) -> String {
    use swc_common::{GLOBALS, Globals, SourceMap, errors::Handler, sync::Lrc};
    use swc_ts_fast_strip::{ErrorCode, Mode, Options, operate};

    let wrapped = format!("{BODY_PREFIX}{source}{BODY_SUFFIX}");
    let run = |mode: Mode| {
        GLOBALS.set(&Globals::new(), || {
            let map: Lrc<SourceMap> = Default::default();
            // Diagnostics are discarded: the script engine reports problems to the model.
            let handler =
                Handler::with_emitter_writer(Box::new(std::io::sink()), Some(map.clone()));
            operate(
                &map,
                &handler,
                wrapped.clone(),
                Options {
                    module: Some(false),
                    mode,
                    ..Default::default()
                },
            )
        })
    };
    match run(Mode::StripOnly) {
        // Strip-only keeps every byte offset, so the original body sits between the wrapper ends.
        Ok(output)
            if output.code.len() == wrapped.len()
                && output.code.starts_with(BODY_PREFIX)
                && output.code.ends_with(BODY_SUFFIX) =>
        {
            output.code[BODY_PREFIX.len()..output.code.len() - BODY_SUFFIX.len()].to_owned()
        }
        Err(error) if matches!(error.code, ErrorCode::UnsupportedSyntax) => {
            match run(Mode::Transform) {
                Ok(output) => unwrap_transformed(&output.code).unwrap_or_else(|| source.to_owned()),
                Err(_) => source.to_owned(),
            }
        }
        _ => source.to_owned(),
    }
}

/// Extracts the body from transformed output, which is regenerated rather than position-preserving.
fn unwrap_transformed(code: &str) -> Option<String> {
    let head = code.find("__ruza_script__")?;
    let open = head + code[head..].find('{')?;
    let close = code.rfind('}')?;
    (close > open).then(|| code[open + 1..close].trim_matches('\n').to_owned())
}

fn is_safe_method_name(name: &str) -> bool {
    if name.is_empty()
        || matches!(
            name,
            "call"
                | "all"
                | "then"
                | "catch"
                | "finally"
                | "constructor"
                | "toString"
                | "valueOf"
                | "toJSON"
                | "__proto__"
                | "prototype"
                | "hasOwnProperty"
                | "isPrototypeOf"
                | "propertyIsEnumerable"
                | "toLocaleString"
        )
    {
        return false;
    }
    let bytes = name.as_bytes();
    (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_' || bytes[0] == b'$')
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$')
}

fn schema_to_ts(schema: &Value, depth: usize) -> String {
    if depth > 4 {
        return "unknown".into();
    }
    if let Some(variants) = schema.get("enum").and_then(Value::as_array) {
        let parts: Vec<String> = variants
            .iter()
            .filter_map(|v| serde_json::to_string(v).ok())
            .collect();
        if !parts.is_empty() {
            return parts.join(" | ");
        }
    }
    if let Some(any_of) = schema
        .get("anyOf")
        .or_else(|| schema.get("oneOf"))
        .and_then(Value::as_array)
    {
        let parts: Vec<String> = any_of
            .iter()
            .map(|sub| schema_to_ts(sub, depth + 1))
            .collect();
        if !parts.is_empty() {
            return parts.join(" | ");
        }
    }
    if let Some(ty) = schema.get("type") {
        if let Some(types) = ty.as_array() {
            let parts: Vec<String> = types
                .iter()
                .filter_map(Value::as_str)
                .map(|t| primitive_ts(t, schema, depth))
                .collect();
            if !parts.is_empty() {
                return parts.join(" | ");
            }
        }
        if let Some(t) = ty.as_str() {
            return primitive_ts(t, schema, depth);
        }
    }
    if schema.get("properties").is_some() {
        return object_ts(schema, depth);
    }
    "unknown".into()
}

fn primitive_ts(ty: &str, schema: &Value, depth: usize) -> String {
    match ty {
        "string" => "string".into(),
        "number" | "integer" => "number".into(),
        "boolean" => "boolean".into(),
        "null" => "null".into(),
        "array" => {
            let item = schema
                .get("items")
                .map(|sub| schema_to_ts(sub, depth + 1))
                .unwrap_or_else(|| "unknown".into());
            if item.contains('|') {
                format!("({item})[]")
            } else {
                format!("{item}[]")
            }
        }
        "object" => object_ts(schema, depth),
        _ => "unknown".into(),
    }
}

fn object_ts(schema: &Value, depth: usize) -> String {
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return "Record<string, unknown>".into();
    };
    if props.is_empty() {
        return "Record<string, unknown>".into();
    }
    let required: BTreeSet<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut keys: Vec<&String> = props.keys().collect();
    keys.sort();
    let fields: Vec<String> = keys
        .into_iter()
        .map(|key| {
            let opt = if required.contains(key.as_str()) {
                ""
            } else {
                "?"
            };
            let ty = schema_to_ts(&props[key], depth + 1);
            if key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
                && !key.is_empty()
                && !key.as_bytes()[0].is_ascii_digit()
            {
                format!("{key}{opt}: {ty}")
            } else {
                let quoted = serde_json::to_string(key).unwrap_or_else(|_| format!("\"{key}\""));
                format!("{quoted}{opt}: {ty}")
            }
        })
        .collect();
    format!("{{ {} }}", fields.join("; "))
}

/// Generates compact TypeScript declarations for the script's authorized tools.
pub(crate) fn generate_tool_declarations(tools: &[&Tool]) -> String {
    let mut lines = Vec::with_capacity(tools.len() * 2 + 4);
    lines.push("interface Tools {".to_owned());
    for tool in tools {
        let name_json =
            serde_json::to_string(&tool.definition.id).unwrap_or_else(|_| "\"\"".into());
        let input_ts = schema_to_ts(&tool.definition.input_schema, 0);
        let output_ts = if tool.model_output_formatter.is_some() {
            "string".to_owned()
        } else {
            schema_to_ts(&tool.definition.output_schema, 0)
        };
        let note = if tool.definition.require_approval {
            " /* requires approval */"
        } else {
            ""
        };
        lines.push(format!(
            "  call(name: {name_json}, args: {input_ts}): Promise<{output_ts}>;{note}"
        ));
        if is_safe_method_name(&tool.definition.id) {
            lines.push(format!(
                "  {}(args: {input_ts}): Promise<{output_ts}>;{note}",
                tool.definition.id
            ));
        }
    }
    lines.push(
        "  all(calls: readonly ({ name: string; args: unknown } | readonly [string, unknown])[]): Promise<unknown[]>;"
            .to_owned(),
    );
    lines.push("}".to_owned());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_syntax_a_token_scanner_gets_wrong() {
        let ts = r#"
type Pick2<T, K extends keyof T> = { [P in K]: T[P] };
type Kind = `kind-${string}`;
type Maybe<T> = T extends null ? never : T;
declare const injected: number;
function first<T,>(items: T[]): T | undefined;
function first<T,>(items: T[]) { return items[0]; }
const pair = <A, B>(a: A, b: B): [A, B] => [a, b];
const config = { retries: 3 } as const;
const value = (await tools.call("get", {}))!;
const size: number = (value as unknown as { size: number }).size ?? 0;
const shifted = 1 << 2 > 3 ? "yes" : "no";
return { first: first<number>([size]), pair: pair(1, "x"), config, shifted };
"#;
        let js = strip_typescript(ts);
        for leftover in [
            "type Pick2",
            "type Kind",
            "type Maybe",
            "declare const",
            "<T,>",
            "<A, B>",
            "as const",
            ": number",
            "as unknown",
            "first<number>",
            "): T",
        ] {
            assert!(!js.contains(leftover), "{leftover} left in {js}");
        }
        // Types become spaces, so columns still match the original source.
        let compact = js.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            compact.contains("function first (items ) { return items[0]; }"),
            "{js}"
        );
        assert_eq!(ts.len(), js.len(), "byte offsets are preserved");
        assert!(js.contains("1 << 2 > 3"), "{js}");
        assert!(js.contains("(await tools.call(\"get\", {}))"), "{js}");
        assert_eq!(
            ts.lines().count(),
            js.lines().count(),
            "line numbers are preserved"
        );
    }

    #[test]
    fn enums_fall_back_to_a_full_transform_and_bad_input_passes_through() {
        let js = strip_typescript("enum Color { Red, Green }\nreturn Color.Green;");
        assert!(!js.contains("enum Color"), "{js}");
        assert!(js.contains("Color[Color[\"Green\"] = 1]"), "{js}");
        // The transform may inline the enum member; either form returns 1 at runtime.
        assert!(
            js.contains("return Color.Green") || js.contains("return 1"),
            "{js}"
        );
        // Syntax errors are left for the JavaScript engine to report with its own message.
        assert_eq!(strip_typescript("return (1 +;"), "return (1 +;");
    }

    #[test]
    fn plain_javascript_is_preserved_verbatim() {
        for source in [
            "const a = cond ? 1 : 2; return { a: a, b: 'x: string' };",
            "const { x: renamed, y } = await tools.call('read', { path: 'a:b' }); return renamed + y;",
            "const re = /foo:bar\\/baz/gi; return re.test('foo:bar/baz');",
            "outer: for (let i = 0; i < 3; i++) { if (i === 1) continue outer; } return true;",
            "const ok = a < b && c > (d + 1); return `val: ${ok ? 'yes' : 'no'}`;",
            "const obj = { as: 1, type: 2, interface: 3 }; return obj.as + obj.type;",
        ] {
            assert_eq!(strip_typescript(source), source, "{source}");
        }
    }

    #[test]
    fn strips_typescript_interfaces_types_annotations_generics_and_casts() {
        let ts = r#"
interface Row {
  id: string;
  amount: number;
}
type Summary = { total: number; count: number };

const ids: string[] = (await tools.call("list", {})) as string[];
const seen = new Set<string>();
function add(a: number, b?: number): number {
  return a + (b ?? 0);
}
const mapper = async (id: string): Promise<Row> => {
  return (await tools.call("get", { id })) as Row;
};
const rows: Row[] = await Promise.all(ids.map(mapper));
let total: number = 0;
for (const row of rows) {
  seen.add(row.id);
  total = add(total, row.amount);
}
const out = { total, count: seen.size } satisfies Summary;
return out;
"#;
        let js = strip_typescript(ts);
        assert!(!js.contains("interface Row"), "{js}");
        assert!(!js.contains("type Summary"), "{js}");
        assert!(!js.contains("as string[]"), "{js}");
        assert!(!js.contains("as Row"), "{js}");
        assert!(!js.contains("satisfies Summary"), "{js}");
        assert!(!js.contains("new Set<string>"), "{js}");
        assert!(js.contains("new Set") && !js.contains("<string>"), "{js}");
        assert!(js.contains("const ids"), "{js}");
        assert!(js.contains("return out;"), "{js}");
        assert_eq!(ts.lines().count(), js.lines().count());
    }

    #[test]
    fn strips_arrow_return_type_annotations_including_generics() {
        let ts = "const rows = keys.map((key: string): Promise<Entry> => tools.read_item({ key })); const total: number = rows.reduce((acc: number, row: Entry): number => acc + row.value, 0);";
        let js = strip_typescript(ts);
        assert!(!js.contains(": string"), "{js}");
        assert!(!js.contains("Promise<Entry>"), "{js}");
        assert!(!js.contains(": number"), "{js}");
        assert!(js.contains("=> tools.read_item({ key })"), "{js}");
        assert!(js.contains("=> acc + row.value, 0"), "{js}");
    }

    #[test]
    fn strips_destructuring_annotations_while_keeping_renames() {
        let ts = "const { a: localA, b }: { a: number; b: string } = await tools.call('r', {}); return { localA, b };";
        let js = strip_typescript(ts);
        assert!(js.contains("const { a: localA, b }"), "{js}");
        assert!(!js.contains("a: number"), "{js}");
        assert!(js.contains("= await tools.call('r', {});"), "{js}");
    }
}
