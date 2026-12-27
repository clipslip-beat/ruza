//! Tool search for agents with many tools.
//!
//! With [`AgentDefinition::with_tool_search`](crate::AgentDefinition::with_tool_search), each model
//! request advertises only the agent's always-on tools and [`SEARCH_TOOL`]. The model searches by
//! keywords; tools named in a search result are advertised from the next step of the same run.
//! Which tools are loaded is read back from the run's own durable transcript, so a resumed run
//! advertises exactly what it did before. Calls to tools that were not advertised are rejected
//! as usual.

use crate::{Error, Result};
use rig_core::completion::message::{Message, ToolResultContent, UserContent};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

/// ID of the search tool added to agents that use tool search.
pub const SEARCH_TOOL: &str = "search_tools";

/// Tool search settings of an agent.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolSearch {
    /// Tools advertised on every step without searching.
    #[serde(default)]
    pub always: Vec<String>,
    /// Most tools one search returns.
    #[serde(default = "default_max_results")]
    pub max_results: usize,
}

fn default_max_results() -> usize {
    5
}

impl ToolSearch {
    /// Tool search that keeps `always` advertised and returns up to five tools per search.
    pub fn new<I, S>(always: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            always: always.into_iter().map(Into::into).collect(),
            max_results: default_max_results(),
        }
    }

    pub fn validate(&self, tools: &[String]) -> Result<()> {
        if !(1..=50).contains(&self.max_results) {
            return Err(Error::Invalid(
                "tool search returns between 1 and 50 tools".into(),
            ));
        }
        if let Some(missing) = self.always.iter().find(|name| !tools.contains(name)) {
            return Err(Error::Invalid(format!(
                "always-on tool {missing} is not one of the agent's tools"
            )));
        }
        Ok(())
    }
}

/// One searchable tool.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub(crate) struct CatalogEntry {
    pub name: String,
    pub description: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SearchInput {
    /// Keywords describing the capability you need, such as "create calendar event".
    pub query: String,
}

fn words(text: &str) -> Vec<String> {
    text.split(|ch: char| !ch.is_alphanumeric())
        .filter(|word| word.len() > 1)
        .map(str::to_lowercase)
        .collect()
}

/// Ranks `catalog` against `query`: name matches count double, ties sort by name.
pub(crate) fn search(catalog: &[CatalogEntry], query: &str, limit: usize) -> serde_json::Value {
    let terms = words(query);
    let mut scored: Vec<(usize, &CatalogEntry)> = catalog
        .iter()
        .map(|entry| {
            let name = words(&entry.name.replace(['_', '-'], " "));
            let description = words(&entry.description);
            let score = terms
                .iter()
                .map(|term| {
                    2 * name
                        .iter()
                        .filter(|word| word.starts_with(term.as_str()))
                        .count()
                        + description
                            .iter()
                            .filter(|word| word.starts_with(term.as_str()))
                            .count()
                })
                .sum::<usize>();
            (score, entry)
        })
        .filter(|(score, _)| *score > 0)
        .collect();
    scored.sort_by(|(a, x), (b, y)| b.cmp(a).then_with(|| x.name.cmp(&y.name)));
    let tools: Vec<_> = scored
        .into_iter()
        .take(limit)
        .map(|(_, entry)| serde_json::json!({"name": entry.name, "description": entry.description}))
        .collect();
    let note = if tools.is_empty() {
        "No tools matched. Try other keywords."
    } else {
        "These tools can be called from your next step."
    };
    serde_json::json!({"tools": tools, "note": note})
}

/// Tools named in earlier `search_tools` results of this run.
pub(crate) fn loaded_tools(messages: &[Arc<Message>]) -> BTreeSet<String> {
    let mut loaded = BTreeSet::new();
    for message in messages {
        let Message::User { content } = &**message else {
            continue;
        };
        for part in content {
            let UserContent::ToolResult(result) = part else {
                continue;
            };
            if result.name.as_str() != SEARCH_TOOL {
                continue;
            }
            for item in &result.content {
                let text = match item {
                    ToolResultContent::Text(text) => text.text.clone(),
                    other => serde_json::to_value(other)
                        .map(|value| value.to_string())
                        .unwrap_or_default(),
                };
                let value: serde_json::Value = match serde_json::from_str(&text) {
                    Ok(serde_json::Value::String(inner)) => {
                        serde_json::from_str(&inner).unwrap_or_default()
                    }
                    Ok(value) => value,
                    Err(_) => continue,
                };
                for tool in value["tools"].as_array().into_iter().flatten() {
                    if let Some(name) = tool["name"].as_str() {
                        loaded.insert(name.to_owned());
                    }
                }
            }
        }
    }
    loaded
}

/// Version of the search tool for one catalog, so each agent pins its own.
pub(crate) fn catalog_version(catalog: &[CatalogEntry]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(serde_json::to_vec(catalog).expect("serializable catalog"));
    format!("1-{}", &format!("{digest:x}")[..16])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Vec<CatalogEntry> {
        [
            ("create_event", "Create a calendar event with attendees."),
            ("list_events", "List calendar events in a date range."),
            ("send_email", "Send an email message."),
            ("convert_currency", "Convert an amount between currencies."),
        ]
        .into_iter()
        .map(|(name, description)| CatalogEntry {
            name: name.into(),
            description: description.into(),
        })
        .collect()
    }

    #[test]
    fn ranks_by_name_then_description() {
        let result = search(&catalog(), "create calendar event", 2);
        let names: Vec<&str> = result["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["create_event", "list_events"]);
        assert!(
            search(&catalog(), "weather", 5)["tools"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn loaded_tools_come_from_search_results_only() {
        use rig_core::completion::message::{CallId, ToolCall, ToolFunction, ToolName};
        let found = search(&catalog(), "email", 5).to_string();
        let call = |name: &str| {
            ToolCall::new(
                CallId::from_wire(name),
                ToolFunction::new(ToolName::new(name).unwrap(), serde_json::json!({})),
            )
        };
        let messages = vec![
            Arc::new(Message::tool_results(vec![
                call(SEARCH_TOOL).result(vec![ToolResultContent::text(found)]),
            ])),
            Arc::new(Message::tool_results(vec![call("list_events").result(
                vec![ToolResultContent::text(
                    r#"{"tools":[{"name":"convert_currency"}]}"#,
                )],
            )])),
        ];
        assert_eq!(
            loaded_tools(&messages).into_iter().collect::<Vec<_>>(),
            ["send_email"]
        );
    }

    #[test]
    fn validation() {
        let tools = vec!["a".to_owned()];
        assert!(ToolSearch::new(["a"]).validate(&tools).is_ok());
        assert!(ToolSearch::new(["b"]).validate(&tools).is_err());
        let mut zero = ToolSearch::new(Vec::<String>::new());
        zero.max_results = 0;
        assert!(zero.validate(&tools).is_err());
    }
}
