//! Exact dependency closure for workflows; registration identity and run execution snapshots are resolved separately.

use crate::{
    CatalogDefinition, DefinitionKind, DefinitionRef, Error, Result, Runtime, WorkflowNode,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

struct WorkflowClosure {
    snapshot: Value,
    published_agents: BTreeMap<String, DefinitionRef>,
    has_wait: bool,
}

enum Visit<'a> {
    Node(&'a WorkflowNode),
    Leave(String),
}

impl Runtime {
    fn workflow_tools_snapshot(&self, id: &str, version: &str) -> Result<Vec<Value>> {
        self.inner
            .registry
            .workflow_bindings(id, version)?
            .iter()
            .map(|(id, version)| {
                self.inner
                    .registry
                    .tool_version(id, version)
                    .ok_or_else(|| Error::Conflict("bound tool version does not exist".into()))?
                    .snapshot()
            })
            .collect()
    }

    fn workflow_closure(&self, id: &str, version: &str) -> Result<WorkflowClosure> {
        let registry = &self.inner.registry;
        let workflow = registry
            .workflow_version(id, version)
            .ok_or_else(|| Error::Conflict("workflow version does not exist".into()))?;
        let root_key = serde_json::to_string(&DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: id.into(),
            version: version.into(),
        })?;
        let mut active = BTreeSet::from([root_key]);
        let mut dependencies = BTreeMap::<String, Value>::new();
        let mut published_agents = BTreeMap::new();
        let mut has_wait = false;
        let mut pending = vec![Visit::Node(&workflow.root)];
        while let Some(visit) = pending.pop() {
            let node = match visit {
                Visit::Node(node) => node,
                Visit::Leave(key) => {
                    active.remove(&key);
                    continue;
                }
            };
            match node {
                WorkflowNode::Tool { .. } | WorkflowNode::Map { .. } => {}
                WorkflowNode::Wait { .. }
                | WorkflowNode::Sleep { .. }
                | WorkflowNode::Delegate { .. } => has_wait = true,
                WorkflowNode::Sequence { steps, .. } => {
                    pending.extend(steps.iter().map(Visit::Node));
                }
                WorkflowNode::Parallel { branches, .. } => {
                    pending.extend(branches.iter().map(Visit::Node));
                }
                WorkflowNode::ForEach { body, .. } => pending.push(Visit::Node(body)),
                WorkflowNode::Branch {
                    predicate,
                    on_true,
                    on_false,
                    ..
                } => pending.extend([
                    Visit::Node(predicate),
                    Visit::Node(on_true),
                    Visit::Node(on_false),
                ]),
                WorkflowNode::DoUntil {
                    body, condition, ..
                }
                | WorkflowNode::While {
                    body, condition, ..
                }
                | WorkflowNode::DoWhile {
                    body, condition, ..
                } => {
                    pending.extend([Visit::Node(body), Visit::Node(condition)]);
                }
                WorkflowNode::Workflow {
                    workflow_id,
                    version,
                    ..
                } => {
                    let reference = DefinitionRef {
                        kind: DefinitionKind::Workflow,
                        id: workflow_id.clone(),
                        version: version.clone(),
                    };
                    let key = serde_json::to_string(&reference)?;
                    if active.contains(&key) {
                        return Err(Error::Conflict(
                            "workflow contains cyclic references".into(),
                        ));
                    }
                    if dependencies.contains_key(&key) {
                        continue;
                    }
                    let nested =
                        registry
                            .workflow_version(workflow_id, version)
                            .ok_or_else(|| {
                                Error::Conflict("nested workflow version does not exist".into())
                            })?;
                    let tools = self.workflow_tools_snapshot(workflow_id, version)?;
                    dependencies.insert(key.clone(), json!({"workflow":nested,"tools":tools}));
                    active.insert(key.clone());
                    pending.extend([Visit::Leave(key), Visit::Node(&nested.root)]);
                }
                WorkflowNode::Agent {
                    agent_id, version, ..
                } => {
                    let reference = DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: agent_id.clone(),
                        version: version.clone(),
                    };
                    let key = serde_json::to_string(&reference)?;
                    let value = if registry.has_static_agent_id(agent_id) {
                        registry.agent_definition_snapshot_version(agent_id, version)?
                    } else {
                        // Published content does not participate in host registration identity; initial startup may complete before publishing.
                        published_agents.insert(key.clone(), reference.clone());
                        json!({"reference":reference})
                    };
                    dependencies.insert(key, value);
                }
            }
        }
        let tools = self.workflow_tools_snapshot(id, version)?;
        Ok(WorkflowClosure {
            snapshot: json!({"workflow":workflow,"tools":tools,"dependencies":dependencies}),
            published_agents,
            has_wait,
        })
    }

    /// Registration identity freezes only host content and exact references; config need not be published yet.
    pub(crate) fn workflow_registration_snapshot(&self, id: &str, version: &str) -> Result<Value> {
        Ok(self.workflow_closure(id, version)?.snapshot)
    }

    async fn resolve_workflow_closure(&self, id: &str, version: &str) -> Result<WorkflowClosure> {
        let mut closure = self.workflow_closure(id, version)?;
        for (key, reference) in &closure.published_agents {
            if reference.version.starts_with("preview-") {
                return Err(Error::Invalid(
                    "preview version must be run through preview entry".into(),
                ));
            }
            // Resolve strictly by the exact version specified on the node; never fall back to `current` or same-named static definitions.
            let snapshot = self.resolve_agent_snapshot(reference).await?;
            closure.snapshot["dependencies"][key] = snapshot;
        }
        Ok(closure)
    }

    /// Initial admission and recovery comparison share the exact same full dependency snapshot.
    pub(crate) async fn workflow_definition_snapshot(
        &self,
        id: &str,
        version: &str,
    ) -> Result<Value> {
        Ok(self.resolve_workflow_closure(id, version).await?.snapshot)
    }

    /// Checks dependencies across all branches without skipping missing definitions even if a wait or approval is encountered first.
    pub(crate) async fn workflow_ref_requires_interaction(
        &self,
        id: &str,
        version: &str,
    ) -> Result<bool> {
        let closure = self.resolve_workflow_closure(id, version).await?;
        let approval = snapshot_require_approval(&closure.snapshot)?;
        Ok(closure.has_wait || approval)
    }

    /// Keeps workflows with missing dependencies in the catalog, but does not mark them as runnable.
    pub(crate) async fn refresh_workflow_catalog(&self, entry: &mut CatalogDefinition) {
        match self
            .resolve_workflow_closure(&entry.id, &entry.version)
            .await
        {
            Ok(closure) => {
                let approval = match snapshot_require_approval(&closure.snapshot) {
                    Ok(approval) => approval,
                    Err(_) => {
                        entry.require_approval = None;
                        entry.unavailable_reason =
                            Some("invalid workflow tool approval definition".into());
                        return;
                    }
                };
                entry.require_approval = Some(approval);
                entry.unavailable_reason = None;
            }
            Err(_) => {
                entry.require_approval = None;
                entry.unavailable_reason =
                    Some("workflow dependency version or model source is unavailable".into());
            }
        }
    }
}

fn snapshot_require_approval(snapshot: &Value) -> Result<bool> {
    let snapshot = crate::runtime::normalize_definition_snapshot(snapshot.clone())?;
    fn tools_require_approval(snapshot: &Value) -> Result<bool> {
        let tools = snapshot["tools"]
            .as_array()
            .ok_or_else(|| Error::Conflict("tool snapshot list is missing or invalid".into()))?;
        let mut required = false;
        for tool in tools {
            required |= tool["require_approval"].as_bool().ok_or_else(|| {
                Error::Conflict("tool approval definition is missing or invalid".into())
            })?;
        }
        Ok(required)
    }
    let mut required = tools_require_approval(&snapshot)?;
    if let Some(dependencies) = snapshot.get("dependencies").and_then(Value::as_object) {
        for dependency in dependencies.values() {
            required |= tools_require_approval(dependency)?;
        }
    }
    Ok(required)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_approval_is_strict_after_normalization() {
        assert!(
            snapshot_require_approval(&json!({
                "tools": [{"requires_approval": true}],
                "dependencies": {"nested": {"tools": [{"require_approval": false}]}}
            }))
            .unwrap()
        );
        assert!(
            !snapshot_require_approval(&json!({"tools": [{"require_approval": false}]})).unwrap()
        );
        for invalid in [
            json!({"tools": [{}]}),
            json!({"tools": [{"require_approval": null}]}),
            json!({"tools": [{"require_approval": true, "requires_approval": true}]}),
            json!({"tools": [{"require_approval": true}], "dependencies": {"bad": {"tools": [{}]}}}),
        ] {
            assert!(snapshot_require_approval(&invalid).is_err());
        }
    }
}
