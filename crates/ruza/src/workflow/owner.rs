//! Resolves tool ownership in frozen definitions strictly along durable node paths, without evaluating conditions or querying the live registry.

use super::{Workflow, WorkflowNode};
use crate::{DefinitionKind, DefinitionRef, Error, NodeKey, NodeKind, Result, Target, TargetKind};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ToolOwner {
    pub(crate) agent: Option<DefinitionRef>,
    pub(crate) workflow: Option<DefinitionRef>,
    pub(crate) state_scope: Option<(String, super::WorkflowStateDefinition)>,
}

fn conflict() -> Error {
    Error::Conflict("tool node ownership does not match frozen definition".into())
}

fn reference(kind: DefinitionKind, id: &str, version: &str) -> DefinitionRef {
    DefinitionRef {
        kind,
        id: id.into(),
        version: version.into(),
    }
}

fn check_agent(snapshot: &Value, owner: &DefinitionRef, tool_id: &str) -> Result<()> {
    if snapshot["id"].as_str() != Some(owner.id.as_str())
        || snapshot["version"].as_str() != Some(owner.version.as_str())
    {
        return Err(conflict());
    }
    check_tool(snapshot, tool_id)
}

fn check_tool(snapshot: &Value, tool_id: &str) -> Result<()> {
    let count = snapshot["tools"]
        .as_array()
        .ok_or_else(conflict)?
        .iter()
        .filter(|tool| tool["id"].as_str() == Some(tool_id))
        .count();
    if count != 1 {
        return Err(conflict());
    }
    Ok(())
}

fn frozen_workflow(snapshot: &Value, owner: &DefinitionRef) -> Result<Workflow> {
    let workflow: Workflow =
        serde_json::from_value(snapshot["workflow"].clone()).map_err(|_| conflict())?;
    if workflow.id != owner.id || workflow.version != owner.version {
        return Err(conflict());
    }
    Ok(workflow)
}

/// Callers verify the run/node/call and agent snapshot within the same transaction; this only resolves the explicitly frozen graph.
pub(crate) fn tool_owner(
    snapshot: &Value,
    target: &Target,
    key: &NodeKey,
    kind: &NodeKind,
    tool_id: &str,
) -> Result<ToolOwner> {
    let version = target.version.as_deref().ok_or_else(conflict)?;
    if target.kind == TargetKind::Agent {
        if *kind != NodeKind::Agent || key.node_path != ["root"] || !key.iteration_path.is_empty() {
            return Err(conflict());
        }
        let agent = reference(DefinitionKind::Agent, &target.id, version);
        check_agent(snapshot, &agent, tool_id)?;
        return Ok(ToolOwner {
            agent: Some(agent),
            workflow: None,
            state_scope: None,
        });
    }
    let mut owner = reference(DefinitionKind::Workflow, &target.id, version);
    let mut owner_snapshot = snapshot;
    let workflow = frozen_workflow(owner_snapshot, &owner)?;
    let mut state_scope = workflow.state.map(|state| {
        (
            serde_json::json!([[workflow.root.id()], []]).to_string(),
            state,
        )
    });
    let mut node = workflow.root;
    let mut path_index = 0;
    let mut iteration_index = 0;
    loop {
        if key.node_path.get(path_index).map(String::as_str) != Some(node.id()) {
            return Err(conflict());
        }
        path_index += 1;
        if path_index == key.node_path.len() {
            if iteration_index != key.iteration_path.len() {
                return Err(conflict());
            }
            return match node {
                WorkflowNode::Tool {
                    tool_id: expected, ..
                } if *kind == NodeKind::Tool && expected == tool_id => {
                    check_tool(owner_snapshot, tool_id)?;
                    Ok(ToolOwner {
                        agent: None,
                        workflow: Some(owner),
                        state_scope: state_scope
                            .filter(|_| super::typed::is_stateful_step_tool(tool_id)),
                    })
                }
                WorkflowNode::Agent {
                    agent_id, version, ..
                } if *kind == NodeKind::Agent => {
                    let agent = reference(DefinitionKind::Agent, &agent_id, &version);
                    let dependency = snapshot["dependencies"]
                        .get(serde_json::to_string(&agent)?)
                        .ok_or_else(conflict)?;
                    check_agent(dependency, &agent, tool_id)?;
                    Ok(ToolOwner {
                        agent: Some(agent),
                        workflow: Some(owner),
                        state_scope: None,
                    })
                }
                _ => Err(conflict()),
            };
        }
        let next_id = key.node_path.get(path_index).ok_or_else(conflict)?;
        let children = match node {
            WorkflowNode::Sequence { steps, .. } => steps,
            WorkflowNode::Parallel { branches, .. } => branches,
            WorkflowNode::Branch {
                predicate,
                on_true,
                on_false,
                ..
            } => vec![*predicate, *on_true, *on_false],
            WorkflowNode::ForEach { body, .. } => {
                key.iteration_path
                    .get(iteration_index)
                    .ok_or_else(conflict)?;
                iteration_index += 1;
                vec![*body]
            }
            WorkflowNode::While {
                body,
                condition,
                max_iterations,
                ..
            } => {
                let iteration = *key
                    .iteration_path
                    .get(iteration_index)
                    .ok_or_else(conflict)?;
                if iteration > max_iterations
                    || (iteration == max_iterations && next_id == body.id())
                {
                    return Err(conflict());
                }
                iteration_index += 1;
                vec![*body, *condition]
            }
            WorkflowNode::DoUntil {
                body,
                condition,
                max_iterations,
                ..
            }
            | WorkflowNode::DoWhile {
                body,
                condition,
                max_iterations,
                ..
            } => {
                let iteration = key
                    .iteration_path
                    .get(iteration_index)
                    .ok_or_else(conflict)?;
                if *iteration >= max_iterations {
                    return Err(conflict());
                }
                iteration_index += 1;
                vec![*body, *condition]
            }
            WorkflowNode::Workflow {
                workflow_id,
                version,
                ..
            } => {
                owner = reference(DefinitionKind::Workflow, &workflow_id, &version);
                owner_snapshot = snapshot["dependencies"]
                    .get(serde_json::to_string(&owner)?)
                    .ok_or_else(conflict)?;
                let workflow = frozen_workflow(owner_snapshot, &owner)?;
                let mut scope_path = key.node_path[..path_index].to_vec();
                scope_path.push(workflow.root.id().into());
                state_scope = workflow.state.map(|state| {
                    (
                        serde_json::json!([scope_path, &key.iteration_path[..iteration_index]])
                            .to_string(),
                        state,
                    )
                });
                vec![workflow.root]
            }
            _ => return Err(conflict()),
        };
        let mut matching = children.into_iter().filter(|child| child.id() == next_id);
        node = matching.next().ok_or_else(conflict)?;
        if matching.next().is_some() {
            return Err(conflict());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn key(path: &[&str], iterations: &[u32]) -> NodeKey {
        NodeKey {
            run_id: "run".into(),
            node_path: path.iter().map(|part| (*part).into()).collect(),
            iteration_path: iterations.to_vec(),
        }
    }

    fn target(kind: TargetKind, id: &str) -> Target {
        Target {
            kind,
            id: id.into(),
            version: Some("1".into()),
        }
    }

    fn dependency(snapshot: &mut Value, owner: DefinitionRef, value: Value) {
        snapshot["dependencies"][serde_json::to_string(&owner).unwrap()] = value;
    }

    #[test]
    fn root_agent_requires_exact_snapshot_path_kind_and_tool() {
        let snapshot = json!({"id":"agent","version":"1","tools":[{"id":"tool"}]});
        let target = target(TargetKind::Agent, "agent");
        let node = key(&["root"], &[]);
        let owner = tool_owner(&snapshot, &target, &node, &NodeKind::Agent, "tool").unwrap();
        assert_eq!(
            owner.agent,
            Some(reference(DefinitionKind::Agent, "agent", "1"))
        );
        assert_eq!(owner.workflow, None);
        for invalid in [
            key(&["agent"], &[]),
            key(&["root"], &[0]),
            key(&["root", "tool"], &[]),
        ] {
            assert!(tool_owner(&snapshot, &target, &invalid, &NodeKind::Agent, "tool").is_err());
        }
        assert!(tool_owner(&snapshot, &target, &node, &NodeKind::Tool, "tool").is_err());
        assert!(tool_owner(&snapshot, &target, &node, &NodeKind::Agent, "other").is_err());
        let mut invalid = snapshot;
        invalid["version"] = json!("2");
        assert!(tool_owner(&invalid, &target, &node, &NodeKind::Agent, "tool").is_err());
    }

    #[test]
    fn delegated_agent_tools_are_not_owned_by_parent_workflow_node() {
        let snapshot = json!({
            "workflow":{"id":"flow","version":"1","root":{
                "kind":"delegate","id":"child","binding":{
                    "alias":"child",
                    "address":{"kind":"local","agent":{
                        "kind":"agent","id":"agent","version":"1"
                    }},
                    "definition_hash":"a".repeat(64),"max_steps":3
                }
            }},
            "tools":[{"id":"tool"}],"dependencies":{}
        });
        let target = target(TargetKind::Workflow, "flow");
        let key = key(&["child"], &[]);
        for kind in [NodeKind::Agent, NodeKind::Tool, NodeKind::Delegate] {
            assert!(tool_owner(&snapshot, &target, &key, &kind, "tool").is_err());
        }
    }

    #[test]
    fn nested_workflows_and_agent_use_nearest_frozen_definition() {
        let workflow = reference(DefinitionKind::Workflow, "inner", "1");
        let agent = reference(DefinitionKind::Agent, "agent", "1");
        let mut snapshot = json!({
            "workflow":{"id":"outer","version":"1","root":{
                "kind":"parallel","id":"root","max_concurrency":2,"branches":[
                    {"kind":"tool","id":"outer-tool","tool_id":"tool"},
                    {"kind":"workflow","id":"nested","workflow_id":"inner","version":"1"}
                ]
            }},
            "tools":[{"id":"tool"}],"dependencies":{}
        });
        dependency(
            &mut snapshot,
            workflow.clone(),
            json!({
                "workflow":{"id":"inner","version":"1","root":{
                    "kind":"sequence","id":"child","steps":[
                        {"kind":"tool","id":"inner-tool","tool_id":"tool"},
                        {"kind":"agent","id":"model","agent_id":"agent","version":"1"}
                    ]
                }},"tools":[{"id":"tool"}]
            }),
        );
        dependency(
            &mut snapshot,
            agent.clone(),
            json!({"id":"agent","version":"1","tools":[{"id":"tool"}]}),
        );
        let target = target(TargetKind::Workflow, "outer");
        let outer = tool_owner(
            &snapshot,
            &target,
            &key(&["root", "outer-tool"], &[]),
            &NodeKind::Tool,
            "tool",
        )
        .unwrap();
        assert_eq!(outer.workflow.unwrap().id, "outer");
        let inner_path = key(&["root", "nested", "child", "inner-tool"], &[]);
        let inner = tool_owner(&snapshot, &target, &inner_path, &NodeKind::Tool, "tool").unwrap();
        assert_eq!(
            inner,
            ToolOwner {
                agent: None,
                workflow: Some(workflow.clone()),
                state_scope: None
            }
        );
        let nested_agent = tool_owner(
            &snapshot,
            &target,
            &key(&["root", "nested", "child", "model"], &[]),
            &NodeKind::Agent,
            "tool",
        )
        .unwrap();
        assert_eq!(
            nested_agent,
            ToolOwner {
                agent: Some(agent),
                workflow: Some(workflow.clone()),
                state_scope: None
            }
        );
        assert!(
            tool_owner(
                &snapshot,
                &target,
                &key(&["root", "nested", "inner-tool"], &[]),
                &NodeKind::Tool,
                "tool"
            )
            .is_err()
        );
        assert!(tool_owner(&snapshot, &target, &inner_path, &NodeKind::Agent, "tool").is_err());
        assert!(tool_owner(&snapshot, &target, &inner_path, &NodeKind::Tool, "other").is_err());
        let dependency_key = serde_json::to_string(&workflow).unwrap();
        let saved = snapshot["dependencies"][&dependency_key].take();
        assert!(tool_owner(&snapshot, &target, &inner_path, &NodeKind::Tool, "tool").is_err());
        snapshot["dependencies"][&dependency_key] = saved;
        snapshot["dependencies"][&dependency_key]["workflow"]["version"] = json!("2");
        assert!(tool_owner(&snapshot, &target, &inner_path, &NodeKind::Tool, "tool").is_err());
    }

    #[test]
    fn legacy_repeat_and_foreach_consume_only_structural_iteration_indices() {
        let snapshot = json!({"workflow":{"id":"flow","version":"1","root":{
            "kind":"repeat","id":"loop","max_iterations":2,
            "body":{"kind":"for_each","id":"each","max_concurrency":2,"body":{
                "kind":"tool","id":"leaf","tool_id":"tool"
            }},"until":{"kind":"tool","id":"condition","tool_id":"tool"}
        }},"tools":[{"id":"tool"}],"dependencies":{}});
        let target = target(TargetKind::Workflow, "flow");
        let path = &["loop", "each", "leaf"];
        for indices in [&[0, 8][..], &[1, 3][..]] {
            let owner = tool_owner(
                &snapshot,
                &target,
                &key(path, indices),
                &NodeKind::Tool,
                "tool",
            )
            .unwrap();
            assert_eq!(owner.workflow.unwrap().id, "flow");
        }
        for indices in [&[][..], &[0][..], &[2, 0][..], &[0, 1, 2][..]] {
            assert!(
                tool_owner(
                    &snapshot,
                    &target,
                    &key(path, indices),
                    &NodeKind::Tool,
                    "tool"
                )
                .is_err()
            );
        }
        assert!(
            tool_owner(
                &snapshot,
                &target,
                &key(&["loop", "condition"], &[1]),
                &NodeKind::Tool,
                "tool"
            )
            .is_ok()
        );
    }

    #[test]
    fn stateful_workflow_attaches_state_scope_only_to_stateful_steps() {
        let stateless_step =
            super::super::TypedStep::<i64, i64>::new("stateless", "1", |_, value| Ok(value))
                .unwrap();
        let stateful_step = super::super::TypedStep::<i64, i64>::with_sync_state::<i64, _>(
            "stateful",
            "1",
            |_, value| Ok(value),
        )
        .unwrap();
        let stateless_node = stateless_step.node("stateless-node");
        let stateful_node = stateful_step.node("stateful-node");
        let stateless_tool_id = match &stateless_node {
            WorkflowNode::Tool { tool_id, .. } => tool_id.clone(),
            _ => unreachable!(),
        };
        let stateful_tool_id = match &stateful_node {
            WorkflowNode::Tool { tool_id, .. } => tool_id.clone(),
            _ => unreachable!(),
        };
        let workflow = Workflow::new(
            "flow",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::tool("plain-tool", "external"),
                    stateless_node,
                    stateful_node,
                ],
            ),
        )
        .with_state(0_i64)
        .unwrap();
        let snapshot = json!({
            "workflow": workflow,
            "tools": [
                {"id": "external"},
                {"id": stateless_tool_id},
                {"id": stateful_tool_id}
            ],
            "dependencies": {}
        });
        let target = target(TargetKind::Workflow, "flow");
        for (node_id, tool_id) in [
            ("plain-tool", "external"),
            ("stateless-node", stateless_tool_id.as_str()),
        ] {
            let owner = tool_owner(
                &snapshot,
                &target,
                &key(&["root", node_id], &[]),
                &NodeKind::Tool,
                tool_id,
            )
            .unwrap();
            assert_eq!(owner.state_scope, None);
        }
        let stateful_owner = tool_owner(
            &snapshot,
            &target,
            &key(&["root", "stateful-node"], &[]),
            &NodeKind::Tool,
            &stateful_tool_id,
        )
        .unwrap();
        assert!(stateful_owner.state_scope.is_some());
    }
}
