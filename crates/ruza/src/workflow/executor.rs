//! Computes the next step from durable node snapshots; effect execution and state commits must go through Runtime transactions.

use super::WorkflowNode;
use crate::{Error, Result};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

type LeafResult = (String, Option<(crate::CallId, String)>, Result<()>);

/// Node paths and loop iterations are both part of the logical identity.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Path {
    pub nodes: Vec<String>,
    pub iterations: Vec<u32>,
}

#[derive(Clone, Debug)]
pub(crate) struct Checkpoint {
    pub input: Value,
    pub status: crate::NodeStatus,
    pub output: Option<Value>,
}

#[derive(Clone, Debug)]
pub(crate) struct ParallelScope {
    path: Path,
    limit: usize,
}

#[derive(Clone, Debug)]
pub(crate) enum Action<'a> {
    Ensure {
        path: Path,
        input: Value,
        node: &'a WorkflowNode,
    },
    Skip {
        path: Path,
        input: Value,
        node: &'a WorkflowNode,
    },
    Execute {
        path: Path,
        input: Value,
        node: &'a WorkflowNode,
        tool_version: Option<String>,
        scopes: Vec<ParallelScope>,
    },
    CreateWait {
        path: Path,
        node: &'a WorkflowNode,
        definition_ref: crate::DefinitionRef,
    },
    Complete {
        path: Path,
        output: Value,
    },
    Wait,
    Failed(String),
}

enum Progress<'a> {
    Done(Value),
    Next(Vec<Action<'a>>),
}

struct WorkflowScope<'a> {
    bindings: &'a std::collections::BTreeMap<String, String>,
    definition_ref: &'a crate::DefinitionRef,
    root_input: &'a Value,
    request_context: &'a Value,
}

/// Commits only one state transition at a time and replans from the durable snapshot after each commit.
#[cfg(test)]
pub(crate) fn next<'a>(
    root: &'a WorkflowNode,
    registry: &'a crate::Registry,
    bindings: &std::collections::BTreeMap<String, String>,
    definition_ref: &crate::DefinitionRef,
    input: Value,
    checkpoints: &HashMap<Path, Checkpoint>,
) -> Result<Vec<Action<'a>>> {
    next_with_context(
        root,
        registry,
        bindings,
        definition_ref,
        input,
        &Value::Null,
        checkpoints,
    )
}

/// [`next`] with the run's request context, which mappings may read.
pub(crate) fn next_with_context<'a>(
    root: &'a WorkflowNode,
    registry: &'a crate::Registry,
    bindings: &std::collections::BTreeMap<String, String>,
    definition_ref: &crate::DefinitionRef,
    input: Value,
    request_context: &Value,
    checkpoints: &HashMap<Path, Checkpoint>,
) -> Result<Vec<Action<'a>>> {
    let path = Path {
        nodes: vec![root.id().into()],
        iterations: vec![],
    };
    let root_input = input.clone();
    match visit(
        root,
        path,
        input,
        checkpoints,
        registry,
        &WorkflowScope {
            bindings,
            definition_ref,
            root_input: &root_input,
            request_context,
        },
        &[],
    )? {
        Progress::Done(output) => Ok(vec![Action::Complete {
            path: Path {
                nodes: vec![],
                iterations: vec![],
            },
            output,
        }]),
        Progress::Next(actions) => Ok(actions),
    }
}

fn visit<'a>(
    node: &'a WorkflowNode,
    path: Path,
    input: Value,
    checkpoints: &HashMap<Path, Checkpoint>,
    registry: &'a crate::Registry,
    scope: &WorkflowScope<'_>,
    scopes: &[ParallelScope],
) -> Result<Progress<'a>> {
    let Some(checkpoint) = checkpoints.get(&path) else {
        return Ok(Progress::Next(vec![Action::Ensure { path, input, node }]));
    };
    if checkpoint.input != input {
        return Err(Error::Conflict(
            "workflow node input does not match durable checkpoint".into(),
        ));
    }
    use crate::NodeStatus;
    match checkpoint.status {
        NodeStatus::Success => {
            return Ok(Progress::Done(checkpoint.output.clone().ok_or_else(
                || Error::Conflict("completed node is missing output".into()),
            )?));
        }
        NodeStatus::Failed | NodeStatus::Canceled => {
            return Ok(Progress::Next(vec![Action::Failed(
                if checkpoint.status == NodeStatus::Canceled {
                    "node canceled".into()
                } else {
                    "node execution failed".into()
                },
            )]));
        }
        NodeStatus::OutcomeUnknown | NodeStatus::Waiting | NodeStatus::Suspended => {
            return Ok(Progress::Next(vec![Action::Wait]));
        }
        NodeStatus::Pending | NodeStatus::Running => {}
        NodeStatus::Skipped => {
            return Err(Error::Conflict("skipped node cannot be executed".into()));
        }
    }
    let result = match node {
        WorkflowNode::Wait { .. } | WorkflowNode::Sleep { .. } => {
            return Ok(Progress::Next(vec![Action::CreateWait {
                path,
                node,
                definition_ref: scope.definition_ref.clone(),
            }]));
        }
        WorkflowNode::Tool { .. } | WorkflowNode::Agent { .. } | WorkflowNode::Delegate { .. } => {
            if matches!(node, WorkflowNode::Delegate { .. })
                && input.as_str().is_none_or(|task| task.len() > 16 * 1024)
            {
                return Ok(Progress::Next(vec![Action::Failed(
                    "delegation node input must be a task string no larger than 16 KiB".into(),
                )]));
            }
            if checkpoint.status == NodeStatus::Running {
                return Ok(Progress::Next(vec![Action::Wait]));
            }
            let tool_version = match node {
                WorkflowNode::Tool { tool_id, .. } => Some(
                    scope
                        .bindings
                        .get(tool_id)
                        .ok_or_else(|| Error::Conflict("tool version binding not found".into()))?
                        .clone(),
                ),
                _ => None,
            };
            return Ok(Progress::Next(vec![Action::Execute {
                path,
                input,
                node,
                tool_version,
                scopes: scopes.to_vec(),
            }]));
        }
        WorkflowNode::Sequence { steps, .. } => {
            let mut value = input;
            for step in steps {
                match visit(
                    step,
                    child(&path, step),
                    value,
                    checkpoints,
                    registry,
                    scope,
                    scopes,
                )? {
                    Progress::Done(output) => value = output,
                    other => return Ok(other),
                }
            }
            value
        }
        WorkflowNode::Branch {
            predicate,
            on_true,
            on_false,
            ..
        } => {
            let decision = match visit(
                predicate,
                child(&path, predicate),
                input.clone(),
                checkpoints,
                registry,
                scope,
                scopes,
            )? {
                Progress::Done(output) => match output.as_bool() {
                    Some(decision) => decision,
                    None => {
                        return Ok(Progress::Next(vec![Action::Failed(
                            "branch condition must return a boolean".into(),
                        )]));
                    }
                },
                other => return Ok(other),
            };
            let (selected, skipped) = if decision {
                (on_true, on_false)
            } else {
                (on_false, on_true)
            };
            let skipped_path = child(&path, skipped);
            match checkpoints.get(&skipped_path).map(|item| &item.status) {
                None | Some(NodeStatus::Pending) => {
                    return Ok(Progress::Next(vec![Action::Skip {
                        path: skipped_path,
                        input,
                        node: skipped,
                    }]));
                }
                Some(NodeStatus::Skipped) => {}
                _ => {
                    return Err(Error::Conflict(
                        "unselected branch already has execution state".into(),
                    ));
                }
            }
            match visit(
                selected,
                child(&path, selected),
                input,
                checkpoints,
                registry,
                scope,
                scopes,
            )? {
                Progress::Done(output) => output,
                other => return Ok(other),
            }
        }
        WorkflowNode::Map {
            pointer,
            fields,
            default,
            ..
        } => {
            if let Some(field_map) = fields {
                // An earlier node's output: the deepest completed checkpoint of that node whose
                // loop iterations enclose this node, so loops read their own iteration.
                let step = |id: &str| {
                    checkpoints
                        .iter()
                        .filter(|(candidate, checkpoint)| {
                            candidate.nodes.last().is_some_and(|last| last == id)
                                && checkpoint.status == crate::NodeStatus::Success
                                && path.iterations.starts_with(&candidate.iterations)
                        })
                        .max_by(|(a, _), (b, _)| {
                            a.iterations
                                .len()
                                .cmp(&b.iterations.len())
                                .then_with(|| a.nodes.len().cmp(&b.nodes.len()))
                                .then_with(|| b.nodes.cmp(&a.nodes))
                        })
                        .and_then(|(_, checkpoint)| checkpoint.output.clone())
                };
                let sources = crate::workflow::MapSources {
                    initial: scope.root_input,
                    context: scope.request_context,
                    step: &step,
                };
                let mut mapped = serde_json::Map::with_capacity(field_map.len());
                for (key, field) in field_map {
                    let Some(value) = field.resolve(&input, &sources).or_else(|| default.clone())
                    else {
                        return Ok(Progress::Next(vec![Action::Failed(
                            "JSON Pointer did not match input".into(),
                        )]));
                    };
                    mapped.insert(key.clone(), value);
                }
                Value::Object(mapped)
            } else {
                match input.pointer(pointer).cloned().or_else(|| default.clone()) {
                    Some(value) => value,
                    None => {
                        return Ok(Progress::Next(vec![Action::Failed(
                            "JSON Pointer did not match input".into(),
                        )]));
                    }
                }
            }
        }
        WorkflowNode::ForEach {
            body,
            max_concurrency,
            ..
        } => {
            let Some(items) = input.as_array() else {
                return Ok(Progress::Next(vec![Action::Failed(
                    "ForEach input must be an array".into(),
                )]));
            };
            let mut nested_scopes = scopes.to_vec();
            nested_scopes.push(ParallelScope {
                path: path.clone(),
                limit: *max_concurrency,
            });
            let mut outputs = Vec::with_capacity(items.len());
            let mut actions = Vec::new();
            for (index, item) in items.iter().enumerate() {
                let Ok(index) = u32::try_from(index) else {
                    return Ok(Progress::Next(vec![Action::Failed(
                        "ForEach item count out of range".into(),
                    )]));
                };
                let mut item_path = path.clone();
                item_path.iterations.push(index);
                match visit(
                    body,
                    child(&item_path, body),
                    item.clone(),
                    checkpoints,
                    registry,
                    scope,
                    &nested_scopes,
                )? {
                    Progress::Done(output) => outputs.push(output),
                    Progress::Next(frontier) => actions.extend(frontier),
                }
            }
            if !actions.is_empty() {
                return Ok(Progress::Next(actions));
            }
            Value::Array(outputs)
        }
        WorkflowNode::While {
            body,
            condition,
            max_iterations,
            ..
        } => {
            let mut value = input;
            for iteration in 0..=*max_iterations {
                let mut loop_path = path.clone();
                loop_path.iterations.push(iteration);
                let decision = match visit(
                    condition,
                    child(&loop_path, condition),
                    value.clone(),
                    checkpoints,
                    registry,
                    scope,
                    scopes,
                )? {
                    Progress::Done(output) => match output.as_bool() {
                        Some(decision) => decision,
                        None => {
                            return Ok(Progress::Next(vec![Action::Failed(
                                "loop condition must return a boolean".into(),
                            )]));
                        }
                    },
                    other => return Ok(other),
                };
                if !decision {
                    return Ok(Progress::Next(vec![Action::Complete {
                        path,
                        output: value,
                    }]));
                }
                if iteration == *max_iterations {
                    return Ok(Progress::Next(vec![Action::Failed(
                        "loop iteration limit reached".into(),
                    )]));
                }
                value = match visit(
                    body,
                    child(&loop_path, body),
                    value,
                    checkpoints,
                    registry,
                    scope,
                    scopes,
                )? {
                    Progress::Done(output) => output,
                    other => return Ok(other),
                };
            }
            unreachable!("bounded loop must return")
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
            let mut value = input;
            let mut finished = false;
            for iteration in 0..*max_iterations {
                let mut loop_path = path.clone();
                loop_path.iterations.push(iteration);
                value = match visit(
                    body,
                    child(&loop_path, body),
                    value,
                    checkpoints,
                    registry,
                    scope,
                    scopes,
                )? {
                    Progress::Done(output) => output,
                    other => return Ok(other),
                };
                let decision = match visit(
                    condition,
                    child(&loop_path, condition),
                    value.clone(),
                    checkpoints,
                    registry,
                    scope,
                    scopes,
                )? {
                    Progress::Done(output) => match output.as_bool() {
                        Some(decision) => decision,
                        None => {
                            return Ok(Progress::Next(vec![Action::Failed(
                                "loop condition must return a boolean".into(),
                            )]));
                        }
                    },
                    other => return Ok(other),
                };
                if decision == matches!(node, WorkflowNode::DoUntil { .. }) {
                    finished = true;
                    break;
                }
            }
            if !finished {
                return Ok(Progress::Next(vec![Action::Failed(
                    "loop iteration limit reached".into(),
                )]));
            }
            value
        }
        WorkflowNode::Workflow {
            workflow_id,
            version,
            ..
        } => {
            let workflow = registry
                .workflow_version(workflow_id, version)
                .ok_or_else(|| {
                    Error::Conflict("nested workflow version is not registered".into())
                })?;
            let child_bindings = registry.workflow_bindings(workflow_id, version)?;
            let child_ref = crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: workflow_id.clone(),
                version: version.clone(),
            };
            // A nested workflow's own input is its initial input; the request context is shared.
            let nested_input = input.clone();
            match visit(
                &workflow.root,
                child(&path, &workflow.root),
                input,
                checkpoints,
                registry,
                &WorkflowScope {
                    bindings: child_bindings,
                    definition_ref: &child_ref,
                    root_input: &nested_input,
                    request_context: scope.request_context,
                },
                scopes,
            )? {
                Progress::Done(output) => output,
                other => return Ok(other),
            }
        }
        WorkflowNode::Parallel {
            branches,
            max_concurrency,
            ..
        } => {
            let mut nested_scopes = scopes.to_vec();
            nested_scopes.push(ParallelScope {
                path: path.clone(),
                limit: *max_concurrency,
            });
            let mut outputs = serde_json::Map::new();
            let mut actions = Vec::new();
            for branch in branches {
                match visit(
                    branch,
                    child(&path, branch),
                    input.clone(),
                    checkpoints,
                    registry,
                    scope,
                    &nested_scopes,
                )? {
                    Progress::Done(output) => {
                        outputs.insert(branch.id().into(), output);
                    }
                    Progress::Next(frontier) => actions.extend(frontier),
                }
            }
            if !actions.is_empty() {
                return Ok(Progress::Next(actions));
            }
            Value::Object(outputs)
        }
    };
    Ok(Progress::Next(vec![Action::Complete {
        path,
        output: result,
    }]))
}

fn node_kind(node: &WorkflowNode) -> crate::NodeKind {
    use crate::NodeKind;
    match node {
        WorkflowNode::Tool { .. } => NodeKind::Tool,
        WorkflowNode::Wait { .. } | WorkflowNode::Sleep { .. } => NodeKind::Wait,
        WorkflowNode::Map { .. } => NodeKind::Map,
        WorkflowNode::ForEach { .. } => NodeKind::ForEach,
        WorkflowNode::Agent { .. } => NodeKind::Agent,
        WorkflowNode::Delegate { .. } => NodeKind::Delegate,
        WorkflowNode::Workflow { .. } => NodeKind::Workflow,
        WorkflowNode::Sequence { .. } => NodeKind::Sequence,
        WorkflowNode::Branch { .. } => NodeKind::Branch,
        WorkflowNode::DoUntil { .. } => NodeKind::DoUntil,
        WorkflowNode::DoWhile { .. } => NodeKind::DoWhile,
        WorkflowNode::While { .. } => NodeKind::While,
        WorkflowNode::Parallel { .. } => NodeKind::Parallel,
    }
}

fn child(parent: &Path, node: &WorkflowNode) -> Path {
    let mut path = parent.clone();
    path.nodes.push(node.id().into());
    path
}

fn occupies_parallel_slot(
    node: &crate::NodeInstance,
    active_agent_nodes: &HashSet<String>,
) -> bool {
    use crate::{NodeKind, NodeStatus};
    match node.kind {
        NodeKind::Tool => node.status == NodeStatus::Running,
        NodeKind::Agent => {
            node.status == NodeStatus::Running || active_agent_nodes.contains(&node.id)
        }
        NodeKind::Delegate => matches!(
            node.status,
            NodeStatus::Running | NodeStatus::Waiting | NodeStatus::OutcomeUnknown
        ),
        _ => false,
    }
}

async fn wait_for_run_change(watch: &mut crate::RunWatch) {
    if !watch.changed().await {
        std::future::pending::<()>().await;
    }
}

impl crate::Runtime {
    /// Advances the workflow from database node snapshots; external effects are never awaited inside a write transaction.
    pub(crate) async fn drive_workflow(&self, run_id: &crate::RunId) -> Result<()> {
        use crate::{NodeKey, NodeKind, NodeStatus, RunStatus};
        use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
        if self.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        let initial_run = self.get_run(run_id).await?;
        self.check_definition(&initial_run).await?;
        let mut watch = self.watch_run(run_id);
        let mut inflight: FuturesUnordered<futures::future::BoxFuture<'_, LeafResult>> =
            FuturesUnordered::new();
        let mut inflight_nodes = std::collections::HashSet::new();
        loop {
            if self.inner.shutdown.is_cancelled() {
                return Ok(());
            }
            let mut tx = self.write_tx().await?;
            let mut run = tx.get_run(run_id).await?;
            let stop = tx.get_stop(run_id).await?;
            let nodes = tx.list_nodes(run_id).await?;
            if let Some(intent) = stop {
                self.request_child_cancel_in_tx(&mut tx, run_id).await?;
                let unsettled_children =
                    Self::has_unsettled_children_in_tx(&mut tx, run_id).await?;
                let started: Vec<String> =
                    sqlx::query_scalar("SELECT id FROM calls WHERE run_id=? AND status='started'")
                        .bind(run_id)
                        .fetch_all(tx.db())
                        .await?;
                for call_id in started {
                    self.cancel_tool(&call_id);
                }
                for node in nodes.iter().filter(|node| {
                    node.kind == NodeKind::Agent && node.status == NodeStatus::Running
                }) {
                    self.cancel_tool(&format!("model:{}", node.id));
                }
                if nodes
                    .iter()
                    .any(|node| node.status == NodeStatus::OutcomeUnknown)
                {
                    if run.status != RunStatus::OutcomeUnknown {
                        run.status = RunStatus::OutcomeUnknown;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":"outcome_unknown","output":null,"error":null}),
                        )
                        .await?;
                    }
                    tx.commit().await?;
                    if inflight.is_empty() {
                        return Ok(());
                    }
                    if let Some((node_id, identity, result)) = inflight.next().await {
                        self.settle_failed_workflow_leaf(
                            run_id,
                            &node_id,
                            identity.as_ref(),
                            result,
                        )
                        .await?;
                        inflight_nodes.remove(&node_id);
                    }
                    continue;
                }
                if nodes.iter().any(|node| {
                    matches!(&node.kind, NodeKind::Tool | NodeKind::Agent)
                        && node.status == NodeStatus::Running
                }) {
                    tx.commit().await?;
                    if inflight.is_empty() {
                        return Ok(());
                    }
                    if let Some((node_id, identity, result)) = inflight.next().await {
                        self.settle_failed_workflow_leaf(
                            run_id,
                            &node_id,
                            identity.as_ref(),
                            result,
                        )
                        .await?;
                        inflight_nodes.remove(&node_id);
                    }
                    continue;
                }
                if unsettled_children {
                    // Stop is a durable intent; the parent run may finish only after child runs have settled.
                    if run.status != RunStatus::Waiting {
                        run.status = RunStatus::Waiting;
                        tx.append_event(
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":"waiting","output":null,"error":null}),
                        )
                        .await?;
                    }
                    tx.commit().await?;
                    return Ok(());
                }
                if !matches!(
                    run.status,
                    RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::Success
                        | RunStatus::Tripwire
                ) {
                    run.status = match intent.kind {
                        crate::StopKind::Failed => RunStatus::Failed,
                        crate::StopKind::Canceled => RunStatus::Canceled,
                        crate::StopKind::Tripwire => RunStatus::Tripwire,
                    };
                    run.error = intent.error;
                    let status = run.status.clone();
                    let error = run.error.clone();
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":status,"output":null,"error":error}),
                    )
                    .await?;
                    tx.commit().await?;
                }
                return Ok(());
            }
            if run.status == RunStatus::OutcomeUnknown
                || nodes
                    .iter()
                    .any(|node| node.status == NodeStatus::OutcomeUnknown)
            {
                if run.status != RunStatus::OutcomeUnknown {
                    run.status = RunStatus::OutcomeUnknown;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"outcome_unknown","output":null,"error":null}),
                    )
                    .await?;
                }
                tx.commit().await?;
                if inflight.is_empty() {
                    return Ok(());
                }
                if let Some((node_id, identity, result)) = inflight.next().await {
                    self.settle_failed_workflow_leaf(run_id, &node_id, identity.as_ref(), result)
                        .await?;
                    inflight_nodes.remove(&node_id);
                }
                continue;
            }
            if !matches!(
                run.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            ) {
                return Ok(());
            }
            // An Agent waiting on child calls still occupies a real execution slot; ordinary approval pauses do not hold slots forever.
            let mut active_agent_nodes = inflight_nodes.clone();
            let child_agent_nodes: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT parent_node_id FROM child_invocations WHERE parent_run_id=? AND origin_kind='agent_tool' AND applied=0",
            )
            .bind(run_id)
            .fetch_all(tx.db())
            .await?;
            active_agent_nodes.extend(child_agent_nodes);
            let version =
                run.target.version.as_deref().ok_or_else(|| {
                    Error::Conflict("run is not bound to a workflow version".into())
                })?;
            let workflow = self
                .inner
                .registry
                .workflow_version(&run.target.id, version)
                .ok_or_else(|| Error::Conflict("workflow version is not registered".into()))?
                .clone();
            let checkpoints: HashMap<_, _> = nodes
                .iter()
                .map(|node| {
                    (
                        Path {
                            nodes: node.key.node_path.clone(),
                            iterations: node.key.iteration_path.clone(),
                        },
                        Checkpoint {
                            input: node.input.clone(),
                            status: node.status.clone(),
                            output: node.output.clone(),
                        },
                    )
                })
                .collect();
            let request_context = {
                let raw: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
                    .bind(&run.id)
                    .fetch_one(&self.inner.pool)
                    .await?;
                crate::runtime::decode::<crate::StartRun>(&raw)?.request_context
            };
            let mut actions = next_with_context(
                &workflow.root,
                &self.inner.registry,
                self.inner
                    .registry
                    .workflow_bindings(&workflow.id, &workflow.version)?,
                &crate::DefinitionRef {
                    kind: crate::DefinitionKind::Workflow,
                    id: workflow.id.clone(),
                    version: workflow.version.clone(),
                },
                run.input.clone(),
                &request_context,
                &checkpoints,
            )?;
            let mut selected = actions
                .iter()
                .position(|action| matches!(action, Action::Failed(_)))
                .or_else(|| {
                    actions.iter().position(|action| {
                        matches!(
                            action,
                            Action::Ensure { .. }
                                | Action::Skip { .. }
                                | Action::CreateWait { .. }
                                | Action::Complete { .. }
                        )
                    })
                });
            let mut earliest_retry: Option<chrono::DateTime<chrono::FixedOffset>> = None;
            if selected.is_none()
                && actions
                    .iter()
                    .any(|action| matches!(action, Action::Execute { .. }))
            {
                let existing_calls: HashMap<String, (String, Option<String>)> =
                    sqlx::query_as::<_, (String, String, Option<String>)>(
                        "SELECT node_instance_id, status, next_retry_at FROM calls WHERE run_id=? AND node_instance_id IS NOT NULL AND turn_id=0 AND call_index=0",
                    )
                    .bind(run_id)
                    .fetch_all(tx.db())
                    .await?
                    .into_iter()
                    .map(|(node_id, status, retry_at)| (node_id, (status, retry_at)))
                    .collect();
                let in_scope = |candidate: &crate::NodeInstance, scope: &ParallelScope| {
                    candidate.key.node_path.starts_with(&scope.path.nodes)
                        && candidate
                            .key
                            .iteration_path
                            .starts_with(&scope.path.iterations)
                };
                let occupies_approval_slot = |candidate: &crate::NodeInstance| {
                    occupies_parallel_slot(candidate, &active_agent_nodes)
                        || (candidate.kind == NodeKind::Tool
                            && (candidate.status == NodeStatus::Suspended
                                || existing_calls
                                    .get(&candidate.id)
                                    .is_some_and(|(status, _)| {
                                        matches!(
                                            status.as_str(),
                                            "pending" | "approved" | "started" | "unknown"
                                        )
                                    })))
                };
                for (index, action) in actions.iter().enumerate() {
                    if let Action::Execute {
                        path,
                        node,
                        tool_version,
                        scopes,
                        ..
                    } = action
                    {
                        let instance = nodes
                            .iter()
                            .find(|item| {
                                item.key.node_path == path.nodes
                                    && item.key.iteration_path == path.iterations
                            })
                            .ok_or_else(|| {
                                Error::Conflict("node checkpoint does not exist".into())
                            })?;
                        if inflight_nodes.contains(&instance.id) {
                            continue;
                        }
                        if instance.kind == NodeKind::Tool
                            && let Some(retry_at) = existing_calls
                                .get(&instance.id)
                                .and_then(|(_, retry_at)| retry_at.as_deref())
                        {
                            let deadline = chrono::DateTime::parse_from_rfc3339(retry_at)
                                .map_err(|_| Error::Conflict("invalid retry time".into()))?;
                            if deadline > chrono::Utc::now() {
                                earliest_retry =
                                    Some(earliest_retry.map_or(deadline, |old| old.min(deadline)));
                                continue;
                            }
                        }
                        let waiting_for_new_approval =
                            if let WorkflowNode::Tool { tool_id, .. } = node {
                                let tool = tool_version.as_deref().and_then(|version| {
                                    self.inner.registry.tool_version(tool_id, version)
                                });
                                tool.is_some_and(|tool| tool.definition.require_approval)
                                    && !existing_calls.contains_key(&instance.id)
                            } else {
                                false
                            };
                        let can_dispatch = if waiting_for_new_approval {
                            scopes.iter().all(|scope| {
                                nodes
                                    .iter()
                                    .filter(|candidate| {
                                        in_scope(candidate, scope)
                                            && occupies_approval_slot(candidate)
                                    })
                                    .count()
                                    < scope.limit.max(64)
                            })
                        } else {
                            occupies_parallel_slot(instance, &active_agent_nodes)
                                || scopes.iter().all(|scope| {
                                    nodes
                                        .iter()
                                        .filter(|candidate| {
                                            in_scope(candidate, scope)
                                                && occupies_parallel_slot(
                                                    candidate,
                                                    &active_agent_nodes,
                                                )
                                        })
                                        .count()
                                        < scope.limit
                                })
                        };
                        if can_dispatch {
                            selected = Some(index);
                            break;
                        }
                    }
                }
            }
            let Some(index) = selected else {
                if let Some(deadline) = earliest_retry {
                    let delay = deadline
                        .signed_duration_since(chrono::Utc::now())
                        .to_std()
                        .unwrap_or_default()
                        .min(std::time::Duration::from_millis(250));
                    drop(tx);
                    if inflight.is_empty() {
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {},
                            _ = wait_for_run_change(&mut watch) => {},
                            _ = self.inner.shutdown.cancelled() => {},
                        }
                    } else {
                        tokio::select! {
                            result = inflight.next() => {
                                if let Some((node_id, identity, result)) = result {
                                    self.settle_failed_workflow_leaf(run_id, &node_id, identity.as_ref(), result).await?;
                                    inflight_nodes.remove(&node_id);
                                }
                            },
                            _ = tokio::time::sleep(delay) => {},
                            _ = wait_for_run_change(&mut watch) => {},
                            _ = self.inner.shutdown.cancelled() => {},
                        }
                    }
                    continue;
                }
                if inflight.is_empty() {
                    let waiting_status = if !run.pending_approvals.is_empty()
                        || nodes
                            .iter()
                            .any(|node| node.status == NodeStatus::Suspended)
                    {
                        Some(RunStatus::Suspended)
                    } else if nodes.iter().any(|node| node.status == NodeStatus::Waiting) {
                        Some(RunStatus::Waiting)
                    } else {
                        None
                    };
                    if let Some(status) = waiting_status
                        && run.status != status
                    {
                        run.status = status.clone();
                        tx.append_event(
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":status,"output":null,"error":null}),
                        )
                        .await?;
                        tx.commit().await?;
                    }
                    return Ok(());
                }
                if run.status != RunStatus::Running {
                    run.status = RunStatus::Running;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"running","output":null,"error":null}),
                    )
                    .await?;
                    tx.commit().await?;
                    continue;
                }
                drop(tx);
                tokio::select! {
                    result = inflight.next() => {
                        if let Some((node_id, identity, result)) = result {
                            self.settle_failed_workflow_leaf(run_id, &node_id, identity.as_ref(), result).await?;
                            inflight_nodes.remove(&node_id);
                        }
                    },
                    _ = wait_for_run_change(&mut watch) => {},
                    _ = self.inner.shutdown.cancelled() => {},
                }
                continue;
            };
            let action = actions.remove(index);
            match action {
                Action::Ensure { path, input, node } => {
                    let kind = node_kind(node);
                    let key = NodeKey {
                        run_id: run_id.into(),
                        node_path: path.nodes,
                        iteration_path: path.iterations,
                    };
                    tx.ensure_node(&key, kind, &input).await?;
                    tx.commit().await?;
                }
                Action::Skip { path, input, node } => {
                    let key = NodeKey {
                        run_id: run_id.into(),
                        node_path: path.nodes,
                        iteration_path: path.iterations,
                    };
                    let instance = tx.ensure_node(&key, node_kind(node), &input).await?;
                    tx.transition_node(
                        &instance.id,
                        instance.revision,
                        NodeStatus::Skipped,
                        None,
                        None,
                    )
                    .await?;
                    tx.commit().await?;
                }
                Action::CreateWait {
                    path,
                    node,
                    definition_ref,
                } => {
                    let instance = nodes
                        .iter()
                        .find(|item| {
                            item.key.node_path == path.nodes
                                && item.key.iteration_path == path.iterations
                        })
                        .ok_or_else(|| Error::Conflict("wait node does not exist".into()))?;
                    match node {
                        WorkflowNode::Wait {
                            condition, prompt, ..
                        } => {
                            crate::suspension::create_wait(
                                &mut tx,
                                &mut run,
                                instance,
                                &definition_ref,
                                condition,
                                prompt,
                            )
                            .await?;
                        }
                        WorkflowNode::Sleep { duration_ms, .. } => {
                            crate::suspension::create_sleep_in_tx(
                                &mut tx,
                                &mut run,
                                instance,
                                &definition_ref,
                                *duration_ms,
                            )
                            .await?;
                        }
                        _ => return Err(Error::Conflict("invalid wait node definition".into())),
                    }
                    tx.commit().await?;
                }
                Action::Complete { path, output } if path.nodes.is_empty() => {
                    if Self::has_unsettled_children_in_tx(&mut tx, run_id).await? {
                        // The workflow must not publish a final answer before the child result is atomically consumed.
                        if run.status != RunStatus::Waiting {
                            run.status = RunStatus::Waiting;
                            tx.append_event(
                                &mut run,
                                crate::EventKind::RuzaRunStatus,
                                json!({"status":"waiting","output":null,"error":null}),
                            )
                            .await?;
                        }
                        tx.commit().await?;
                        return Ok(());
                    }
                    run.status = RunStatus::Success;
                    run.output = Some(output.clone());
                    let message = crate::Message {
                        id: crate::runtime::typed_id(crate::runtime::IdKind::Message),
                        thread_id: run.thread_id.clone(),
                        run_id: run.id.clone(),
                        role: "assistant".into(),
                        content: output.clone(),
                        created_at: crate::runtime::now(),
                    };
                    sqlx::query("INSERT INTO messages VALUES (?,?,?)")
                        .bind(&message.id)
                        .bind(&message.thread_id)
                        .bind(crate::runtime::encode(&message)?)
                        .execute(tx.db())
                        .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::TextEnd,
                        json!({"message":message,"attempt_id":crate::runtime::typed_id(crate::runtime::IdKind::Attempt)}),
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaRunStatus,
                        json!({"status":"success","output":output,"error":null}),
                    )
                    .await?;
                    let mut live_enqueued = false;
                    if let Some(live_cfg) = self.inner.registry.live_scoring() {
                        live_enqueued =
                            crate::eval::enqueue_for_completed_run_in_tx(tx.db(), &run, live_cfg)
                                .await?;
                    }
                    tx.commit().await?;
                    if live_enqueued {
                        let _ = crate::eval::recover_live_scores(self).await;
                    }
                    return Ok(());
                }
                Action::Complete { path, output } => {
                    let node = nodes
                        .iter()
                        .find(|node| {
                            node.key.node_path == path.nodes
                                && node.key.iteration_path == path.iterations
                        })
                        .ok_or_else(|| Error::Conflict("node checkpoint does not exist".into()))?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        NodeStatus::Success,
                        Some(output.clone()),
                        None,
                    )
                    .await?;
                    tx.append_event(&mut run, crate::EventKind::WorkflowStepResult, json!({"node_instance_id":node.id,"step_id":path.nodes.last(),"output":output})).await?;
                    tx.commit().await?;
                }
                Action::Execute {
                    path,
                    input,
                    node,
                    tool_version,
                    scopes: _,
                } => {
                    let instance = nodes
                        .iter()
                        .find(|node| {
                            node.key.node_path == path.nodes
                                && node.key.iteration_path == path.iterations
                        })
                        .ok_or_else(|| Error::Conflict("node checkpoint does not exist".into()))?;
                    if let WorkflowNode::Delegate { binding, .. } = node {
                        let input = input.as_str().ok_or_else(|| {
                            Error::Invalid("delegation node input must be a task string".into())
                        })?;
                        let child = self
                            .prepare_child_in_tx(&mut tx, &mut run, instance, binding, input)
                            .await?;
                        tx.commit().await?;
                        self.schedule_child(child.id);
                    } else if let WorkflowNode::Agent {
                        agent_id, version, ..
                    } = node
                    {
                        if let Err(error) = self
                            .init_agent_scope(tx.db(), &run, instance, agent_id, version, &input)
                            .await
                        {
                            let Some(body) = error.processor_abort_body() else {
                                return Err(error);
                            };
                            tx.transition_node(
                                &instance.id,
                                instance.revision,
                                NodeStatus::Failed,
                                None,
                                Some(body.clone()),
                            )
                            .await?;
                            tx.request_stop(
                                run_id,
                                &crate::StopIntent {
                                    kind: crate::StopKind::Tripwire,
                                    error: Some(body),
                                    requested_at: crate::runtime::now(),
                                },
                            )
                            .await?;
                            tx.commit().await?;
                            continue;
                        }
                        tx.transition_node(
                            &instance.id,
                            instance.revision,
                            NodeStatus::Running,
                            None,
                            None,
                        )
                        .await?;
                        run.status = RunStatus::Running;
                        tx.append_event(&mut run, crate::EventKind::WorkflowStepStart, json!({"node_instance_id":instance.id,"step_id":node.id(),"name":agent_id,"input":input})).await?;
                        let node_id = instance.id.clone();
                        let task_node_id = node_id.clone();
                        let run_id = run_id.to_owned();
                        tx.commit().await?;
                        let runtime = self.clone();
                        let handle = self.spawn_tracked(async move {
                            runtime.drive_agent_scope(&run_id, &task_node_id).await
                        })?;
                        inflight_nodes.insert(node_id.clone());
                        inflight.push(
                            async move {
                                let result = handle.await.unwrap_or_else(|_| {
                                    Err(Error::Internal("agent node task failed abnormally".into()))
                                });
                                (node_id, None, result)
                            }
                            .boxed(),
                        );
                    } else if let Some(claim) = self
                        .prepare_workflow_node(
                            tx,
                            &mut run,
                            instance,
                            node,
                            tool_version.as_deref(),
                            input,
                        )
                        .await?
                    {
                        let call_id = claim.call_id.clone();
                        let attempt_id = claim.attempt_id.clone();
                        let node_id = claim.node.id.clone();
                        let runtime = self.clone();
                        let handle = match self
                            .spawn_tracked(async move { runtime.invoke_workflow_node(claim).await })
                        {
                            Ok(handle) => handle,
                            Err(error) => {
                                self.finish_tool_attempt(&call_id, &attempt_id);
                                return Err(error);
                            }
                        };
                        inflight_nodes.insert(node_id.clone());
                        inflight.push(
                            async move {
                                let result = handle.await.unwrap_or_else(|_| {
                                    Err(Error::Internal("tool node task failed abnormally".into()))
                                });
                                (node_id, Some((call_id, attempt_id)), result)
                            }
                            .boxed(),
                        );
                    }
                }
                Action::Wait => return Ok(()),
                Action::Failed(reason) => {
                    let error = crate::ErrorBody {
                        code: crate::ErrorCode::WorkflowFailed,
                        message: reason,
                    };
                    tx.request_stop(
                        run_id,
                        &crate::StopIntent {
                            kind: crate::StopKind::Failed,
                            error: Some(error.clone()),
                            requested_at: crate::runtime::now(),
                        },
                    )
                    .await?;
                    tx.commit().await?;
                }
            }
        }
    }
}

impl crate::Runtime {
    /// A failed child task settles only its own node; persist the stop intent first, then wait for other in-flight nodes.
    async fn settle_failed_workflow_leaf(
        &self,
        run_id: &crate::RunId,
        node_id: &str,
        identity: Option<&(crate::CallId, String)>,
        result: Result<()>,
    ) -> Result<()> {
        use crate::runtime::decode;
        use sqlx::Row;
        let Err(failure) = result else {
            return Ok(());
        };
        let abort = failure.processor_abort_body();
        let mut tx = self.write_tx().await?;
        let nodes = tx.list_nodes(run_id).await?;
        let node = nodes
            .iter()
            .find(|node| node.id == node_id)
            .ok_or_else(|| Error::Conflict("failed node does not exist".into()))?;
        if node.status == crate::NodeStatus::Success {
            return Ok(());
        }
        if let Some((call_id, attempt_id)) = identity {
            let current: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE id=? AND node_instance_id=? AND status='started' AND current_attempt_id=?")
                .bind(call_id).bind(node_id).bind(attempt_id).fetch_one(tx.db()).await?;
            if current != 1 {
                return Ok(());
            }
        }
        let (stop_kind, error) = if let Some(error) = abort {
            (crate::StopKind::Tripwire, error)
        } else {
            (
                crate::StopKind::Failed,
                crate::ErrorBody {
                    code: crate::ErrorCode::WorkflowNodeError,
                    message: "workflow node execution failed abnormally".into(),
                },
            )
        };
        tx.request_stop(
            run_id,
            &crate::StopIntent {
                kind: stop_kind,
                error: Some(error.clone()),
                requested_at: crate::runtime::now(),
            },
        )
        .await?;
        let mut run = tx.get_run(run_id).await?;
        let calls = sqlx::query("SELECT id,tool_id,input,current_attempt_id FROM calls WHERE node_instance_id=? AND status='started'")
            .bind(node_id).fetch_all(tx.db()).await?;
        for call in &calls {
            let call_id: crate::CallId = call.get(0);
            let tool_id: String = call.get(1);
            let input: Value = decode(call.get(2))?;
            let attempt_id: Option<String> = call.get(3);
            sqlx::query("UPDATE calls SET status='unknown' WHERE id=? AND status='started'")
                .bind(&call_id)
                .execute(tx.db())
                .await?;
            if let Some(attempt_id) = attempt_id {
                sqlx::query("UPDATE tool_attempts SET status='unknown' WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(&call_id).bind(&attempt_id).execute(tx.db()).await?;
                self.finish_tool_attempt(&call_id, &attempt_id);
            }
            tx.append_event(
                &mut run,
                crate::EventKind::RuzaToolOutcomeUnknown,
                json!({"call_id":call_id,"tool_id":tool_id,"input":input}),
            )
            .await?;
        }
        if node.kind == crate::NodeKind::Agent {
            self.finish_tool(&format!("model:{node_id}"));
            sqlx::query("DELETE FROM agent_attempts WHERE node_instance_id=?")
                .bind(node_id)
                .execute(tx.db())
                .await?;
        }
        if !calls.is_empty() && node.status != crate::NodeStatus::OutcomeUnknown {
            tx.transition_node(
                node_id,
                node.revision,
                crate::NodeStatus::OutcomeUnknown,
                None,
                None,
            )
            .await?;
        } else if calls.is_empty()
            && !matches!(
                node.status,
                crate::NodeStatus::OutcomeUnknown
                    | crate::NodeStatus::Failed
                    | crate::NodeStatus::Canceled
            )
        {
            tx.transition_node(
                node_id,
                node.revision,
                crate::NodeStatus::Failed,
                None,
                Some(error),
            )
            .await?;
        }
        if !calls.is_empty() {
            run.status = crate::RunStatus::OutcomeUnknown;
            tx.append_event(
                &mut run,
                crate::EventKind::RuzaRunStatus,
                json!({"status":"outcome_unknown","output":null,"error":null}),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

struct ClaimedTool {
    run_id: crate::RunId,
    node: crate::NodeInstance,
    step_id: String,
    tool_id: String,
    input: Value,
    tool: crate::registry::Tool,
    call_id: crate::CallId,
    attempt_id: String,
    retry: super::RetryPolicy,
    attempt_no: u32,
    context: crate::ToolContext,
}

impl crate::Runtime {
    async fn prepare_workflow_node(
        &self,
        mut tx: crate::runtime::WriteTxn<'_>,
        run: &mut crate::Run,
        node: &crate::NodeInstance,
        definition: &WorkflowNode,
        tool_version: Option<&str>,
        input: Value,
    ) -> Result<Option<ClaimedTool>> {
        use crate::runtime::{IdKind, decode, encode, typed_id};
        use crate::{Approval, ApprovalStatus, NodeStatus, RunStatus};
        use sqlx::Row;
        let WorkflowNode::Tool { tool_id, retry, .. } = definition else {
            return Err(Error::Invalid(
                "nested workflow or agent is not yet wired into executor".into(),
            ));
        };
        let version =
            tool_version.ok_or_else(|| Error::Conflict("tool version binding not found".into()))?;
        let tool = self
            .inner
            .registry
            .tool_version(tool_id, version)
            .ok_or_else(|| Error::Conflict("tool definition does not exist".into()))?
            .clone();
        let invalid_context = if tool.definition.request_context_schema.is_some() {
            let request: crate::StartRun = decode(
                &sqlx::query_scalar::<_, String>("SELECT request FROM runs WHERE id=?")
                    .bind(&run.id)
                    .fetch_one(tx.db())
                    .await?,
            )?;
            tool.validate_request_context(&request.request_context)
                .is_err()
        } else {
            false
        };
        if invalid_context || tool.validate_input(&input).is_err() {
            let error = crate::ErrorBody {
                code: crate::ErrorCode::InvalidToolInput,
                message: if invalid_context {
                    "tool request context does not match definition"
                } else {
                    "tool input does not match definition"
                }
                .into(),
            };
            let call_id = crate::CallId::from(typed_id(IdKind::Call));
            sqlx::query("INSERT OR IGNORE INTO calls (id,run_id,step_index,tool_id,version,input,status,output,node_instance_id,turn_id,call_index) VALUES (?,?,0,?,?,?,'failed',NULL,?,0,0)")
                .bind(&call_id).bind(&run.id).bind(tool_id).bind(&tool.definition.version)
                .bind(encode(&input)?).bind(&node.id).execute(tx.db()).await?;
            let call_id: crate::CallId = sqlx::query_scalar(
                "SELECT id FROM calls WHERE node_instance_id=? AND turn_id=0 AND call_index=0",
            )
            .bind(&node.id)
            .fetch_one(tx.db())
            .await?;
            tx.transition_node(
                &node.id,
                node.revision,
                NodeStatus::Failed,
                None,
                Some(error.clone()),
            )
            .await?;
            tx.append_event(
                run,
                crate::EventKind::ToolResult,
                json!({"call_id":call_id,"output":null,"error":error}),
            )
            .await?;
            tx.request_stop(
                &run.id,
                &crate::StopIntent {
                    kind: crate::StopKind::Failed,
                    error: Some(error),
                    requested_at: crate::runtime::now(),
                },
            )
            .await?;
            tx.commit().await?;
            return Ok(None);
        }
        let existing =
            sqlx::query("SELECT id,status,version,input,next_retry_at FROM calls WHERE node_instance_id=? AND turn_id=0 AND call_index=0")
                .bind(&node.id)
                .fetch_optional(tx.db())
                .await?;
        let call_id = if let Some(row) = existing {
            let status: String = row.get(1);
            let version: String = row.get(2);
            let saved: Value = decode(row.get(3))?;
            if version != tool.definition.version || saved != input {
                return Err(Error::Conflict("tool version or input changed".into()));
            }
            if status != "approved" {
                return Ok(None);
            }
            if let Some(deadline) = row.get::<Option<String>, _>(4) {
                let deadline = chrono::DateTime::parse_from_rfc3339(&deadline)
                    .map_err(|_| Error::Conflict("invalid retry time".into()))?;
                let delay = deadline.signed_duration_since(chrono::Utc::now());
                if let Ok(delay) = delay.to_std() {
                    let wait = delay.min(std::time::Duration::from_millis(50));
                    drop(tx);
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {},
                        _ = self.inner.shutdown.cancelled() => {},
                    }
                    return Ok(None);
                }
            }
            row.get::<crate::CallId, _>(0)
        } else {
            let call_id = crate::CallId::from(typed_id(IdKind::Call));
            sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status,output,node_instance_id,turn_id,call_index) VALUES (?,?,0,?,?,?,?,NULL,?,0,0)")
                .bind(&call_id).bind(&run.id).bind(tool_id).bind(&tool.definition.version)
                .bind(encode(&input)?).bind(if tool.definition.require_approval {"pending"} else {"approved"})
                .bind(&node.id).execute(tx.db()).await?;
            tx.append_event(run, crate::EventKind::WorkflowStepStart, json!({"node_instance_id":node.id,"step_id":definition.id(),"name":tool_id,"input":input})).await?;
            if tool.definition.require_approval {
                let approval = Approval {
                    id: typed_id(IdKind::Approval),
                    run_id: run.id.clone(),
                    call_id: call_id.clone(),
                    tool_id: tool_id.clone(),
                    input: input.clone(),
                    definition_version: tool.definition.version.clone(),
                    status: ApprovalStatus::Pending,
                    reason: None,
                };
                sqlx::query("INSERT INTO approvals VALUES (?,?,?)")
                    .bind(&approval.id)
                    .bind(&run.id)
                    .bind(encode(&approval)?)
                    .execute(tx.db())
                    .await?;
                tx.transition_node(&node.id, node.revision, NodeStatus::Suspended, None, None)
                    .await?;
                let has_running = tx.list_nodes(&run.id).await?.iter().any(|item| {
                    item.status == NodeStatus::Running
                        && matches!(&item.kind, crate::NodeKind::Tool | crate::NodeKind::Agent)
                });
                run.status = if has_running {
                    RunStatus::Running
                } else {
                    RunStatus::Suspended
                };
                run.pending_approvals.push(approval.clone());
                tx.append_event(
                    run,
                    crate::EventKind::ToolCallApproval,
                    json!({"approval":approval}),
                )
                .await?;
                tx.commit().await?;
                return Ok(None);
            }
            call_id
        };
        if matches!(
            tool.execution,
            crate::registry::ToolExecution::WorkingMemoryUpdate { .. }
        ) {
            self.execute_memory_update(tx, run, node, definition.id(), &tool, &call_id)
                .await?;
            return Ok(None);
        }
        let attempt_id = typed_id(IdKind::Attempt);
        let changed = sqlx::query("UPDATE calls SET status='started',attempt_no=attempt_no+1,current_attempt_id=?,next_retry_at=NULL WHERE id=? AND status='approved'")
            .bind(&attempt_id).bind(&call_id)
            .execute(tx.db())
            .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict("call status changed".into()));
        }
        self.reserve_budget_in_tx(tx.db(), &run.id, 0, 1, 0, Some(0))
            .await?;
        sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) SELECT id,?,attempt_no,'started',NULL,NULL FROM calls WHERE id=?")
            .bind(&attempt_id).bind(&call_id).execute(tx.db()).await?;
        let attempt_no: i64 = sqlx::query_scalar("SELECT attempt_no FROM calls WHERE id=?")
            .bind(&call_id)
            .fetch_one(tx.db())
            .await?;
        let attempt_no = u32::try_from(attempt_no)
            .map_err(|_| Error::Conflict("invalid call attempt count".into()))?;
        let started = tx
            .transition_node(&node.id, node.revision, NodeStatus::Running, None, None)
            .await?;
        run.status = RunStatus::Running;
        tx.append_event(run, crate::EventKind::ToolCall, json!({"call_id":call_id,"node_instance_id":node.id,"step_id":definition.id(),"tool_id":tool_id,"input":input,"attempt":attempt_no,"attempt_id":attempt_id})).await?;
        let context = self
            .begin_tool_context(tx.db(), &run.id, &call_id, &attempt_id)
            .await?;
        if let Err(error) = tx.commit().await {
            self.finish_tool_attempt(&call_id, &attempt_id);
            return Err(error);
        }
        Ok(Some(ClaimedTool {
            run_id: run.id.clone(),
            node: started,
            step_id: definition.id().into(),
            tool_id: tool_id.clone(),
            input,
            tool,
            call_id,
            attempt_id,
            retry: retry.clone(),
            attempt_no,
            context,
        }))
    }

    /// Built-in memory changes and the call ledger complete in one transaction, leaving no unknown window for external effects.
    async fn execute_memory_update(
        &self,
        mut tx: crate::runtime::WriteTxn<'_>,
        run: &mut crate::Run,
        node: &crate::NodeInstance,
        step_id: &str,
        tool: &crate::registry::Tool,
        call_id: &crate::CallId,
    ) -> Result<()> {
        use crate::runtime::{IdKind, decode, encode, typed_id};
        use sqlx::Row;
        let row = sqlx::query(
            "SELECT run_id,node_instance_id,version,input,status,tool_id,attempt_no,current_attempt_id FROM calls WHERE id=?",
        )
        .bind(call_id)
        .fetch_one(tx.db())
        .await?;
        if row.get::<String, _>(0) != run.id
            || row.get::<Option<String>, _>(1).as_deref() != Some(node.id.as_str())
            || row.get::<String, _>(2) != tool.definition.version
            || row.get::<String, _>(4) != "approved"
            || row.get::<String, _>(5) != tool.definition.id
            || row.get::<i64, _>(6) != 0
            || row.get::<Option<String>, _>(7).is_some()
            || node.key.run_id != run.id
            || node.kind != crate::NodeKind::Tool
            || node.status != crate::NodeStatus::Pending
            || !matches!(
                run.status,
                crate::RunStatus::Waiting | crate::RunStatus::Running | crate::RunStatus::Suspended
            )
            || tx.get_stop(&run.id).await?.is_some()
        {
            return Err(Error::Conflict("invalid memory tool call status".into()));
        }
        let input: crate::memory::MemoryUpdateInput = decode(row.get(3))?;
        let thread_row = sqlx::query("SELECT data FROM threads WHERE id=?")
            .bind(&run.thread_id)
            .fetch_one(tx.db())
            .await?;
        let thread: crate::Thread = decode(thread_row.get(0))?;
        if thread.id != run.thread_id {
            return Err(Error::Conflict("thread identity does not match run".into()));
        }
        let crate::registry::ToolExecution::WorkingMemoryUpdate { target } = tool.execution else {
            return Err(Error::Conflict("invalid memory tool execution type".into()));
        };
        let scope = crate::memory::MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: match target {
                crate::memory::WorkingMemoryTarget::Thread => Some(thread.id.clone()),
                crate::memory::WorkingMemoryTarget::Resource => None,
            },
        };
        let result = crate::memory::update_for_run_in_tx(
            tx.db(),
            &run.id,
            Some(&thread),
            &scope,
            input.expected_revision,
            &input.content,
        )
        .await;
        let attempt_id = typed_id(IdKind::Attempt);
        let changed = sqlx::query("UPDATE calls SET attempt_no=attempt_no+1,current_attempt_id=?,status=? WHERE id=? AND status='approved'")
            .bind(&attempt_id).bind(if result.is_ok() { "completed" } else { "failed" }).bind(call_id)
            .execute(tx.db()).await?;
        if changed.rows_affected() != 1 {
            return Err(Error::Conflict("memory tool call status changed".into()));
        }
        let attempt_no: i64 = sqlx::query_scalar("SELECT attempt_no FROM calls WHERE id=?")
            .bind(call_id)
            .fetch_one(tx.db())
            .await?;
        match result {
            Ok(memory) => {
                let output = serde_json::to_value(memory)?;
                crate::schema::validate(&tool.definition.output_schema, &output)?;
                sqlx::query("UPDATE calls SET output=? WHERE id=?")
                    .bind(encode(&output)?)
                    .bind(call_id)
                    .execute(tx.db())
                    .await?;
                sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) VALUES (?,?,?,'completed',NULL,NULL)")
                    .bind(call_id).bind(&attempt_id).bind(attempt_no).execute(tx.db()).await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    crate::NodeStatus::Success,
                    Some(output.clone()),
                    None,
                )
                .await?;
                tx.append_event(run, crate::EventKind::ToolCall, json!({"call_id":call_id,"node_instance_id":node.id,"step_id":step_id,"tool_id":tool.definition.id,"input":input,"attempt":attempt_no,"attempt_id":attempt_id})).await?;
                tx.append_event(
                    run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":output,"error":null}),
                )
                .await?;
                tx.append_event(
                    run,
                    crate::EventKind::WorkflowStepResult,
                    json!({"node_instance_id":node.id,"step_id":step_id,"output":output}),
                )
                .await?;
                return tx.commit_tool_result().await;
            }
            Err(error @ (Error::Conflict(_) | Error::Invalid(_) | Error::NotFound(_))) => {
                let error = crate::ErrorBody {
                    code: crate::ErrorCode::MemoryUpdateFailed,
                    message: error.to_string(),
                };
                sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) VALUES (?,?,?,'failed',?,NULL)")
                    .bind(call_id).bind(&attempt_id).bind(attempt_no).bind(encode(&error)?).execute(tx.db()).await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    crate::NodeStatus::Failed,
                    None,
                    Some(error.clone()),
                )
                .await?;
                tx.append_event(
                    run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":null,"error":error}),
                )
                .await?;
                tx.request_stop(
                    &run.id,
                    &crate::StopIntent {
                        kind: crate::StopKind::Failed,
                        error: Some(error),
                        requested_at: crate::runtime::now(),
                    },
                )
                .await?;
            }
            Err(error) => return Err(error),
        }
        tx.commit().await
    }

    async fn invoke_workflow_node(&self, claim: ClaimedTool) -> Result<()> {
        use crate::runtime::encode;
        use crate::{NodeStatus, RunStatus};
        let ClaimedTool {
            run_id,
            node,
            step_id,
            tool_id,
            input,
            tool,
            call_id,
            attempt_id,
            retry,
            attempt_no,
            context,
        } = claim;
        if context.is_cancelled() {
            self.finish_tool_attempt(&call_id, &attempt_id);
            let mut tx = self.write_tx().await?;
            let mut run = tx.get_run(&run_id).await?;
            let changed = sqlx::query("UPDATE calls SET status='cancelled' WHERE id=? AND status='started' AND current_attempt_id=?")
                .bind(&call_id).bind(&attempt_id).execute(tx.db()).await?;
            if changed.rows_affected() == 1 {
                sqlx::query("UPDATE tool_attempts SET status='cancelled' WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(&call_id).bind(&attempt_id).execute(tx.db()).await?;
                tx.transition_node(&node.id, node.revision, NodeStatus::Canceled, None, None)
                    .await?;
                tx.append_event(&mut run, crate::EventKind::ToolResult, json!({"call_id":call_id,"output":null,"error":{"code":crate::ErrorCode::CanceledBeforeDispatch,"message":"tool was canceled before dispatch"}})).await?;
                tx.commit().await?;
            }
            return Ok(());
        }
        let state_access = context.workflow_state.clone();
        let future = tool.run(context, input.clone());
        let result = if let Some(timeout_ms) = retry.timeout_ms {
            match tokio::time::timeout(std::time::Duration::from_millis(timeout_ms), future).await {
                Ok(result) => result,
                Err(_) => Err(Error::Internal("tool timed out, outcome unknown".into())),
            }
        } else {
            future.await
        };
        self.finish_tool_attempt(&call_id, &attempt_id);
        let mut tx = self.write_tx().await?;
        let mut run = tx.get_run(&run_id).await?;
        let current: Option<String> = sqlx::query_scalar(
            "SELECT current_attempt_id FROM calls WHERE id=? AND status='started'",
        )
        .bind(&call_id)
        .fetch_optional(tx.db())
        .await?
        .flatten();
        if current.as_deref() != Some(attempt_id.as_str()) {
            return Ok(());
        }
        let mut completed = false;
        match result {
            Ok(output) => {
                let output_valid =
                    crate::schema::validate(&tool.definition.output_schema, &output).is_ok();
                let state_committed = if output_valid {
                    match &state_access {
                        Some(state) => state.commit(tx.db(), &run_id).await?,
                        None => true,
                    }
                } else {
                    false
                };
                if output_valid && !state_committed {
                    // The external effect result is known; a state conflict terminates orchestration and cannot fall back to started or let resolve skip state.
                    let error = crate::ErrorBody {
                        code: crate::ErrorCode::custom("workflow_state_conflict"),
                        message: "step effect completed, but business state CAS conflicted; workflow terminated, automatic rerun is forbidden"
                            .into(),
                    };
                    sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=?")
                        .bind(encode(&output)?)
                        .bind(&call_id)
                        .execute(tx.db())
                        .await?;
                    sqlx::query("UPDATE tool_attempts SET status='completed' WHERE call_id=? AND attempt_id=? AND status='started'")
                        .bind(&call_id).bind(&attempt_id).execute(tx.db()).await?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        NodeStatus::Failed,
                        Some(output.clone()),
                        Some(error.clone()),
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::ToolResult,
                        json!({"call_id":call_id,"output":output,"error":null}),
                    )
                    .await?;
                    tx.append_event(&mut run, crate::EventKind::WorkflowStepResult, json!({"node_instance_id":node.id,"step_id":step_id,"output":output,"error":error})).await?;
                    tx.request_stop(
                        &run_id,
                        &crate::StopIntent {
                            kind: crate::StopKind::Failed,
                            error: Some(error),
                            requested_at: crate::runtime::now(),
                        },
                    )
                    .await?;
                    return tx.commit_tool_result().await;
                }
                if !output_valid {
                    sqlx::query("UPDATE calls SET status='unknown' WHERE id=?")
                        .bind(&call_id)
                        .execute(tx.db())
                        .await?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        NodeStatus::OutcomeUnknown,
                        None,
                        None,
                    )
                    .await?;
                    run.status = RunStatus::OutcomeUnknown;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::RuzaToolOutcomeUnknown,
                        json!({"call_id":call_id,"tool_id":tool_id,"input":input}),
                    )
                    .await?;
                } else {
                    sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=?")
                        .bind(encode(&output)?)
                        .bind(&call_id)
                        .execute(tx.db())
                        .await?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        NodeStatus::Success,
                        Some(output.clone()),
                        None,
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::ToolResult,
                        json!({"call_id":call_id,"output":output,"error":null}),
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::WorkflowStepResult,
                        json!({"node_instance_id":node.id,"step_id":step_id,"output":output}),
                    )
                    .await?;
                    completed = true;
                }
            }
            Err(Error::KnownToolFailure {
                code,
                message,
                retryable,
            }) => {
                let error = crate::ErrorBody { code, message };
                let retry_at = if retryable && attempt_no < retry.max_attempts {
                    let millis = i64::try_from(retry.backoff_for_attempt(attempt_no))
                        .map_err(|_| Error::Invalid("retry interval out of range".into()))?;
                    let delta = chrono::TimeDelta::try_milliseconds(millis)
                        .ok_or_else(|| Error::Invalid("retry interval out of range".into()))?;
                    Some(
                        chrono::Utc::now()
                            .checked_add_signed(delta)
                            .ok_or_else(|| Error::Invalid("retry time out of range".into()))?
                            .to_rfc3339(),
                    )
                } else {
                    None
                };
                sqlx::query("UPDATE tool_attempts SET status='failed',error=?,next_retry_at=? WHERE call_id=? AND attempt_id=? AND status='started'")
                    .bind(encode(&error)?).bind(&retry_at).bind(&call_id).bind(&attempt_id).execute(tx.db()).await?;
                if let Some(deadline) = retry_at {
                    sqlx::query("UPDATE calls SET status='approved',next_retry_at=? WHERE id=?")
                        .bind(&deadline)
                        .bind(&call_id)
                        .execute(tx.db())
                        .await?;
                    tx.transition_node(&node.id, node.revision, NodeStatus::Pending, None, None)
                        .await?;
                    tx.append_event(&mut run, crate::EventKind::ToolError, json!({"call_id":call_id,"attempt":attempt_no,"error":error,"next_retry_at":deadline})).await?;
                } else {
                    sqlx::query("UPDATE calls SET status='failed' WHERE id=?")
                        .bind(&call_id)
                        .execute(tx.db())
                        .await?;
                    tx.transition_node(
                        &node.id,
                        node.revision,
                        NodeStatus::Failed,
                        None,
                        Some(error.clone()),
                    )
                    .await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::ToolResult,
                        json!({"call_id":call_id,"output":null,"error":error}),
                    )
                    .await?;
                    tx.request_stop(
                        &run_id,
                        &crate::StopIntent {
                            kind: crate::StopKind::Failed,
                            error: Some(error),
                            requested_at: crate::runtime::now(),
                        },
                    )
                    .await?;
                }
                tx.commit().await?;
                return Ok(());
            }
            Err(_) => {
                sqlx::query("UPDATE calls SET status='unknown' WHERE id=?")
                    .bind(&call_id)
                    .execute(tx.db())
                    .await?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    NodeStatus::OutcomeUnknown,
                    None,
                    None,
                )
                .await?;
                run.status = RunStatus::OutcomeUnknown;
                tx.append_event(
                    &mut run,
                    crate::EventKind::RuzaToolOutcomeUnknown,
                    json!({"call_id":call_id,"tool_id":tool_id,"input":input}),
                )
                .await?;
            }
        }
        sqlx::query("UPDATE tool_attempts SET status=? WHERE call_id=? AND attempt_id=? AND status='started'")
            .bind(if completed { "completed" } else { "unknown" }).bind(&call_id).bind(&attempt_id).execute(tx.db()).await?;
        if completed {
            tx.commit_tool_result().await?;
        } else {
            tx.commit().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(id: &str) -> WorkflowNode {
        WorkflowNode::Tool {
            id: id.into(),
            tool_id: id.into(),
            retry: Default::default(),
        }
    }

    fn checkpoint(input: Value, status: crate::NodeStatus, output: Option<Value>) -> Checkpoint {
        Checkpoint {
            input,
            status,
            output,
        }
    }

    fn delegate(id: &str) -> WorkflowNode {
        WorkflowNode::delegate(
            id,
            crate::delegation::DelegateBinding {
                alias: "child".into(),
                address: crate::delegation::AgentAddress::Local {
                    agent: crate::DefinitionRef {
                        kind: crate::DefinitionKind::Agent,
                        id: "child".into(),
                        version: "1".into(),
                    },
                },
                definition_hash: "a".repeat(64),
                max_steps: 3,
            },
        )
    }

    #[test]
    fn delegate_waiting_does_not_redispatch_and_success_reuses_output() {
        let root = delegate("delegate");
        let path = Path {
            nodes: vec!["delegate".into()],
            iterations: vec![],
        };
        let registry = crate::Registry::new();
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        let plan = |status, output| {
            next(
                &root,
                &registry,
                &Default::default(),
                &reference,
                json!("task"),
                &HashMap::from([(path.clone(), checkpoint(json!("task"), status, output))]),
            )
            .unwrap()
        };
        for status in [
            crate::NodeStatus::Waiting,
            crate::NodeStatus::Running,
            crate::NodeStatus::Suspended,
            crate::NodeStatus::OutcomeUnknown,
        ] {
            assert!(matches!(&plan(status, None)[..], [Action::Wait]));
        }
        assert!(matches!(
            &plan(crate::NodeStatus::Success, Some(json!(null)))[..],
            [Action::Complete { path, output }] if path.nodes.is_empty() && output.is_null()
        ));
        assert!(matches!(
            &plan(crate::NodeStatus::Pending, None)[..],
            [Action::Execute {
                node: WorkflowNode::Delegate { .. },
                tool_version: None,
                ..
            }]
        ));
    }

    #[test]
    fn foreach_delegate_uses_durable_iteration_identity() {
        let root = WorkflowNode::for_each("each", delegate("child"), 2);
        let registry = crate::Registry::new();
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        let path = Path {
            nodes: vec!["each".into()],
            iterations: vec![],
        };
        let mut state = HashMap::from([(
            path,
            checkpoint(json!(["same", "same"]), crate::NodeStatus::Pending, None),
        )]);
        for iteration in 0..2 {
            state.insert(
                Path {
                    nodes: vec!["each".into(), "child".into()],
                    iterations: vec![iteration],
                },
                checkpoint(json!("same"), crate::NodeStatus::Pending, None),
            );
        }
        let actions = next(
            &root,
            &registry,
            &Default::default(),
            &reference,
            json!(["same", "same"]),
            &state,
        )
        .unwrap();
        let paths: Vec<_> = actions
            .into_iter()
            .map(|action| match action {
                Action::Execute { path, .. } => path,
                _ => panic!("each item should be delegated independently"),
            })
            .collect();
        assert_eq!(paths[0].nodes, paths[1].nodes);
        assert_eq!(paths[0].iterations, vec![0]);
        assert_eq!(paths[1].iterations, vec![1]);
    }

    #[test]
    fn saved_branch_decision_is_reused() {
        let root = WorkflowNode::Branch {
            id: "root".into(),
            predicate: Box::new(tool("predicate")),
            on_true: Box::new(tool("yes")),
            on_false: Box::new(tool("no")),
        };
        let mut state = HashMap::new();
        let root_path = Path {
            nodes: vec!["root".into()],
            iterations: vec![],
        };
        state.insert(
            root_path.clone(),
            checkpoint(json!(1), crate::NodeStatus::Pending, None),
        );
        state.insert(
            child(&root_path, &tool("predicate")),
            checkpoint(json!(1), crate::NodeStatus::Success, Some(json!(true))),
        );
        state.insert(
            child(&root_path, &tool("no")),
            checkpoint(json!(1), crate::NodeStatus::Skipped, None),
        );
        match next(
            &root,
            &crate::Registry::new(),
            &Default::default(),
            &crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: "test".into(),
                version: "1".into(),
            },
            json!(1),
            &state,
        )
        .unwrap()
        .remove(0)
        {
            Action::Ensure { path, .. } => assert_eq!(path.nodes, vec!["root", "yes"]),
            _ => panic!("should enter the selected branch"),
        }
    }

    #[test]
    fn branch_skips_only_unselected_root_and_preserves_output() {
        let root = WorkflowNode::Branch {
            id: "root".into(),
            predicate: Box::new(tool("predicate")),
            on_true: Box::new(tool("yes")),
            on_false: Box::new(WorkflowNode::Sequence {
                id: "no".into(),
                steps: vec![tool("never")],
            }),
        };
        let root_path = Path {
            nodes: vec!["root".into()],
            iterations: vec![],
        };
        let mut state = HashMap::from([
            (
                root_path.clone(),
                checkpoint(json!(1), crate::NodeStatus::Pending, None),
            ),
            (
                child(&root_path, &tool("predicate")),
                checkpoint(json!(1), crate::NodeStatus::Success, Some(json!(true))),
            ),
            (
                child(&root_path, &tool("yes")),
                checkpoint(json!(1), crate::NodeStatus::Success, Some(json!(42))),
            ),
        ]);
        let registry = crate::Registry::new();
        let definition_ref = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "test".into(),
            version: "1".into(),
        };
        let actions = next(
            &root,
            &registry,
            &Default::default(),
            &definition_ref,
            json!(1),
            &state,
        )
        .unwrap();
        assert_eq!(actions.len(), 1);
        let Action::Skip { path, input, node } = &actions[0] else {
            panic!("should skip unselected branch root");
        };
        assert_eq!(path.nodes, vec!["root", "no"]);
        assert_eq!(node.id(), "no");
        assert_eq!(*input, json!(1));
        state.insert(
            path.clone(),
            checkpoint(input.clone(), crate::NodeStatus::Skipped, None),
        );
        let actions = next(
            &root,
            &registry,
            &Default::default(),
            &definition_ref,
            json!(1),
            &state,
        )
        .unwrap();
        assert!(
            matches!(&actions[..], [Action::Complete { path, output }] if path == &root_path && output == &json!(42))
        );
        assert_eq!(state.len(), 4);
    }

    #[test]
    fn durable_waiting_checkpoint_does_not_create_another_ticket() {
        let root = WorkflowNode::sleep_until("timer", "2099-01-01T00:00:00Z");
        let path = Path {
            nodes: vec!["timer".into()],
            iterations: vec![],
        };
        let registry = crate::Registry::new();
        let definition_ref = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "test".into(),
            version: "1".into(),
        };
        for status in [
            crate::NodeStatus::Waiting,
            crate::NodeStatus::Suspended,
            crate::NodeStatus::OutcomeUnknown,
        ] {
            let state = HashMap::from([(path.clone(), checkpoint(json!(1), status, None))]);
            let actions = next(
                &root,
                &registry,
                &Default::default(),
                &definition_ref,
                json!(1),
                &state,
            )
            .unwrap();
            assert!(matches!(&actions[..], [Action::Wait]));
        }
    }

    #[test]
    fn loop_iteration_identity_is_stable() {
        let root = WorkflowNode::DoUntil {
            id: "root".into(),
            body: Box::new(tool("body")),
            condition: Box::new(tool("until")),
            max_iterations: 2,
        };
        let mut state = HashMap::new();
        let root_path = Path {
            nodes: vec!["root".into()],
            iterations: vec![],
        };
        state.insert(
            root_path.clone(),
            checkpoint(json!(0), crate::NodeStatus::Pending, None),
        );
        let mut first = root_path.clone();
        first.iterations.push(0);
        state.insert(
            child(&first, &tool("body")),
            checkpoint(json!(0), crate::NodeStatus::Success, Some(json!(1))),
        );
        state.insert(
            child(&first, &tool("until")),
            checkpoint(json!(1), crate::NodeStatus::Success, Some(json!(false))),
        );
        match next(
            &root,
            &crate::Registry::new(),
            &Default::default(),
            &crate::DefinitionRef {
                kind: crate::DefinitionKind::Workflow,
                id: "test".into(),
                version: "1".into(),
            },
            json!(0),
            &state,
        )
        .unwrap()
        .remove(0)
        {
            Action::Ensure { path, input, .. } => {
                assert_eq!(path.iterations, vec![1]);
                assert_eq!(input, json!(1));
            }
            _ => panic!("should continue from the next iteration"),
        }
    }
    #[test]
    fn loops_execute_body_first_and_reuse_each_condition_checkpoint() {
        let registry = crate::Registry::new();
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "test".into(),
            version: "1".into(),
        };
        let root_path = Path {
            nodes: vec!["loop".into()],
            iterations: vec![],
        };
        for is_until in [true, false] {
            for decision in [true, false] {
                let root = if is_until {
                    WorkflowNode::dountil("loop", tool("body"), tool("condition"), 2)
                } else {
                    WorkflowNode::dowhile("loop", tool("body"), tool("condition"), 2)
                };
                let mut state = HashMap::from([(
                    root_path.clone(),
                    checkpoint(json!(0), crate::NodeStatus::Pending, None),
                )]);
                let plan = |state: &HashMap<Path, Checkpoint>| {
                    next(
                        &root,
                        &registry,
                        &Default::default(),
                        &reference,
                        json!(0),
                        state,
                    )
                    .unwrap()
                };
                assert!(
                    matches!(&plan(&state)[..], [Action::Ensure { path, input, .. }]
                    if path.nodes == vec!["loop", "body"] && path.iterations == vec![0] && input == &json!(0))
                );
                let mut first = root_path.clone();
                first.iterations.push(0);
                state.insert(
                    child(&first, &tool("body")),
                    checkpoint(json!(0), crate::NodeStatus::Success, Some(json!(1))),
                );
                assert!(
                    matches!(&plan(&state)[..], [Action::Ensure { path, input, .. }]
                    if path.nodes == vec!["loop", "condition"] && path.iterations == vec![0] && input == &json!(1))
                );
                state.insert(
                    child(&first, &tool("condition")),
                    checkpoint(json!(1), crate::NodeStatus::Success, Some(json!(decision))),
                );
                if decision == is_until {
                    assert!(
                        matches!(&plan(&state)[..], [Action::Complete { path, output }]
                        if path == &root_path && output == &json!(1))
                    );
                } else {
                    // Recovery goes straight to the next iteration; committed conditions are not evaluated again.
                    assert!(
                        matches!(&plan(&state)[..], [Action::Ensure { path, input, .. }]
                        if path.nodes == vec!["loop", "body"] && path.iterations == vec![1] && input == &json!(1))
                    );
                    let mut second = root_path.clone();
                    second.iterations.push(1);
                    state.insert(
                        child(&second, &tool("body")),
                        checkpoint(json!(1), crate::NodeStatus::Success, Some(json!(2))),
                    );
                    state.insert(
                        child(&second, &tool("condition")),
                        checkpoint(json!(2), crate::NodeStatus::Success, Some(json!(decision))),
                    );
                    assert!(
                        matches!(&plan(&state)[..], [Action::Failed(reason)] if reason == "loop iteration limit reached")
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn cancelled_before_first_poll_settles_claim_without_dispatch() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<i64, i64, _>("tool", "1", false, move |_, value| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(value)
            })
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                WorkflowNode::tool("step", "tool"),
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("claim.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let now = crate::runtime::now();
        let mut run = crate::Run {
            id: "claim-run".into(),
            thread_id: thread.id.clone(),
            target: crate::Target {
                kind: crate::TargetKind::Workflow,
                id: "flow".into(),
                version: Some("1".into()),
            },
            status: crate::RunStatus::Running,
            last_seq: 0,
            input: json!(1),
            output: None,
            error: None,
            finish_reason: None,
            suspended: vec![],
            suspend_payload: None,
            pending_approvals: vec![],
            unknown_calls: vec![],
            created_at: now.clone(),
            updated_at: now,
        };
        let request =
            crate::StartRun::new("claim-request", &thread.id, run.target.clone(), json!(1));
        sqlx::query("INSERT INTO runs (id,request_id,request,thread_id,data) VALUES (?,?,?,?,?)")
            .bind(&run.id)
            .bind("claim-request")
            .bind(crate::runtime::encode(&request).unwrap())
            .bind(&thread.id)
            .bind(crate::runtime::encode(&run).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        let snapshot = runtime
            .workflow_definition_snapshot("flow", "1")
            .await
            .unwrap();
        sqlx::query("INSERT INTO definitions VALUES (?,?)")
            .bind(&run.id)
            .bind(crate::runtime::encode(&snapshot).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        let key = crate::NodeKey {
            run_id: run.id.clone(),
            node_path: vec!["step".into()],
            iteration_path: vec![],
        };
        let mut tx = runtime.write_tx().await.unwrap();
        let node = tx
            .ensure_node(&key, crate::NodeKind::Tool, &json!(1))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let tx = runtime.write_tx().await.unwrap();
        let definition = WorkflowNode::tool("step", "tool");
        let claim = runtime
            .prepare_workflow_node(tx, &mut run, &node, &definition, Some("1"), json!(1))
            .await
            .unwrap()
            .unwrap();
        let call_id = claim.call_id.clone();
        runtime.cancel_tool(&call_id);
        runtime.invoke_workflow_node(claim).await.unwrap();
        let status: String = sqlx::query_scalar("SELECT status FROM calls WHERE id=?")
            .bind(&call_id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(status, "cancelled");
        assert_eq!(
            runtime.list_nodes(&run.id).await.unwrap()[0].status,
            crate::NodeStatus::Canceled
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }

    #[test]
    fn map_fields_and_defaults_project_objects_and_preserve_explicit_null() {
        let registry = crate::Registry::new();
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        fn eval_map<'a>(
            root: &'a WorkflowNode,
            registry: &'a crate::Registry,
            reference: &'a crate::DefinitionRef,
            input: Value,
        ) -> Vec<Action<'a>> {
            let path = Path {
                nodes: vec![root.id().into()],
                iterations: vec![],
            };
            let checkpoints = HashMap::from([(
                path.clone(),
                checkpoint(input.clone(), crate::NodeStatus::Pending, None),
            )]);
            next(
                root,
                registry,
                &Default::default(),
                reference,
                input,
                &checkpoints,
            )
            .unwrap()
        }

        let single_default = WorkflowNode::map_default("m", "/missing", json!("fallback"));
        assert!(matches!(
            &eval_map(&single_default, &registry, &reference, json!({}))[..],
            [Action::Complete { output, .. }] if output == &json!("fallback")
        ));
        assert!(matches!(
            &eval_map(&single_default, &registry, &reference, json!({"missing": null}))[..],
            [Action::Complete { output, .. }] if output.is_null()
        ));

        let multi = WorkflowNode::map_fields("m", [("user", "/meta/user"), ("count", "/n")]);
        assert!(matches!(
            &eval_map(&multi, &registry, &reference, json!({"meta": {"user": "alice"}, "n": 3}))[..],
            [Action::Complete { output, .. }] if output == &json!({"user": "alice", "count": 3})
        ));
        assert!(matches!(
            &eval_map(
                &multi,
                &registry,
                &reference,
                json!({"meta": {"user": "alice"}})
            )[..],
            [Action::Failed(_)]
        ));

        let multi_default = WorkflowNode::map_fields_with_default(
            "m",
            [("user", "/meta/user"), ("count", "/n")],
            json!(0),
        );
        assert!(matches!(
            &eval_map(&multi_default, &registry, &reference, json!({"meta": {"user": null}}))[..],
            [Action::Complete { output, .. }] if output == &json!({"user": null, "count": 0})
        ));
    }

    #[test]
    fn branch_without_false_arm_passes_input_through_when_condition_is_false() {
        let root = WorkflowNode::branch("check", tool("cond"), tool("yes"), None);
        let root_path = Path {
            nodes: vec!["check".into()],
            iterations: vec![],
        };
        let mut state = HashMap::from([
            (
                root_path.clone(),
                checkpoint(json!({"keep": 7}), crate::NodeStatus::Pending, None),
            ),
            (
                Path {
                    nodes: vec!["check".into(), "cond".into()],
                    iterations: vec![],
                },
                checkpoint(
                    json!({"keep": 7}),
                    crate::NodeStatus::Success,
                    Some(json!(false)),
                ),
            ),
            (
                Path {
                    nodes: vec!["check".into(), "yes".into()],
                    iterations: vec![],
                },
                checkpoint(json!({"keep": 7}), crate::NodeStatus::Skipped, None),
            ),
            (
                Path {
                    nodes: vec!["check".into(), "check_else".into()],
                    iterations: vec![],
                },
                checkpoint(json!({"keep": 7}), crate::NodeStatus::Pending, None),
            ),
        ]);
        let registry = crate::Registry::new();
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        let step = next(
            &root,
            &registry,
            &Default::default(),
            &reference,
            json!({"keep": 7}),
            &state,
        )
        .unwrap();
        assert!(matches!(
            &step[..],
            [Action::Complete { path, output }]
            if path.nodes == vec!["check", "check_else"] && output == &json!({"keep": 7})
        ));
        state.insert(
            Path {
                nodes: vec!["check".into(), "check_else".into()],
                iterations: vec![],
            },
            checkpoint(
                json!({"keep": 7}),
                crate::NodeStatus::Success,
                Some(json!({"keep": 7})),
            ),
        );
        let done = next(
            &root,
            &registry,
            &Default::default(),
            &reference,
            json!({"keep": 7}),
            &state,
        )
        .unwrap();
        assert!(matches!(
            &done[..],
            [Action::Complete { path, output }]
            if path == &root_path && output == &json!({"keep": 7})
        ));
    }

    #[test]
    fn delegate_suspended_releases_parallel_slot() {
        let make_delegate = |status: crate::NodeStatus| crate::NodeInstance {
            id: "node-1".into(),
            key: crate::NodeKey {
                run_id: "run".into(),
                node_path: vec!["root".into(), "child".into()],
                iteration_path: vec![],
            },
            kind: crate::NodeKind::Delegate,
            status,
            revision: 1,
            input: json!("task"),
            output: None,
            error: None,
            created_at: "2026-11-17T00:00:00Z".into(),
            updated_at: "2026-11-17T00:00:00Z".into(),
        };
        let active_agents = HashSet::new();
        assert!(!occupies_parallel_slot(
            &make_delegate(crate::NodeStatus::Suspended),
            &active_agents
        ));
        for occupied in [
            crate::NodeStatus::Running,
            crate::NodeStatus::Waiting,
            crate::NodeStatus::OutcomeUnknown,
        ] {
            assert!(occupies_parallel_slot(
                &make_delegate(occupied),
                &active_agents
            ));
        }
    }

    #[tokio::test]
    async fn stateful_workflow_resolves_stateless_unknown_tool_and_runs_with_sync_state() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_async_tool::<i64, i64, _, _>("external", "1", false, |_, _| async move {
                Err(Error::Internal("connection dropped after request".into()))
            })
            .unwrap();
        let accumulate = crate::TypedStep::<i64, i64>::with_sync_state::<i64, _>(
            "accumulate",
            "1",
            |mut context, input| {
                let updated = context.state().value + input;
                context.set_state(context.state().revision, updated)?;
                Ok(updated)
            },
        )
        .unwrap();
        registry.register_step(&accumulate).unwrap();
        registry
            .register_workflow(
                crate::Workflow::new(
                    "stateful-mix",
                    "1",
                    WorkflowNode::sequence(
                        "root",
                        vec![
                            WorkflowNode::tool("ext", "external"),
                            accumulate.node("acc"),
                        ],
                    ),
                )
                .with_state(10_i64)
                .unwrap(),
            )
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("mix.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "mix-run",
                thread.id,
                crate::Target::new(crate::TargetKind::Workflow, "stateful-mix"),
                json!(5),
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while runtime.get_run(&run.id).await.unwrap().status != crate::RunStatus::OutcomeUnknown
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let call_id: crate::CallId =
            sqlx::query_scalar("SELECT id FROM calls WHERE run_id=? AND status='unknown'")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        runtime
            .resolve(
                &run.id,
                &call_id,
                crate::Resolution::Completed { output: json!(5) },
            )
            .await
            .unwrap();
        let finished = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if current.status == crate::RunStatus::Success {
                    return current;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(finished.output, Some(json!(15)));
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }

    #[tokio::test]
    async fn foreach_approval_caps_pending_batch_and_throttles_inflight_execution() {
        use std::{
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
            time::Duration,
        };
        let dir = tempfile::tempdir().unwrap();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let running = active.clone();
        let maximum = peak.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_async_tool::<i64, i64, _, _>("approve", "1", true, move |_, value| {
                let running = running.clone();
                let maximum = maximum.clone();
                async move {
                    let current = running.fetch_add(1, Ordering::SeqCst) + 1;
                    maximum.fetch_max(current, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(value * 2)
                }
            })
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "bounded-foreach",
                "1",
                WorkflowNode::for_each("each", WorkflowNode::tool("item", "approve"), 2),
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("foreach.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let items: Vec<i64> = (1..=70).collect();
        let run = runtime
            .start(crate::StartRun::new(
                "bounded-foreach",
                thread.id,
                crate::Target::new(crate::TargetKind::Workflow, "bounded-foreach"),
                json!(items),
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if current.status == crate::RunStatus::Suspended
                    && current.pending_approvals.len() == 64
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            runtime
                .get_run(&run.id)
                .await
                .unwrap()
                .pending_approvals
                .len(),
            64
        );
        let completed = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                assert!(current.pending_approvals.len() <= 64);
                if current.status == crate::RunStatus::Success {
                    return current;
                }
                for approval in current.pending_approvals {
                    runtime
                        .approve_tool_call(&run.id, &approval.call_id)
                        .await
                        .unwrap();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let expected: Vec<i64> = (1..=70).map(|value| value * 2).collect();
        assert_eq!(completed.output, Some(json!(expected)));
        assert!(peak.load(Ordering::SeqCst) <= 2);
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }

    #[tokio::test]
    async fn exponential_backoff_clamps_retry_delay_across_attempts() {
        use std::{
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
            time::Duration,
        };
        let dir = tempfile::tempdir().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<i64, i64, _>("flaky", "1", false, move |_, value| {
                if seen.fetch_add(1, Ordering::SeqCst) < 2 {
                    Err(Error::KnownToolFailure {
                        code: crate::ErrorCode::custom("transient"),
                        message: "transient".into(),
                        retryable: true,
                    })
                } else {
                    Ok(value + 1)
                }
            })
            .unwrap();
        let policy = super::super::RetryPolicy::new(3, 5).with_exponential_backoff(2.0, Some(8));
        registry
            .register_workflow(crate::Workflow::new(
                "backoff-flow",
                "1",
                WorkflowNode::tool("step", "flaky").with_retry(policy),
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("backoff.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "backoff-run",
                thread.id,
                crate::Target::new(crate::TargetKind::Workflow, "backoff-flow"),
                json!(41),
            ))
            .await
            .unwrap();
        let completed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if current.status == crate::RunStatus::Success {
                    return current;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(completed.output, Some(json!(42)));
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}
