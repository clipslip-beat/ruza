//! Parent-node reconciliation; network interruptions never alter child execution facts.
use super::{store, *};
use crate::runtime::{WriteTxn, decode};
use crate::{Error, NodeInstance, NodeStatus, Result, Run, RunStatus, Runtime};
use serde_json::json;
use sqlx::Row;
use std::sync::{Arc, Weak};

impl Runtime {
    pub async fn set_delegation_transport(
        &self,
        transport: Arc<dyn DelegationTransport>,
    ) -> Result<()> {
        self.bind_delegation_identity(&transport.local_peer())
            .await?;
        *self.inner.delegation_transport.write().unwrap() = Some(transport);
        self.wake();
        Ok(())
    }

    pub async fn child_invocations(
        &self,
        parent_run_id: &crate::RunId,
    ) -> Result<Vec<ChildInvocation>> {
        let rows =
            sqlx::query("SELECT data,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,id FROM child_invocations WHERE parent_run_id=? ORDER BY rowid")
                .bind(parent_run_id)
                .fetch_all(&self.inner.pool)
                .await?;
        rows.iter().map(store::decode_child_row).collect()
    }

    pub async fn child_invocation(&self, id: &str) -> Result<ChildInvocation> {
        store::child(&mut *self.inner.pool.acquire().await?, id).await
    }

    /// Cursor is scoped to the current parent run; filter pending items before applying the return limit.
    pub async fn list_child_invocations(
        &self,
        run_id: &crate::RunId,
        limit: u32,
        after_cursor: Option<&str>,
        pending_only: bool,
    ) -> Result<ChildInvocationPage> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid(
                "child call pagination limit must be between 1 and 100".into(),
            ));
        }
        self.get_run(run_id).await?;
        let after = if let Some(cursor) = after_cursor {
            sqlx::query_scalar::<_, i64>(
                "SELECT rowid FROM child_invocations WHERE id=? AND parent_run_id=?",
            )
            .bind(cursor)
            .bind(run_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| {
                Error::Invalid("child call pagination cursor does not belong to current run".into())
            })?
        } else {
            0
        };
        let rows = sqlx::query("SELECT data,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,id FROM child_invocations WHERE parent_run_id=? AND rowid>? AND (?=0 OR applied=0) ORDER BY rowid LIMIT ?")
            .bind(run_id).bind(after).bind(pending_only).bind(i64::from(limit)+1)
            .fetch_all(&self.inner.pool).await?;
        let has_more = rows.len() > limit as usize;
        let children: Vec<ChildInvocation> = rows
            .iter()
            .take(limit as usize)
            .map(store::decode_child_row)
            .collect::<Result<_>>()?;
        let next_cursor = has_more.then(|| children.last().expect("non-empty page").id.clone());
        Ok(ChildInvocationPage {
            children: children.into_iter().map(Into::into).collect(),
            next_cursor,
            has_more,
        })
    }

    /// Persists the stop intent; returning does not mean the remote side has already stopped.
    pub async fn cancel_child(&self, id: &str) -> Result<ChildInvocation> {
        let mut tx = self.write_tx().await?;
        let mut child = store::child(tx.db(), id).await?;
        if !child.applied {
            child.cancel_requested = true;
            store::save_child(tx.db(), &child).await?;
        }
        tx.commit().await?;
        Ok(child)
    }

    pub async fn decide_child_approval(
        &self,
        id: &str,
        command_id: String,
        approval_id: String,
        approved: bool,
        reason: Option<String>,
    ) -> Result<ChildInvocation> {
        let child = self.child_control_admission(id, &command_id, false).await?;
        let response = self
            .child_rpc(
                &child,
                DelegationRequest::DecideApproval {
                    key: child.request.key.clone(),
                    command_id,
                    approval_id,
                    approved,
                    reason,
                },
            )
            .await?;
        self.apply_child_response(id, response, child.cursor)
            .await?;
        self.child_invocation(id).await
    }

    pub async fn resolve_child_unknown(
        &self,
        id: &str,
        command_id: String,
        call_id: crate::CallId,
        resolution: crate::Resolution,
    ) -> Result<ChildInvocation> {
        let child = self.child_control_admission(id, &command_id, true).await?;
        let response = self
            .child_rpc(
                &child,
                DelegationRequest::ResolveUnknown {
                    key: child.request.key.clone(),
                    command_id,
                    call_id,
                    resolution,
                },
            )
            .await?;
        self.apply_child_response(id, response, child.cursor)
            .await?;
        self.child_invocation(id).await
    }

    async fn child_control_admission(
        &self,
        id: &str,
        command_id: &str,
        resolving: bool,
    ) -> Result<ChildInvocation> {
        if command_id.is_empty() || command_id.len() > 256 || command_id.starts_with("cancel:") {
            return Err(Error::Invalid(
                "control command ID is invalid or uses internal cancellation namespace".into(),
            ));
        }
        let mut tx = self.write_tx().await?;
        let child = store::child(tx.db(), id).await?;
        let run = tx.get_run(&child.parent_run_id).await?;
        let stopping = child.cancel_requested
            || tx.get_stop(&run.id).await?.is_some()
            || super::service::terminal(&run.status);
        if child.history_lost
            || child.applied
            || (!resolving && (stopping || run.status == RunStatus::OutcomeUnknown))
            || (resolving && stopping && !child.cancel_acknowledged)
        {
            return Err(Error::Conflict(
                "current state of parent or child run does not allow this control operation".into(),
            ));
        }
        tx.commit().await?;
        Ok(child)
    }

    pub(crate) async fn prepare_child_in_tx(
        &self,
        tx: &mut WriteTxn<'_>,
        run: &mut Run,
        node: &NodeInstance,
        binding: &DelegateBinding,
        input: &str,
    ) -> Result<ChildInvocation> {
        binding.validate()?;
        if input.len() > 16 * 1024 {
            return Err(Error::Invalid("delegation input exceeds 16 KiB".into()));
        }
        let existing = sqlx::query(
            "SELECT data,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,id FROM child_invocations WHERE parent_node_id=? AND origin_kind='workflow'",
        )
        .bind(&node.id)
        .fetch_optional(tx.db())
        .await?;
        if let Some(row) = existing {
            let child = store::decode_child_row(&row)?;
            if child.origin != ChildOrigin::WorkflowNode
                || child.parent_node_id != node.id
                || child.request.binding != *binding
                || child.request.input != input
                || child.parent_run_id != run.id
            {
                return Err(Error::Conflict("child call payload mismatch".into()));
            }
            return Ok(child);
        }
        if node.key.run_id != run.id
            || node.kind != crate::NodeKind::Delegate
            || node.status != NodeStatus::Pending
        {
            return Err(Error::Conflict(
                "invalid delegation parent node state".into(),
            ));
        }
        if tx.get_stop(&run.id).await?.is_some() {
            return Err(Error::Conflict("parent run has requested stop".into()));
        }
        let nested: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM inbound_invocations WHERE run_id=?")
                .bind(&run.id)
                .fetch_one(tx.db())
                .await?;
        if nested != 0 {
            return Err(Error::Conflict(
                "nested delegation from child runs is forbidden".into(),
            ));
        }
        let data: String =
            sqlx::query_scalar("SELECT data FROM workspace_identity WHERE singleton=1")
                .fetch_one(tx.db())
                .await?;
        let caller: WorkspaceIdentity = decode(&data)?;
        let target = match &binding.address {
            AgentAddress::Local { .. } => caller.clone(),
            AgentAddress::Remote { node, .. } => node.workspace.clone(),
        };
        let id = format!("chi_{}", uuid::Uuid::now_v7().simple());
        let child = ChildInvocation {
            origin: ChildOrigin::WorkflowNode,
            id: id.clone(),
            parent_run_id: run.id.clone(),
            parent_node_id: node.id.clone(),
            request: SubmitRequest {
                key: InvocationKey {
                    caller,
                    invocation_id: id,
                    target,
                    agent: binding.address.agent().clone(),
                },
                parent_run_id: run.id.clone(),
                parent_node_id: node.id.clone(),
                binding: binding.clone(),
                input: input.into(),
            },
            snapshot: None,
            cursor: 0,
            observable: false,
            history_lost: false,
            cancel_requested: false,
            cancel_acknowledged: false,
            applied: false,
            may_have_submitted: false,
            sender_peer: None,
            last_error: None,
        };
        store::save_child(tx.db(), &child).await?;
        tx.transition_node(&node.id, node.revision, NodeStatus::Waiting, None, None)
            .await?;
        tx.append_event(run,crate::EventKind::WorkflowStepWaiting,json!({"step_id":node.key.node_path.last(),"node_instance_id":node.id,"child_invocation_id":child.id,"reason":"waiting_child"})).await?;
        Ok(child)
    }

    /// Callers must place the call ledger and intent in the same transaction without re-acquiring the run lock here.
    pub(crate) async fn prepare_agent_child_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &crate::RunId,
        node_id: &str,
        call_id: &crate::CallId,
        binding: &DelegateBinding,
        input: &str,
    ) -> Result<ChildInvocation> {
        let call_status = self
            .validate_agent_child_in_tx(tx, run_id, node_id, call_id, binding, input)
            .await?;
        if let Some(row) = sqlx::query("SELECT data,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,id FROM child_invocations WHERE parent_call_id=?")
            .bind(call_id)
            .fetch_optional(&mut **tx)
            .await?
        {
            let child = store::decode_child_row(&row)?;
            if child.origin
                != (ChildOrigin::AgentTool {
                    call_id: call_id.into(),
                })
                || child.parent_run_id != run_id
                || child.parent_node_id != node_id
                || child.request.binding != *binding
                || child.request.input != input
            {
                return Err(Error::Conflict("child call payload mismatch".into()));
            }
            return Ok(child);
        }
        if call_status != "waiting_child" {
            return Err(Error::Conflict(
                "unknown delegation is missing original child call; re-recording is forbidden"
                    .into(),
            ));
        }
        let data: String =
            sqlx::query_scalar("SELECT data FROM workspace_identity WHERE singleton=1")
                .fetch_one(&mut **tx)
                .await?;
        let caller: WorkspaceIdentity = decode(&data)?;
        let target = match &binding.address {
            AgentAddress::Local { .. } => caller.clone(),
            AgentAddress::Remote { node, .. } => node.workspace.clone(),
        };
        let id = format!("chi_{}", uuid::Uuid::now_v7().simple());
        let child = ChildInvocation {
            origin: ChildOrigin::AgentTool {
                call_id: call_id.into(),
            },
            id: id.clone(),
            parent_run_id: run_id.into(),
            parent_node_id: node_id.into(),
            request: SubmitRequest {
                key: InvocationKey {
                    caller,
                    invocation_id: id,
                    target,
                    agent: binding.address.agent().clone(),
                },
                parent_run_id: run_id.into(),
                parent_node_id: node_id.into(),
                binding: binding.clone(),
                input: input.into(),
            },
            snapshot: None,
            cursor: 0,
            observable: false,
            history_lost: false,
            cancel_requested: false,
            cancel_acknowledged: false,
            applied: false,
            may_have_submitted: false,
            sender_peer: None,
            last_error: None,
        };
        store::save_child(tx, &child).await?;
        Ok(child)
    }

    /// Initial dispatch and intent preparation share record validation; this function is read-only and never creates or backfills sub-calls.
    async fn validate_agent_child_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &crate::RunId,
        node_id: &str,
        call_id: &crate::CallId,
        binding: &DelegateBinding,
        input: &str,
    ) -> Result<String> {
        binding.validate()?;
        if input.is_empty() || input.len() > 16 * 1024 {
            return Err(Error::Invalid(
                "delegation task must be non-empty and at most 16 KiB".into(),
            ));
        }
        let row = sqlx::query("SELECT c.input,c.tool_id,c.kind,c.status,n.kind,d.data,s.agent_id,s.agent_version,m.turn,s.turn,m.call_index,m.rig_call_id,r.data,c.version FROM calls c JOIN runs r ON r.id=c.run_id JOIN node_instances n ON n.id=c.node_instance_id AND n.run_id=c.run_id JOIN agent_snapshots s ON s.node_instance_id=n.id AND s.run_id=c.run_id JOIN definitions d ON d.run_id=c.run_id JOIN agent_call_map m ON m.call_id=c.id AND m.node_instance_id=n.id AND m.run_id=c.run_id AND m.turn=c.turn_id AND m.call_index=c.call_index WHERE c.id=? AND c.run_id=? AND c.node_instance_id=?")
            .bind(call_id).bind(run_id).bind(node_id).fetch_optional(&mut **tx).await?
            .ok_or_else(|| Error::Conflict("delegation call is missing durable mapping or parent node".into()))?;
        let arguments: serde_json::Value = decode(row.get(0))?;
        let kind: crate::NodeKind = decode(row.get(4))?;
        let turn: i64 = row.get(8);
        let saved_turn: i64 = row.get(9);
        let index: i64 = row.get(10);
        let rig_id: String = row.get(11);
        if kind != crate::NodeKind::Agent
            || row.get::<String, _>(1) != format!("delegate_{}", binding.alias)
            || row.get::<String, _>(2) != "delegate"
            || !matches!(row.get::<&str, _>(3), "waiting_child" | "unknown")
            || arguments != json!({"input":input})
            || turn != saved_turn
            || rig_id.is_empty()
            || *call_id != format!("{node_id}:{turn}:{index}")
            || row.get::<String, _>(13) != binding.address.agent().version
        {
            return Err(Error::Conflict(
                "delegation call identity or arguments mismatch".into(),
            ));
        }
        let definition: serde_json::Value = decode(row.get(5))?;
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: row.get(6),
            version: row.get(7),
        };
        let parent_run: Run = decode(row.get(12))?;
        let frozen = if parent_run.target.kind == crate::TargetKind::Agent {
            &definition
        } else {
            definition
                .get("dependencies")
                .and_then(|v| v.get(serde_json::to_string(&reference).ok()?))
                .ok_or_else(|| {
                    Error::Conflict("missing delegation parent definition snapshot".into())
                })?
        };
        let bindings: Vec<DelegateBinding> = serde_json::from_value(
            frozen
                .get("delegates")
                .cloned()
                .unwrap_or_else(|| json!([])),
        )?;
        if !bindings.iter().any(|value| value == binding) {
            return Err(Error::Conflict(
                "delegation is not part of frozen authorization".into(),
            ));
        }
        let call_status: String = row.get(3);
        let nested: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM inbound_invocations WHERE run_id=?")
                .bind(run_id)
                .fetch_one(&mut **tx)
                .await?;
        let stopped: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM run_controls WHERE run_id=?")
            .bind(run_id)
            .fetch_one(&mut **tx)
            .await?;
        if nested != 0 || stopped != 0 {
            return Err(Error::Conflict(
                "parent run is stopped or recursive delegation is forbidden".into(),
            ));
        }
        Ok(call_status)
    }

    pub(crate) fn schedule_child(&self, _id: String) {
        self.wake();
    }

    pub(crate) async fn request_child_cancel_in_tx(
        &self,
        tx: &mut WriteTxn<'_>,
        run_id: &crate::RunId,
    ) -> Result<()> {
        mark_cancel(tx.db(), run_id).await
    }

    pub(crate) async fn has_unsettled_children_in_tx(
        tx: &mut WriteTxn<'_>,
        run_id: &crate::RunId,
    ) -> Result<bool> {
        unsettled(tx.db(), run_id).await
    }

    async fn child_rpc(
        &self,
        child: &ChildInvocation,
        request: DelegationRequest,
    ) -> std::result::Result<DelegationResponse, DelegationTransportError> {
        match &child.request.binding.address {
            AgentAddress::Local { .. } => {
                let peer = super::local_peer(&child.request.key.caller);
                self.handle_delegation(
                    &peer,
                    request,
                    DelegationPermissions {
                        approve: true,
                        resolve: true,
                    },
                )
                .await
                .map_err(|error| match error {
                    Error::Invalid(_)
                    | Error::NotFound(_)
                    | Error::Conflict(_)
                    | Error::ThreadBusy
                    | Error::ShuttingDown
                    | Error::ContextBudgetExceeded => {
                        DelegationTransportError::Rejected("sdk_rejected".into())
                    }
                    _ => DelegationTransportError::Unreachable,
                })
            }
            AgentAddress::Remote { node, .. } => {
                let transport = self
                    .inner
                    .delegation_transport
                    .read()
                    .unwrap()
                    .clone()
                    .ok_or(DelegationTransportError::Unreachable)?;
                // Transport installation may occur after snapshot preparation; unsent calls wait for the next pass to freeze identity.
                if child.sender_peer.is_none() && !child.may_have_submitted {
                    return Err(DelegationTransportError::Unreachable);
                }
                if child.sender_peer.as_deref() != Some(transport.local_peer().as_str()) {
                    return Err(DelegationTransportError::Integrity(
                        "sender_identity_changed".into(),
                    ));
                }
                transport.request(node, request).await
            }
        }
    }

    /// Every initial send re-reads cancellation, parent stop, and parent unknown state, and persists the send boundary first.
    async fn refresh_child(&self, id: &str, dispatch: bool) -> Result<Option<ChildInvocation>> {
        let transport = self.inner.delegation_transport.read().unwrap().clone();
        let mut tx = self.write_tx().await?;
        let mut child = store::child(tx.db(), id).await?;
        if child.applied || child.history_lost {
            return Ok(None);
        }
        let run = tx.get_run(&child.parent_run_id).await?;
        let stopping =
            tx.get_stop(&run.id).await?.is_some() || super::service::terminal(&run.status);
        if stopping {
            child.cancel_requested = true;
        }
        if child.cancel_requested && !child.may_have_submitted {
            self.finish_unsubmitted(&mut tx, &mut child, NodeStatus::Canceled, None)
                .await?;
            tx.commit().await?;
            self.schedule(child.parent_run_id);
            return Ok(None);
        }
        if !child.may_have_submitted && run.status == RunStatus::OutcomeUnknown {
            store::save_child(tx.db(), &child).await?;
            tx.commit().await?;
            return Ok(None);
        }
        let sender = match &child.request.binding.address {
            AgentAddress::Local { .. } => Some(super::local_peer(&child.request.key.caller)),
            AgentAddress::Remote { .. } => transport.as_ref().map(|t| t.local_peer()),
        };
        if let Some(sender) = sender {
            let remote = matches!(child.request.binding.address, AgentAddress::Remote { .. });
            let bound_peer: Option<String> =
                sqlx::query_scalar("SELECT peer FROM workspace_identity WHERE singleton=1")
                    .fetch_one(tx.db())
                    .await?;
            let invalid = (remote && bound_peer.as_ref() != Some(&sender))
                || child.sender_peer.as_ref().is_some_and(|old| old != &sender)
                || (matches!(child.request.binding.address, AgentAddress::Remote { .. })
                    && child.sender_peer.is_none()
                    && child.may_have_submitted);
            if invalid {
                drop(tx);
                self.record_child_failure(
                    id,
                    DelegationTransportError::Integrity("sender_identity_changed".into()),
                )
                .await?;
                return Ok(None);
            }
            if child.sender_peer.is_none() {
                child.sender_peer = Some(sender);
            }
        }
        if dispatch {
            if run.status == RunStatus::OutcomeUnknown {
                return Ok(None);
            }
            if child.sender_peer.is_none() {
                return Ok(None);
            }
            let nodes = tx.list_nodes(&run.id).await?;
            let node = nodes
                .iter()
                .find(|n| n.id == child.parent_node_id)
                .ok_or_else(|| Error::NotFound("parent node does not exist".into()))?;
            if !child.may_have_submitted {
                let allowed = match &child.origin {
                    ChildOrigin::WorkflowNode => {
                        node.kind == crate::NodeKind::Delegate && node.status == NodeStatus::Waiting
                    }
                    ChildOrigin::AgentTool { call_id } => {
                        let call_status = self
                            .validate_agent_child_in_tx(
                                tx.transaction(),
                                &run.id,
                                &node.id,
                                call_id,
                                &child.request.binding,
                                &child.request.input,
                            )
                            .await?;
                        let identity: String = sqlx::query_scalar(
                            "SELECT data FROM workspace_identity WHERE singleton=1",
                        )
                        .fetch_one(tx.db())
                        .await?;
                        let caller: WorkspaceIdentity = decode(&identity)?;
                        let target = match &child.request.binding.address {
                            AgentAddress::Local { .. } => &caller,
                            AgentAddress::Remote { node, .. } => &node.workspace,
                        };
                        if child.request.key.caller != caller
                            || &child.request.key.target != target
                            || child.request.key.agent != *child.request.binding.address.agent()
                        {
                            return Err(Error::Conflict(
                                "delegation request identity does not match frozen binding".into(),
                            ));
                        }
                        node.kind == crate::NodeKind::Agent
                            && node.status != NodeStatus::OutcomeUnknown
                            && call_status == "waiting_child"
                    }
                };
                if !allowed {
                    return Ok(None);
                }
            }
            child.may_have_submitted = true;
        }
        store::save_child(tx.db(), &child).await?;
        tx.commit().await?;
        Ok(Some(child))
    }

    async fn send_child(
        &self,
        child: &ChildInvocation,
        request: DelegationRequest,
    ) -> Result<Option<DelegationResponse>> {
        match self.child_rpc(child, request).await {
            Ok(response) => Ok(Some(response)),
            Err(error) => {
                self.record_child_failure(&child.id, error).await?;
                Ok(None)
            }
        }
    }

    async fn reconcile_child(&self, id: &str) -> Result<()> {
        let Some(child) = self.refresh_child(id, false).await? else {
            return Ok(());
        };
        let key = child.request.key.clone();
        if child.cancel_requested {
            // Cancellation may be rejected due to revoked permissions, yet result queries can still return completed facts.
            let cancellation = self
                .send_child(
                    &child,
                    DelegationRequest::Cancel {
                        key: key.clone(),
                        command_id: format!("cancel:{}", child.id),
                        request_hash: child.request.request_hash()?,
                    },
                )
                .await?;
            if let Some(response) = cancellation {
                let valid = match &response {
                    DelegationResponse::Snapshot { snapshot }
                    | DelegationResponse::Observed { snapshot, .. } => {
                        snapshot.validate().is_ok()
                            && snapshot.receipt.as_ref().is_none_or(|r| {
                                r.key == child.request.key
                                    && r.definition_hash == child.request.binding.definition_hash
                            })
                            && snapshot.next_cursor >= child.cursor
                    }
                    _ => false,
                };
                self.apply_child_response(id, response, child.cursor)
                    .await?;
                if valid {
                    let mut tx = self.write_tx().await?;
                    let mut current = store::child(tx.db(), id).await?;
                    if !current.history_lost {
                        current.cancel_acknowledged = true;
                        store::save_child(tx.db(), &current).await?;
                    }
                    tx.commit().await?;
                }
            }
            if self.child_invocation(id).await?.history_lost {
                return Ok(());
            }
            if let Some(response) = self
                .send_child(&child, DelegationRequest::Query { key })
                .await?
            {
                if matches!(response, DelegationResponse::NotAccepted)
                    && child
                        .snapshot
                        .as_ref()
                        .and_then(|snapshot| snapshot.receipt.as_ref())
                        .is_none()
                {
                    return Ok(());
                }
                self.apply_child_response(id, response, child.cursor)
                    .await?;
            }
            return Ok(());
        }
        let stream_transport = self.inner.delegation_transport.read().unwrap().clone();
        if let AgentAddress::Remote { node, .. } = &child.request.binding.address
            && child
                .snapshot
                .as_ref()
                .and_then(|s| s.receipt.as_ref())
                .is_some()
            && let Some(transport) = stream_transport
            && child.sender_peer.as_deref() == Some(transport.local_peer().as_str())
            && let Some(Ok(mut stream)) = transport
                .observe_stream(node, key.clone(), child.cursor, true)
                .await
        {
            let progress_call_id = match &child.origin {
                ChildOrigin::AgentTool { call_id } => call_id.clone(),
                ChildOrigin::WorkflowNode => child.parent_node_id.as_str().into(),
            };
            let alias = child.request.binding.alias.clone();
            let mut cursor = child.cursor;
            let mut applied_any = false;
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(12);
            loop {
                let next = tokio::select! {
                    biased;
                    _ = self.inner.shutdown.cancelled() => break,
                    _ = tokio::time::sleep_until(deadline) => break,
                    item = stream.next() => item,
                };
                match next {
                    Some(Ok(RemoteStreamChunk::Event {
                        text_delta,
                        tool_name,
                        ..
                    })) => {
                        if let Some(delta) = text_delta {
                            self.inner.progress.publish(
                                &child.parent_run_id,
                                &progress_call_id,
                                &delta,
                            );
                        } else if let Some(tool) = tool_name {
                            self.inner.progress.publish(
                                &child.parent_run_id,
                                &progress_call_id,
                                &format!("[remote:{alias}] tool {tool}\n"),
                            );
                        }
                    }
                    Some(Ok(RemoteStreamChunk::Progress { text, .. })) => {
                        self.inner
                            .progress
                            .publish(&child.parent_run_id, &progress_call_id, &text);
                    }
                    Some(Ok(RemoteStreamChunk::Snapshot { snapshot })) => {
                        let next_cursor = snapshot.next_cursor;
                        let settled = snapshot.status.as_ref().is_some_and(|s| {
                            super::service::terminal(s)
                                || matches!(s, RunStatus::Suspended | RunStatus::OutcomeUnknown)
                        });
                        self.apply_child_response(
                            id,
                            DelegationResponse::Snapshot {
                                snapshot: *snapshot,
                            },
                            cursor,
                        )
                        .await?;
                        applied_any = true;
                        cursor = cursor.max(next_cursor);
                        if settled {
                            break;
                        }
                    }
                    Some(Err(DelegationTransportError::Integrity(code))) => {
                        self.record_child_failure(id, DelegationTransportError::Integrity(code))
                            .await?;
                        return Ok(());
                    }
                    Some(Err(_)) | None => break,
                }
            }
            if applied_any {
                return Ok(());
            }
        }
        let query = if child
            .snapshot
            .as_ref()
            .and_then(|s| s.receipt.as_ref())
            .is_some()
        {
            DelegationRequest::Observe {
                key: key.clone(),
                after_cursor: child.cursor,
                wait_ms: 0,
            }
        } else {
            DelegationRequest::Query { key }
        };
        let Some(response) = self.send_child(&child, query).await? else {
            return Ok(());
        };
        if matches!(response, DelegationResponse::NotAccepted) {
            if child
                .snapshot
                .as_ref()
                .and_then(|s| s.receipt.as_ref())
                .is_some()
            {
                self.record_child_failure(
                    id,
                    DelegationTransportError::Integrity("acceptance_history_lost".into()),
                )
                .await?;
            } else if let Some(child) = self.refresh_child(id, true).await? {
                if child.cancel_requested {
                    return Ok(());
                }
                if let Some(response) = self
                    .send_child(
                        &child,
                        DelegationRequest::Submit {
                            request: child.request.clone(),
                        },
                    )
                    .await?
                {
                    self.apply_child_response(id, response, child.cursor)
                        .await?;
                }
            }
        } else {
            self.apply_child_response(id, response, child.cursor)
                .await?;
        }
        Ok(())
    }

    async fn finish_unsubmitted(
        &self,
        tx: &mut WriteTxn<'_>,
        child: &mut ChildInvocation,
        status: NodeStatus,
        error: Option<crate::ErrorBody>,
    ) -> Result<()> {
        if child.may_have_submitted {
            return Err(Error::Conflict(
                "potentially submitted delegation cannot be terminated locally".into(),
            ));
        }
        if matches!(child.origin, ChildOrigin::AgentTool { .. }) {
            child.snapshot = (status == NodeStatus::Canceled).then_some(ChildSnapshot {
                receipt: None,
                canceled_before_acceptance: true,
                status: None,
                output: None,
                error: None,
                approvals: vec![],
                unknown_call_ids: vec![],
                next_cursor: 0,
                has_more: false,
            });
            self.apply_agent_child_in_tx(tx.transaction(), child)
                .await?;
            store::save_child(tx.db(), child).await?;
            return Ok(());
        }
        let mut run = tx.get_run(&child.parent_run_id).await?;
        let nodes = tx.list_nodes(&run.id).await?;
        let node = nodes
            .iter()
            .find(|n| n.id == child.parent_node_id)
            .ok_or_else(|| Error::NotFound("parent node does not exist".into()))?;
        tx.transition_node(&node.id, node.revision, status.clone(), None, error.clone())
            .await?;
        child.applied = true;
        store::save_child(tx.db(), child).await?;
        tx.append_event(&mut run,crate::EventKind::WorkflowStepResult,json!({"step_id":node.key.node_path.last(),"node_instance_id":node.id,"child_invocation_id":child.id,"status":status,"error":error,"never_submitted":true})).await?;
        Ok(())
    }

    async fn record_child_failure(&self, id: &str, error: DelegationTransportError) -> Result<()> {
        let mut tx = self.write_tx().await?;
        let mut child = store::child(tx.db(), id).await?;
        if child.applied || child.history_lost {
            return Ok(());
        }
        let failure = error.kind();
        let changed = child.last_error != Some(failure) || child.observable;
        child.last_error = Some(failure);
        child.observable = false;
        match failure {
            DelegationFailure::Rejected if !child.may_have_submitted => {
                let stopping =
                    child.cancel_requested || tx.get_stop(&child.parent_run_id).await?.is_some();
                let error = (!stopping).then(|| crate::ErrorBody {
                    code: crate::ErrorCode::custom("delegation_rejected"),
                    message: "child node rejected delegation; execution request was not sent"
                        .into(),
                });
                self.finish_unsubmitted(
                    &mut tx,
                    &mut child,
                    if stopping {
                        NodeStatus::Canceled
                    } else {
                        NodeStatus::Failed
                    },
                    error,
                )
                .await?;
            }
            DelegationFailure::Integrity => {
                child.history_lost = true;
                if matches!(child.origin, ChildOrigin::AgentTool { .. }) {
                    self.apply_agent_child_in_tx(tx.transaction(), &mut child)
                        .await?;
                    store::save_child(tx.db(), &child).await?;
                    tx.commit().await?;
                    self.schedule(child.parent_run_id);
                    return Ok(());
                }
                let mut run = tx.get_run(&child.parent_run_id).await?;
                let nodes = tx.list_nodes(&run.id).await?;
                let node = nodes
                    .iter()
                    .find(|n| n.id == child.parent_node_id)
                    .ok_or_else(|| Error::NotFound("parent node does not exist".into()))?;
                tx.transition_node(
                    &node.id,
                    node.revision,
                    NodeStatus::OutcomeUnknown,
                    None,
                    Some(crate::ErrorBody {
                        code: crate::ErrorCode::custom("history_lost"),
                        message:
                            "child call identity or history mismatch; automatic execution blocked"
                                .into(),
                    }),
                )
                .await?;
                run.status = RunStatus::OutcomeUnknown;
                tx.append_event(&mut run,crate::EventKind::RuzaRunStatus,json!({"status":"outcome_unknown","child_invocation_id":id,"delegation_failure":failure})).await?;
            }
            _ => {
                if changed {
                    let mut run = tx.get_run(&child.parent_run_id).await?;
                    tx.append_event(
                        &mut run,
                        crate::EventKind::WorkflowStepWaiting,
                        json!({"child_invocation_id":id,"delegation_failure":failure}),
                    )
                    .await?;
                }
            }
        }
        store::save_child(tx.db(), &child).await?;
        tx.commit().await?;
        if child.applied || child.history_lost {
            self.schedule(child.parent_run_id);
        }
        Ok(())
    }

    async fn apply_child_response(
        &self,
        id: &str,
        response: DelegationResponse,
        request_cursor: u64,
    ) -> Result<()> {
        let mut tx = self.write_tx().await?;
        let mut child = store::child(tx.db(), id).await?;
        if child.applied || child.history_lost {
            return Ok(());
        }
        let snapshot = match response {
            DelegationResponse::Snapshot { snapshot }
            | DelegationResponse::Observed { snapshot, .. } => Some(snapshot),
            _ => None,
        };
        let invalid = snapshot.as_ref().is_none_or(|snapshot| {
            snapshot.validate().is_err()
                || snapshot.next_cursor < request_cursor
                || snapshot.receipt.as_ref().is_some_and(|receipt| {
                    receipt.key != child.request.key
                        || receipt.definition_hash != child.request.binding.definition_hash
                })
                || child
                    .snapshot
                    .as_ref()
                    .and_then(|old| old.receipt.as_ref())
                    .is_some_and(|old| snapshot.receipt.as_ref() != Some(old))
        });
        if invalid {
            drop(tx);
            self.record_child_failure(
                id,
                DelegationTransportError::Integrity("invalid_child_history".into()),
            )
            .await?;
            return Ok(());
        }
        let snapshot = snapshot.expect("validated snapshot exists");
        // Control and observe responses for the same call may arrive out of order; never treat an older snapshot overtaken after send as a remote rollback.
        if snapshot.next_cursor < child.cursor {
            return Ok(());
        }
        if let Some(old) = child
            .snapshot
            .as_ref()
            .filter(|old| old.status.as_ref().is_some_and(super::service::terminal))
        {
            if snapshot
                .status
                .as_ref()
                .is_some_and(|status| !super::service::terminal(status))
            {
                // Status snapshots and pagination cursors are on different version axes; keep known terminal states and ignore late non-terminal ones.
                return Ok(());
            }
            if snapshot.status != old.status
                || snapshot.output != old.output
                || snapshot.error != old.error
            {
                drop(tx);
                self.record_child_failure(
                    id,
                    DelegationTransportError::Integrity("terminal_result_changed".into()),
                )
                .await?;
                return Ok(());
            }
        }
        let changed = child.snapshot.as_ref() != Some(&snapshot) || !child.observable;
        child.cursor = snapshot.next_cursor;
        child.observable = true;
        if !child.cancel_requested
            || snapshot
                .status
                .as_ref()
                .is_some_and(super::service::terminal)
        {
            child.last_error = None;
        }
        let status = if snapshot.canceled_before_acceptance {
            Some(RunStatus::Canceled)
        } else {
            snapshot.status.clone()
        };
        child.snapshot = Some(snapshot.clone());
        if matches!(child.origin, ChildOrigin::AgentTool { .. }) {
            self.apply_agent_child_in_tx(tx.transaction(), &mut child)
                .await?;
            store::save_child(tx.db(), &child).await?;
            if changed && !child.applied {
                // The consumption helper may have advanced the parent event sequence; re-read before appending observe events.
                let mut run = tx.get_run(&child.parent_run_id).await?;
                tx.append_event(&mut run, crate::EventKind::WorkflowStepWaiting,
                    json!({"child_invocation_id":child.id,"node_instance_id":child.parent_node_id,"kind":"delegate","status":status,"observable":child.observable})).await?;
            }
            if child.applied {
                tx.commit_agent_child_result().await?;
            } else {
                tx.commit().await?;
            }
            if changed {
                self.schedule(child.parent_run_id);
            }
            return Ok(());
        }
        let mut run = tx.get_run(&child.parent_run_id).await?;
        let nodes = tx.list_nodes(&run.id).await?;
        let node = nodes
            .iter()
            .find(|node| node.id == child.parent_node_id)
            .ok_or_else(|| Error::NotFound("parent node does not exist".into()))?;
        let node_status = match status {
            Some(RunStatus::Success) if !snapshot.has_more => NodeStatus::Success,
            Some(RunStatus::Failed | RunStatus::Tripwire) if !snapshot.has_more => {
                NodeStatus::Failed
            }
            Some(RunStatus::Canceled) if !snapshot.has_more => NodeStatus::Canceled,
            Some(RunStatus::OutcomeUnknown) => NodeStatus::OutcomeUnknown,
            _ => NodeStatus::Waiting,
        };
        child.applied = !snapshot.has_more && status.as_ref().is_some_and(super::service::terminal);
        if changed {
            tx.transition_node(
                &node.id,
                node.revision,
                node_status.clone(),
                snapshot.output.clone(),
                snapshot.error.clone(),
            )
            .await?;
            if node_status == NodeStatus::OutcomeUnknown {
                run.status = RunStatus::OutcomeUnknown;
            } else if run.status == RunStatus::OutcomeUnknown
                && !nodes
                    .iter()
                    .any(|n| n.id != node.id && n.status == NodeStatus::OutcomeUnknown)
            {
                run.status = RunStatus::Running;
            }
            tx.append_event(&mut run,if child.applied {crate::EventKind::WorkflowStepResult} else {crate::EventKind::WorkflowStepWaiting},json!({"step_id":node.key.node_path.last(),"node_instance_id":node.id,"child_invocation_id":id,"status":node_status,"output":snapshot.output,"error":snapshot.error})).await?;
        }
        store::save_child(tx.db(), &child).await?;
        tx.commit().await?;
        if changed {
            self.schedule(child.parent_run_id);
        }
        Ok(())
    }
}

#[cfg(feature = "test-hooks")]
pub(crate) async fn test_child_result_barrier(phase: &str) -> Result<()> {
    let Some(directory) = std::env::var_os("RUZA_TEST_AGENT_CHILD_BARRIER") else {
        return Ok(());
    };
    let directory = std::path::PathBuf::from(directory);
    std::fs::write(directory.join(format!("child-{phase}-ready")), b"ready")?;
    while !directory.join(format!("child-{phase}-release")).exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}

pub(crate) async fn mark_cancel(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
) -> Result<()> {
    let rows =
        sqlx::query("SELECT data FROM child_invocations WHERE parent_run_id=? AND applied=0")
            .bind(run_id)
            .fetch_all(&mut *db)
            .await?;
    for row in rows {
        let mut child: ChildInvocation = decode(row.get(0))?;
        child.cancel_requested = true;
        store::save_child(db, &child).await?;
    }
    Ok(())
}

pub(crate) async fn unsettled(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
) -> Result<bool> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM child_invocations WHERE parent_run_id=? AND applied=0",
    )
    .bind(run_id)
    .fetch_one(db)
    .await?;
    Ok(count > 0)
}

const MAX_ACTIVE_RECONCILIATIONS: usize = super::MAX_CONCURRENT_LOCAL_CHILDREN;
const MAX_LOCAL_WATCHERS: usize = 128;
const RETRY_COOLDOWN: std::time::Duration = std::time::Duration::from_millis(250);

enum ReconcileNext {
    Settled,
    Immediate,
    WatchLocal {
        child_run_id: crate::RunId,
        observed_cursor: u64,
        cancel_requested: bool,
    },
    Cooldown {
        cancel_requested: bool,
        local_busy: bool,
    },
}

impl Runtime {
    async fn classify_child_next(&self, id: &str) -> ReconcileNext {
        let Ok(current) = self.child_invocation(id).await else {
            return ReconcileNext::Settled;
        };
        if current.applied || current.history_lost {
            return ReconcileNext::Settled;
        }
        let is_local = matches!(current.request.binding.address, AgentAddress::Local { .. });
        let Some(snapshot) = &current.snapshot else {
            return ReconcileNext::Cooldown {
                cancel_requested: current.cancel_requested,
                local_busy: is_local && current.last_error == Some(DelegationFailure::Unreachable),
            };
        };
        if current.last_error.is_some() {
            return ReconcileNext::Cooldown {
                cancel_requested: current.cancel_requested,
                local_busy: false,
            };
        }
        if snapshot.has_more {
            return ReconcileNext::Immediate;
        }
        if is_local
            && let Some(receipt) = &snapshot.receipt
            && let Ok(local_run) = self.get_run(&receipt.child_run_id).await
        {
            if local_run.last_seq > current.cursor {
                return ReconcileNext::Immediate;
            }
            return ReconcileNext::WatchLocal {
                child_run_id: receipt.child_run_id.clone(),
                observed_cursor: current.cursor,
                cancel_requested: current.cancel_requested,
            };
        }
        ReconcileNext::Cooldown {
            cancel_requested: current.cancel_requested,
            local_busy: false,
        }
    }
}

pub(crate) fn start(runtime: &Runtime) -> Result<()> {
    let weak: Weak<crate::runtime::Inner> = Arc::downgrade(&runtime.inner);
    let shutdown = runtime.inner.shutdown.clone();
    let pool = runtime.inner.pool.clone();
    let queues = runtime.inner.queues.clone();
    // Subscribe before reading the ledger so new intents cannot fall into the window between reading and waiting.
    let mut notifications = runtime.subscribe();
    runtime.spawn_tracked(async move {
        let mut jobs = tokio::task::JoinSet::new();
        let mut watchers = tokio::task::JoinSet::new();
        let mut active = std::collections::HashSet::<String>::new();
        let mut watched = std::collections::HashSet::<String>::new();
        let mut local_busy = std::collections::HashSet::<String>::new();
        let mut retry = std::collections::HashMap::<String, (tokio::time::Instant, bool)>::new();
        let mut cursor = 0_i64;
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            let now = tokio::time::Instant::now();
            retry.retain(|_, (deadline, _)| *deadline > now);
            let mut pending = false;
            if weak.strong_count() == 0 {
                break;
            }
            let any = queues
                .look(
                    crate::queues::Queue::ChildRuns,
                    async |db: &mut sqlx::SqliteConnection| {
                        let any: Option<i64> = sqlx::query_scalar(
                            "SELECT 1 FROM child_invocations WHERE applied=0 AND json_extract(data,'$.history_lost')=0 LIMIT 1",
                        )
                        .fetch_optional(db)
                        .await?;
                        Ok(any)
                    },
                )
                .await;
            // A failed look is repeated by the pass itself.
            if !matches!(any, Ok(None)) && active.len() < MAX_ACTIVE_RECONCILIATIONS {
                // At most two pages per pass; stop once full, leaving the cursor at the last actually inspected position.
                for _ in 0..2 {
                    let rows: std::result::Result<Vec<(i64, String, bool)>, _> = sqlx::query_as(
                        "SELECT rowid,id,COALESCE(json_extract(data,'$.cancel_requested'),0)!=0 FROM child_invocations WHERE applied=0 AND rowid>? AND json_extract(data,'$.history_lost')=0 ORDER BY rowid LIMIT 64",
                    )
                    .bind(cursor)
                    .fetch_all(&pool)
                    .await;
                    let Ok(rows) = rows else {
                        pending = true;
                        break;
                    };
                    if rows.is_empty() {
                        if cursor != 0 {
                            cursor = 0;
                            continue;
                        }
                        break;
                    }
                    pending = true;
                    for (rowid, id, cancel_requested) in rows {
                        if active.len() >= MAX_ACTIVE_RECONCILIATIONS {
                            break;
                        }
                        cursor = rowid;
                        if active.contains(&id) {
                            continue;
                        }
                        if let Some((_, was_canceling)) = retry.get(&id) {
                            if cancel_requested && !*was_canceling {
                                retry.remove(&id);
                            } else {
                                continue;
                            }
                        }
                        let Some(inner) = weak.upgrade() else {
                            break;
                        };
                        active.insert(id.clone());
                        let runtime = Runtime { inner };
                        jobs.spawn(async move {
                            let result = tokio::select! {
                                _ = runtime.inner.shutdown.cancelled() => {
                                    return (
                                        id,
                                        ReconcileNext::Cooldown {
                                            cancel_requested,
                                            local_busy: false,
                                        },
                                    );
                                }
                                result = tokio::time::timeout(
                                    std::time::Duration::from_secs(20),
                                    runtime.reconcile_child(&id),
                                ) => result,
                            };
                            if !matches!(result, Ok(Ok(()))) {
                                let _ = runtime
                                    .record_child_failure(&id, DelegationTransportError::Unreachable)
                                    .await;
                                return (
                                    id,
                                    ReconcileNext::Cooldown {
                                        cancel_requested,
                                        local_busy: false,
                                    },
                                );
                            }
                            let next = runtime.classify_child_next(&id).await;
                            (id, next)
                        });
                    }
                    if active.len() >= MAX_ACTIVE_RECONCILIATIONS {
                        break;
                    }
                }
            }
            let delay = retry
                .values()
                .map(|(deadline, _)| *deadline)
                .min()
                .unwrap_or_else(|| tokio::time::Instant::now() + RETRY_COOLDOWN);
            tokio::select! {
                _ = shutdown.cancelled() => break,
                completed = jobs.join_next(), if !jobs.is_empty() => {
                    match completed {
                        Some(Ok((id, outcome))) => {
                            active.remove(&id);
                            match outcome {
                                ReconcileNext::Settled => {
                                    retry.remove(&id);
                                    local_busy.remove(&id);
                                    if !local_busy.is_empty() {
                                        for waiting_id in local_busy.drain() {
                                            retry.remove(&waiting_id);
                                        }
                                        cursor = 0;
                                    }
                                }
                                ReconcileNext::Immediate => {
                                    retry.remove(&id);
                                    local_busy.remove(&id);
                                    cursor = 0;
                                }
                                ReconcileNext::WatchLocal {
                                    child_run_id,
                                    observed_cursor,
                                    cancel_requested,
                                } => {
                                    local_busy.remove(&id);
                                    retry.insert(
                                        id.clone(),
                                        (tokio::time::Instant::now() + RETRY_COOLDOWN, cancel_requested),
                                    );
                                    if !watched.contains(&id)
                                        && watched.len() < MAX_LOCAL_WATCHERS
                                        && let Some(inner) = weak.upgrade()
                                    {
                                        let runtime = Runtime { inner };
                                        let mut watch = runtime.watch_run(&child_run_id);
                                        let child_shutdown = runtime.inner.shutdown.clone();
                                        drop(runtime);
                                        watched.insert(id.clone());
                                        let watch_id = id;
                                        watchers.spawn(async move {
                                            if watch.last_seq() > observed_cursor {
                                                return watch_id;
                                            }
                                            loop {
                                                tokio::select! {
                                                    _ = child_shutdown.cancelled() => return watch_id,
                                                    changed = watch.changed() => {
                                                        if !changed || watch.last_seq() > observed_cursor {
                                                            return watch_id;
                                                        }
                                                    }
                                                }
                                            }
                                        });
                                    }
                                }
                                ReconcileNext::Cooldown {
                                    cancel_requested,
                                    local_busy: is_local_busy,
                                } => {
                                    if is_local_busy {
                                        local_busy.insert(id.clone());
                                    } else {
                                        local_busy.remove(&id);
                                    }
                                    retry.insert(
                                        id,
                                        (tokio::time::Instant::now() + RETRY_COOLDOWN, cancel_requested),
                                    );
                                }
                            }
                        }
                        Some(Err(_)) => {
                            jobs.abort_all();
                            while jobs.join_next().await.is_some() {}
                            active.clear();
                        }
                        None => {}
                    }
                },
                woken = watchers.join_next(), if !watchers.is_empty() => {
                    if let Some(Ok(id)) = woken {
                        watched.remove(&id);
                        retry.remove(&id);
                        cursor = 0;
                    }
                },
                _ = notifications.recv() => {},
                _ = tokio::time::sleep_until(delay), if pending || !retry.is_empty() => {},
            }
        }
        jobs.abort_all();
        watchers.abort_all();
        while jobs.join_next().await.is_some() {}
        while watchers.join_next().await.is_some() {}
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DefinitionKind, DefinitionRef, Registry, StartRun, Target, TargetKind, Workflow,
        WorkflowNode,
    };
    use serde_json::Value;

    #[tokio::test]
    async fn idle_scan_does_not_hold_workspace_while_waiting_for_database_connection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("idle.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let pool = runtime.inner.pool.clone();
        let mut connections = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            connections.push(pool.acquire().await.unwrap());
        }
        let queues = runtime.inner.queues.clone();
        connections.push(queues.writer.acquire().await.unwrap());
        queues.changes.table_changed("child_invocations");
        runtime.wake();
        // Let the background scanner enter connection wait; it must not retain a strong reference to the workspace in the background.
        tokio::task::yield_now().await;
        drop(runtime);
        let reopened = Runtime::open(&path, Registry::new()).await.unwrap();
        drop(connections);
        pool.close().await;
        queues.writer.close().await;
        reopened
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    struct InstalledTransport;
    impl DelegationTransport for InstalledTransport {
        fn local_peer(&self) -> String {
            "test-peer".into()
        }
        fn request<'a>(
            &'a self,
            _: &'a NodeIdentity,
            request: DelegationRequest,
        ) -> futures::future::BoxFuture<
            'a,
            std::result::Result<DelegationResponse, DelegationTransportError>,
        > {
            Box::pin(async move {
                if matches!(request, DelegationRequest::Submit { .. }) {
                    Err(DelegationTransportError::Unreachable)
                } else {
                    Ok(DelegationResponse::NotAccepted)
                }
            })
        }
    }

    async fn pending() -> (tempfile::TempDir, Runtime, ChildInvocation) {
        let dir = tempfile::tempdir().unwrap();
        let agent = DefinitionRef {
            kind: DefinitionKind::Agent,
            id: "remote".into(),
            version: "1".into(),
        };
        let binding = DelegateBinding {
            alias: "remote".into(),
            address: AgentAddress::Remote {
                node: NodeIdentity {
                    public_key: "remote-peer".into(),
                    workspace: WorkspaceIdentity {
                        workspace_id: "remote-workspace".into(),
                        incarnation: "remote-incarnation".into(),
                    },
                },
                agent,
            },
            definition_hash: "0".repeat(64),
            max_steps: 3,
        };
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "parent",
                "1",
                WorkflowNode::delegate("delegate", binding),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "request",
                thread.id,
                Target::new(TargetKind::Workflow, "parent"),
                json!("task"),
            ))
            .await
            .unwrap();
        let child = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if let Some(child) = runtime
                    .child_invocations(&run.id)
                    .await
                    .unwrap()
                    .into_iter()
                    .next()
                {
                    break child;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        (dir, runtime, child)
    }

    fn snapshot(
        child: &ChildInvocation,
        status: RunStatus,
        cursor: u64,
        has_more: bool,
    ) -> ChildSnapshot {
        ChildSnapshot {
            receipt: Some(AcceptanceReceipt {
                key: child.request.key.clone(),
                child_run_id: "remote-run".into(),
                child_thread_id: "remote-thread".into(),
                definition_hash: child.request.binding.definition_hash.clone(),
                accepted_seq: 1,
            }),
            canceled_before_acceptance: false,
            output: (status == RunStatus::Success).then_some(Value::Null),
            status: Some(status),
            error: None,
            approvals: vec![],
            unknown_call_ids: vec![],
            next_cursor: cursor,
            has_more,
        }
    }

    #[tokio::test]
    async fn delayed_nonterminal_responses_cannot_undo_known_terminal_snapshot() {
        let (_dir, runtime, child) = pending().await;
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: snapshot(&child, RunStatus::Running, 10, false),
                },
                0,
            )
            .await
            .unwrap();
        let terminal = snapshot(&child, RunStatus::Success, 12, true);
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: terminal.clone(),
                },
                10,
            )
            .await
            .unwrap();
        // The pagination watermark may be lower than a late Query's watermark; neither proves a state rollback.
        for cursor in [11, 12, 15] {
            runtime
                .apply_child_response(
                    &child.id,
                    DelegationResponse::Snapshot {
                        snapshot: snapshot(&child, RunStatus::Running, cursor, false),
                    },
                    10,
                )
                .await
                .unwrap();
        }
        let saved = runtime.child_invocation(&child.id).await.unwrap();
        assert!(!saved.history_lost);
        assert_eq!(saved.snapshot, Some(terminal));
        assert_eq!(saved.cursor, 12);
        assert!(!saved.applied);
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn receipt_loss_blocks_and_late_valid_response_cannot_unblock() {
        let (_dir, runtime, child) = pending().await;
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: snapshot(&child, RunStatus::Running, 10, false),
                },
                0,
            )
            .await
            .unwrap();
        let mut tombstone = snapshot(&child, RunStatus::Running, 0, false);
        tombstone.receipt = None;
        tombstone.status = None;
        tombstone.canceled_before_acceptance = true;
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: tombstone,
                },
                10,
            )
            .await
            .unwrap();
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: snapshot(&child, RunStatus::Success, 20, false),
                },
                10,
            )
            .await
            .unwrap();
        let saved = runtime.child_invocation(&child.id).await.unwrap();
        assert!(saved.history_lost);
        assert_eq!(saved.last_error, Some(DelegationFailure::Integrity));
        assert!(!saved.applied);
        assert_eq!(
            runtime.get_run(&child.parent_run_id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cursor_below_request_watermark_is_an_integrity_failure() {
        let (_dir, runtime, child) = pending().await;
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: snapshot(&child, RunStatus::Running, 10, false),
                },
                0,
            )
            .await
            .unwrap();
        runtime
            .apply_child_response(
                &child.id,
                DelegationResponse::Snapshot {
                    snapshot: snapshot(&child, RunStatus::Running, 9, false),
                },
                10,
            )
            .await
            .unwrap();
        assert!(
            runtime
                .child_invocation(&child.id)
                .await
                .unwrap()
                .history_lost
        );
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn transport_install_after_unsent_snapshot_waits_for_identity_freeze() {
        let (_dir, runtime, mut child) = pending().await;
        assert!(!child.may_have_submitted);
        assert!(child.sender_peer.is_none());
        runtime
            .set_delegation_transport(Arc::new(InstalledTransport))
            .await
            .unwrap();
        let query = DelegationRequest::Query {
            key: child.request.key.clone(),
        };
        assert_eq!(
            runtime.child_rpc(&child, query.clone()).await.unwrap_err(),
            DelegationTransportError::Unreachable
        );
        child.may_have_submitted = true;
        assert!(matches!(
            runtime.child_rpc(&child, query.clone()).await,
            Err(DelegationTransportError::Integrity(_))
        ));
        let refreshed = runtime
            .refresh_child(&child.id, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refreshed.sender_peer.as_deref(), Some("test-peer"));
        assert_eq!(
            runtime.child_rpc(&refreshed, query).await.unwrap(),
            DelegationResponse::NotAccepted
        );
        assert!(
            !runtime
                .child_invocation(&child.id)
                .await
                .unwrap()
                .history_lost
        );
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn local_subagents_harvest_via_run_watcher_and_classify_without_false_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_dynamic_tool(
                crate::ToolDefinition {
                    id: "brief".into(),
                    title: None,
                    request_context_schema: None,
                    version: "1".into(),
                    description: String::new(),
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({}),
                    require_approval: false,
                    read_only: false,
                    strict: false,
                },
                |_, value| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                    Ok(value)
                },
            )
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "worker",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![
                            crate::ScriptedTurn::tool_call("step", "brief", json!({"ok":true})),
                            crate::ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["brief"]),
            )
            .unwrap();
        let binding = registry
            .local_delegate_binding(
                "worker",
                &DefinitionRef {
                    kind: DefinitionKind::Agent,
                    id: "worker".into(),
                    version: "1".into(),
                },
            )
            .unwrap();
        let branches = (0..8)
            .map(|index| WorkflowNode::delegate(format!("sub-{index}"), binding.clone()))
            .collect();
        registry
            .register_workflow(Workflow::new(
                "fanout",
                "1",
                WorkflowNode::Parallel {
                    id: "fanout".into(),
                    branches,
                    max_concurrency: 8,
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("fanout.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "fanout-req",
                thread.id,
                Target::new(TargetKind::Workflow, "fanout"),
                json!("task"),
            ))
            .await
            .unwrap();
        let mut watch = runtime.watch_run(&run.id);
        let completed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if current.status == RunStatus::Success {
                    break current;
                }
                assert!(
                    !matches!(
                        current.status,
                        RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown
                    ),
                    "{current:?}"
                );
                let _ = watch.changed().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(completed.status, RunStatus::Success);
        let children = runtime.child_invocations(&run.id).await.unwrap();
        assert_eq!(children.len(), 8);
        for child in &children {
            assert!(child.applied);
            assert!(matches!(
                runtime.classify_child_next(&child.id).await,
                ReconcileNext::Settled
            ));
        }
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }
}
