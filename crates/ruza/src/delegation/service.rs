//! Inbound delegation admission and control; durable records always scope both caller and target.
use super::{store, *};
use crate::runtime::{decode, encode};
use crate::{Error, Resolution, Result, RunStatus, Runtime};
use sqlx::Row;

impl Runtime {
    /// A durable workspace binds to only one authentic Endpoint identity; normal restarts must not rotate it.
    pub async fn bind_delegation_identity(&self, peer: &str) -> Result<()> {
        if peer.is_empty() || peer.len() > 256 {
            return Err(Error::Invalid("invalid node identity".into()));
        }
        let mut tx = self.write_tx().await?;
        let prior: Option<String> =
            sqlx::query_scalar("SELECT peer FROM workspace_identity WHERE singleton=1")
                .fetch_one(tx.db())
                .await?;
        if let Some(prior) = prior {
            if prior != peer {
                return Err(Error::Conflict(
                    "workspace is already bound to another node identity; rotating caller key is forbidden".into(),
                ));
            }
        } else {
            let rows = sqlx::query("SELECT data FROM child_invocations")
                .fetch_all(tx.db())
                .await?;
            for row in rows {
                let child: ChildInvocation = decode(row.get(0))?;
                if matches!(child.request.binding.address, AgentAddress::Remote { .. })
                    && (child
                        .sender_peer
                        .as_deref()
                        .is_some_and(|sender| sender != peer)
                        || (child.may_have_submitted && child.sender_peer.is_none()))
                {
                    return Err(Error::Conflict(
                        "caller identity of legacy delegation cannot be proven; takeover is forbidden".into(),
                    ));
                }
            }
            sqlx::query("UPDATE workspace_identity SET peer=? WHERE singleton=1 AND peer IS NULL")
                .bind(peer)
                .execute(tx.db())
                .await?;
        }
        tx.commit().await
    }

    pub async fn workspace_identity(&self) -> Result<WorkspaceIdentity> {
        let data: String =
            sqlx::query_scalar("SELECT data FROM workspace_identity WHERE singleton=1")
                .fetch_one(&self.inner.pool)
                .await?;
        decode(&data)
    }

    pub async fn describe_agent(&self, agent: &crate::DefinitionRef) -> Result<AgentDescription> {
        super::types::validate_agent(agent)?;
        if crate::memory::observations::semantic::is_internal_agent(&agent.id) {
            return Err(Error::NotFound("agent version does not exist".into()));
        }
        let definition = self.resolve_agent_definition(agent).await?;
        // Public capability summaries never expose instructions, private context, or host credentials.
        let public = self.resolve_agent_snapshot(agent).await?;
        Ok(AgentDescription {
            workspace: self.workspace_identity().await?,
            agent: agent.clone(),
            definition_hash: super::agent_definition_hash(&public)?,
            max_steps: definition.max_steps,
        })
    }

    /// `peer` must come from an authenticated transport; the host enforces the allowlist by exact agent and operation first.
    pub async fn handle_delegation(
        &self,
        peer: &str,
        request: DelegationRequest,
        permissions: DelegationPermissions,
    ) -> Result<DelegationResponse> {
        request.validate()?;
        self.handle_delegation_validated(peer, request, permissions)
            .await
    }

    pub(crate) async fn handle_delegation_validated(
        &self,
        peer: &str,
        request: DelegationRequest,
        permissions: DelegationPermissions,
    ) -> Result<DelegationResponse> {
        if peer.is_empty() || peer.len() > 256 {
            return Err(Error::Invalid("invalid caller identity".into()));
        }
        if let Some(key) = request.key()
            && key.target != self.workspace_identity().await?
        {
            return Ok(DelegationResponse::HistoryLost);
        }
        match &request {
            DelegationRequest::Describe { agent } => Ok(DelegationResponse::Description {
                description: self.describe_agent(agent).await?,
            }),
            DelegationRequest::Submit { request } => {
                let mut db = self.inner.pool.acquire().await?;
                let prior = store::inbound(&mut db, peer, &request.key).await?;
                drop(db);
                if let Some(prior) = prior {
                    if prior.request_hash != request.request_hash()? {
                        return Err(Error::Conflict(
                            "delegation request payload mismatch".into(),
                        ));
                    }
                } else if let Err(error) = self.start_delegated(peer, request).await {
                    let mut db = self.inner.pool.acquire().await?;
                    let raced = store::inbound(&mut db, peer, &request.key).await?;
                    if !raced.is_some_and(|value| {
                        value.canceled
                            && value.request_hash == request.request_hash().unwrap_or_default()
                    }) {
                        return Err(error);
                    }
                }
                self.delegation_snapshot(peer, &request.key, permissions)
                    .await
            }
            DelegationRequest::Query { key } => {
                self.delegation_snapshot(peer, key, permissions).await
            }
            DelegationRequest::Observe {
                key,
                after_cursor,
                wait_ms,
            } => {
                self.observe_delegation(peer, key, *after_cursor, *wait_ms, permissions)
                    .await
            }
            _ => self.control_delegation(peer, &request, permissions).await,
        }
    }

    pub(crate) async fn delegation_snapshot(
        &self,
        peer: &str,
        key: &InvocationKey,
        permissions: DelegationPermissions,
    ) -> Result<DelegationResponse> {
        let mut db = self.inner.pool.begin().await?;
        let inbound = store::inbound(&mut db, peer, key).await?;
        let Some(inbound) = inbound else {
            return Ok(DelegationResponse::NotAccepted);
        };
        let Some(receipt) = inbound.receipt else {
            return Ok(DelegationResponse::Snapshot {
                snapshot: ChildSnapshot {
                    receipt: None,
                    canceled_before_acceptance: inbound.canceled,
                    status: None,
                    output: None,
                    error: None,
                    approvals: vec![],
                    unknown_call_ids: vec![],
                    next_cursor: 0,
                    has_more: false,
                },
            });
        };
        let data: String = sqlx::query_scalar("SELECT data FROM runs WHERE id=?")
            .bind(&receipt.child_run_id)
            .fetch_one(&mut *db)
            .await?;
        let mut run: crate::Run = decode(&data)?;
        crate::runtime::project_run(&mut db, &mut run).await?;
        let unknown_call_ids = run
            .unknown_calls
            .iter()
            .map(|call| call.call_id.clone())
            .collect();
        db.commit().await?;
        let approvals = if permissions.approve {
            run.pending_approvals.clone()
        } else {
            vec![]
        };
        Ok(DelegationResponse::Snapshot {
            snapshot: ChildSnapshot {
                receipt: Some(receipt),
                canceled_before_acceptance: false,
                status: Some(run.status.clone()),
                output: run.completed_output(),
                error: run.error.map(|error| crate::ErrorBody {
                    code: error.code,
                    message: "child run failed; check details on the child node".into(),
                }),
                approvals,
                unknown_call_ids: if permissions.resolve {
                    unknown_call_ids
                } else {
                    vec![]
                },
                next_cursor: run.last_seq,
                has_more: false,
            },
        })
    }

    async fn observe_delegation(
        &self,
        peer: &str,
        key: &InvocationKey,
        after: u64,
        wait_ms: u64,
        permissions: DelegationPermissions,
    ) -> Result<DelegationResponse> {
        let mut db = self.inner.pool.acquire().await?;
        let inbound = store::inbound(&mut db, peer, key).await?;
        drop(db);
        let Some(receipt) = inbound.and_then(|i| i.receipt) else {
            return self.delegation_snapshot(peer, key, permissions).await;
        };
        // Subscribe before reading, and hold neither a DB connection nor the write gate while waiting.
        let mut watch = self.watch_run(&receipt.child_run_id);
        let mut page = self.events(&receipt.child_run_id, after, 64).await?;
        if page.events.is_empty() && wait_ms > 0 {
            tokio::select! {
                _ = self.inner.shutdown.cancelled() => {},
                _ = tokio::time::sleep(std::time::Duration::from_millis(wait_ms)) => {},
                _ = watch.changed() => {},
            }
            page = self.events(&receipt.child_run_id, after, 64).await?;
        }
        let response = self.delegation_snapshot(peer, key, permissions).await?;
        let DelegationResponse::Snapshot { mut snapshot } = response else {
            return Ok(response);
        };
        if page.next_seq == after && snapshot.next_cursor > after {
            // New events arrived while reading the snapshot: re-fetch the page rather than emitting a non-advancing `has_more`.
            page = self.events(&receipt.child_run_id, after, 64).await?;
        }
        let events = page
            .events
            .iter()
            .filter_map(|event| {
                let status = event
                    .payload
                    .get("status")
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                status.map(|status| DelegationEvent {
                    seq: event.seq,
                    status,
                })
            })
            .collect();
        // This watermark tracks scanned raw events and must advance even when the projection is empty.
        snapshot.has_more = page.has_more || page.next_seq < snapshot.next_cursor;
        snapshot.next_cursor = page.next_seq;
        Ok(DelegationResponse::Observed { snapshot, events })
    }

    async fn control_delegation(
        &self,
        peer: &str,
        request: &DelegationRequest,
        permissions: DelegationPermissions,
    ) -> Result<DelegationResponse> {
        let (key, id) = match request {
            DelegationRequest::Cancel {
                key, command_id, ..
            } => (key, command_id),
            DelegationRequest::DecideApproval {
                key, command_id, ..
            } if permissions.approve => (key, command_id),
            DelegationRequest::ResolveUnknown {
                key, command_id, ..
            } if permissions.resolve => (key, command_id),
            _ => {
                return Err(Error::Conflict(
                    "not authorized for delegation control".into(),
                ));
            }
        };
        let scope = store::scope(peer, key)?;
        let encoded = encode(request)?;
        let reconcile = matches!(request, DelegationRequest::ResolveUnknown { .. });
        let body = if reconcile {
            resolution_command_fingerprint(&encoded)?
        } else {
            encoded
        };
        let mut tx = self.write_tx().await?;
        let saved = sqlx::query(
            "SELECT body,response FROM invocation_commands WHERE scope=? AND command_id=?",
        )
        .bind(&scope)
        .bind(id)
        .fetch_optional(tx.db())
        .await?;
        if let Some(row) = saved {
            let saved_body: String = row.get(0);
            let compatible = if reconcile && !saved_body.starts_with("sha256:") {
                resolution_command_fingerprint(&saved_body)? == body
            } else {
                saved_body == body
            };
            if !compatible {
                return Err(Error::Conflict("control command payload mismatch".into()));
            }
            if reconcile && saved_body != body {
                sqlx::query("UPDATE invocation_commands SET body=? WHERE scope=? AND command_id=?")
                    .bind(&body)
                    .bind(&scope)
                    .bind(id)
                    .execute(tx.db())
                    .await?;
            }
            if row.get::<Option<String>, _>(1).is_some() {
                tx.commit().await?;
                return self.delegation_snapshot(peer, key, permissions).await;
            }
        } else {
            sqlx::query("INSERT INTO invocation_commands(scope,command_id,body) VALUES(?,?,?)")
                .bind(&scope)
                .bind(id)
                .bind(&body)
                .execute(tx.db())
                .await?;
        }
        let mut inbound = store::inbound(tx.db(), peer, key).await?;
        if let DelegationRequest::Cancel { request_hash, .. } = request {
            if request_hash.len() != 64 || !request_hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(Error::Invalid("invalid delegation request digest".into()));
            }
            match &mut inbound {
                Some(value) => {
                    if value.request_hash != *request_hash {
                        return Err(Error::Conflict(
                            "cancellation target payload mismatch".into(),
                        ));
                    }
                    value.canceled = true;
                }
                None => {
                    inbound = Some(store::Inbound {
                        key: key.clone(),
                        request_hash: request_hash.clone(),
                        request: None,
                        receipt: None,
                        canceled: true,
                    })
                }
            }
            store::save_inbound(tx.db(), peer, inbound.as_ref().unwrap()).await?;
        }
        let inbound =
            inbound.ok_or_else(|| Error::NotFound("delegation has not been admitted".into()))?;
        if matches!(request, DelegationRequest::Cancel { .. })
            && let Some(receipt) = &inbound.receipt
        {
            let run = tx.get_run(&receipt.child_run_id).await?;
            if !terminal(&run.status) {
                tx.request_stop(
                    &run.id,
                    &crate::StopIntent {
                        kind: crate::StopKind::Canceled,
                        error: None,
                        requested_at: crate::runtime::now(),
                    },
                )
                .await?;
            }
        }
        tx.commit().await?;
        if let Some(receipt) = &inbound.receipt {
            match request {
                DelegationRequest::Cancel { .. } => {
                    let run = self.get_run(&receipt.child_run_id).await?;
                    if !terminal(&run.status) {
                        self.cancel(&run.id).await?;
                    }
                }
                DelegationRequest::DecideApproval {
                    approval_id,
                    approved,
                    reason,
                    ..
                } => {
                    let approval = self
                        .list_approvals(&receipt.child_run_id, None)
                        .await?
                        .into_iter()
                        .find(|a| a.id == *approval_id)
                        .ok_or_else(|| Error::NotFound("child approval does not exist".into()))?;
                    if *approved {
                        self.approve_tool_call(&receipt.child_run_id, &approval.call_id)
                            .await?;
                    } else {
                        self.decline_tool_call(
                            &receipt.child_run_id,
                            &approval.call_id,
                            reason.clone(),
                        )
                        .await?;
                    }
                }
                DelegationRequest::ResolveUnknown {
                    call_id,
                    resolution,
                    ..
                } => {
                    let nested = {
                        let mut tx = self.inner.pool.begin().await?;
                        let replay = self
                            .code_mode_resolution_replay(
                                &mut tx,
                                &receipt.child_run_id,
                                call_id,
                                resolution,
                            )
                            .await?;
                        tx.commit().await?;
                        replay
                    };
                    if let Some(replayed) = nested {
                        if !replayed {
                            self.resolve(&receipt.child_run_id, call_id, resolution.clone())
                                .await?;
                        }
                    } else {
                        // A previous attempt may have committed `resolve` without saving the command receipt; verify the same record and query only.
                        let row = sqlx::query("SELECT c.status,c.output,t.error FROM calls c LEFT JOIN tool_attempts t ON t.call_id=c.id AND t.attempt_id=c.current_attempt_id WHERE c.run_id=? AND c.id=?")
                        .bind(&receipt.child_run_id).bind(call_id).fetch_optional(&self.inner.pool).await?
                        .ok_or_else(|| Error::NotFound("child tool call does not exist".into()))?;
                        let status: String = row.get(0);
                        if status == "unknown" {
                            self.resolve(&receipt.child_run_id, call_id, resolution.clone())
                                .await?;
                        } else {
                            let consistent = match resolution {
                                Resolution::Completed { output } => {
                                    status == "completed"
                                        && row
                                            .get::<Option<String>, _>(1)
                                            .map(|v| decode::<serde_json::Value>(&v))
                                            .transpose()?
                                            .as_ref()
                                            == Some(output)
                                }
                                Resolution::Failed { error } => {
                                    status == "failed"
                                        && row
                                            .get::<Option<String>, _>(2)
                                            .map(|v| decode::<crate::ErrorBody>(&v))
                                            .transpose()?
                                            .as_ref()
                                            == Some(error)
                                }
                            };
                            if !consistent {
                                return Err(Error::Conflict(
                                    "resolved outcome does not match command".into(),
                                ));
                            }
                        }
                    }
                }
                _ => unreachable!(),
            }
        }
        let response = self.delegation_snapshot(peer, key, permissions).await?;
        let mut tx = self.write_tx().await?;
        sqlx::query("UPDATE invocation_commands SET response=? WHERE scope=? AND command_id=?")
            .bind(encode(&response)?)
            .bind(scope)
            .bind(id)
            .execute(tx.db())
            .await?;
        tx.commit().await?;
        Ok(response)
    }
}

// Resolution receipts identify the full control command without duplicating its private result.
fn resolution_command_fingerprint(body: &str) -> Result<String> {
    use sha2::{Digest, Sha256};
    fn canonical(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(object) => {
                let sorted: std::collections::BTreeMap<_, _> = object
                    .into_iter()
                    .map(|(key, value)| (key, canonical(value)))
                    .collect();
                serde_json::Value::Object(sorted.into_iter().collect())
            }
            serde_json::Value::Array(values) => {
                serde_json::Value::Array(values.into_iter().map(canonical).collect())
            }
            value => value,
        }
    }
    let value: serde_json::Value = decode(body)?;
    Ok(format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(&canonical(value))?)
    ))
}

pub(crate) fn terminal(status: &RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Success | RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolution_command_digest_canonicalizes_nested_object_keys() {
        assert_eq!(
            resolution_command_fingerprint(
                r#"{"call_id":"child","output":{"b":[{"z":1,"a":2}],"a":null}}"#
            )
            .unwrap(),
            resolution_command_fingerprint(
                r#"{"output":{"a":null,"b":[{"a":2,"z":1}]},"call_id":"child"}"#
            )
            .unwrap(),
        );
        assert_ne!(
            resolution_command_fingerprint(r#"{"call_id":"child","output":null}"#).unwrap(),
            resolution_command_fingerprint(r#"{"call_id":"another","output":null}"#).unwrap(),
        );
    }

    #[cfg(feature = "code-mode")]
    #[tokio::test]
    async fn nested_unknown_control_uses_scoped_projection_and_original_replay() {
        use serde_json::json;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let effects = Arc::new(AtomicUsize::new(0));
        let mut registry = crate::Registry::new();
        registry.register_code_mode("execute_js", "1").unwrap();
        let observed = effects.clone();
        registry
            .register_tool::<serde_json::Value, serde_json::Value, _>(
                "write",
                "1",
                true,
                move |_, _| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Err(Error::Internal(
                        "effect applied; receipt unavailable".into(),
                    ))
                },
            )
            .unwrap();
        registry
            .set_tool_model_output_formatter("write", "1", |_| "projected receipt".into())
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "child",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![
                            crate::ScriptedTurn::tool_call(
                                "script",
                                "execute_js",
                                json!({"code":"return await tools.call('write', {});"}),
                            ),
                            crate::ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["execute_js", "write"]),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let agent = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        let description = runtime.describe_agent(&agent).await.unwrap();
        let key = InvocationKey {
            caller: WorkspaceIdentity {
                workspace_id: "caller".into(),
                incarnation: "incarnation".into(),
            },
            invocation_id: "nested-invocation".into(),
            target: description.workspace,
            agent: agent.clone(),
        };
        let permissions = DelegationPermissions {
            approve: true,
            resolve: true,
        };
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Submit {
                    request: SubmitRequest {
                        key: key.clone(),
                        parent_run_id: "parent".into(),
                        parent_node_id: "node".into(),
                        binding: DelegateBinding {
                            alias: "child".into(),
                            address: AgentAddress::Local { agent },
                            definition_hash: description.definition_hash,
                            max_steps: description.max_steps,
                        },
                        input: "write once".into(),
                    },
                },
                permissions,
            )
            .await
            .unwrap();
        let pending = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let response = runtime
                    .delegation_snapshot("peer", &key, permissions)
                    .await
                    .unwrap();
                if let DelegationResponse::Snapshot { snapshot } = response
                    && !snapshot.approvals.is_empty()
                {
                    break snapshot;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let child = pending.approvals[0].call_id.clone();
        let run_id = pending.receipt.unwrap().child_run_id;
        runtime.approve_tool_call(&run_id, &child).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let response = runtime.delegation_snapshot("peer", &key, permissions).await.unwrap();
                if matches!(response, DelegationResponse::Snapshot { ref snapshot } if snapshot.status == Some(RunStatus::OutcomeUnknown)) { break; }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }).await.unwrap();
        let DelegationResponse::Snapshot { snapshot } = runtime
            .delegation_snapshot("peer", &key, permissions)
            .await
            .unwrap()
        else {
            panic!("snapshot required")
        };
        assert_eq!(snapshot.unknown_call_ids, vec![child.clone()]);
        let hidden_permissions = DelegationPermissions {
            approve: false,
            resolve: false,
        };
        let DelegationResponse::Snapshot { snapshot } = runtime
            .delegation_snapshot("peer", &key, hidden_permissions)
            .await
            .unwrap()
        else {
            panic!("snapshot required")
        };
        assert!(snapshot.unknown_call_ids.is_empty());
        assert!(matches!(
            runtime
                .delegation_snapshot("other-peer", &key, permissions)
                .await
                .unwrap(),
            DelegationResponse::NotAccepted
        ));
        let command = DelegationRequest::ResolveUnknown {
            key: key.clone(),
            command_id: "resolve-child".into(),
            call_id: child.clone(),
            resolution: Resolution::Completed {
                output: json!({"private":"original receipt"}),
            },
        };
        assert!(matches!(
            runtime
                .handle_delegation("peer", command.clone(), hidden_permissions)
                .await,
            Err(Error::Conflict(_))
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match runtime
                    .handle_delegation("peer", command.clone(), permissions)
                    .await
                {
                    Ok(_) => break,
                    Err(Error::Conflict(message)) if message.contains("still settling") => {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await
                    }
                    result => panic!("unexpected resolve result: {result:?}"),
                }
            }
        })
        .await
        .unwrap();
        let body: String = sqlx::query_scalar(
            "SELECT body FROM invocation_commands WHERE scope=? AND command_id=?",
        )
        .bind(store::scope("peer", &key).unwrap())
        .bind("resolve-child")
        .fetch_one(&runtime.inner.pool)
        .await
        .unwrap();
        assert!(body.starts_with("sha256:"));
        assert!(!body.contains("original receipt"));
        let mut other_call = command.clone();
        if let DelegationRequest::ResolveUnknown { call_id, .. } = &mut other_call {
            *call_id = "another-child".into();
        }
        assert!(matches!(
            runtime
                .handle_delegation("peer", other_call, permissions)
                .await,
            Err(Error::Conflict(_))
        ));
        // Historical plaintext receipts remain replayable and are upgraded after matching.
        sqlx::query("UPDATE invocation_commands SET body=? WHERE scope=? AND command_id=?")
            .bind(encode(&command).unwrap())
            .bind(store::scope("peer", &key).unwrap())
            .bind("resolve-child")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        runtime
            .handle_delegation("peer", command.clone(), permissions)
            .await
            .unwrap();
        let upgraded: String = sqlx::query_scalar(
            "SELECT body FROM invocation_commands WHERE scope=? AND command_id=?",
        )
        .bind(store::scope("peer", &key).unwrap())
        .bind("resolve-child")
        .fetch_one(&runtime.inner.pool)
        .await
        .unwrap();
        assert_eq!(upgraded, body);
        // Recreate the window after reconciliation commits but before its command receipt commits.
        sqlx::query("UPDATE invocation_commands SET response=NULL WHERE scope=? AND command_id=?")
            .bind(store::scope("peer", &key).unwrap())
            .bind("resolve-child")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        let registry = runtime.inner.registry.clone();
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
        drop(runtime);
        let runtime = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match Runtime::open(dir.path().join("db"), registry.clone()).await {
                    Ok(runtime) => break runtime,
                    Err(Error::Conflict(message)) if message.contains("lock") => {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    result => panic!("reopen failed: {:?}", result.err()),
                }
            }
        })
        .await
        .unwrap();
        runtime
            .handle_delegation("peer", command.clone(), permissions)
            .await
            .unwrap();
        let mut changed = command;
        if let DelegationRequest::ResolveUnknown {
            command_id,
            resolution,
            ..
        } = &mut changed
        {
            *command_id = "different-resolution".into();
            *resolution = Resolution::Completed {
                output: json!({"private":"different receipt"}),
            };
        }
        assert!(matches!(
            runtime
                .handle_delegation("peer", changed, permissions)
                .await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        let calls = runtime.list_code_mode_calls(&run_id, None).await.unwrap();
        assert_eq!(calls[0].output, Some(json!("projected receipt")));
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cached_command_reprojects_current_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_dynamic_tool(
                crate::ToolDefinition {
                    id: "confirm".into(),
                    title: None,
                    request_context_schema: None,
                    version: "1".into(),
                    description: String::new(),
                    input_schema: serde_json::json!({"type":"object"}),
                    output_schema: serde_json::json!({}),
                    require_approval: true,
                    read_only: false,
                    strict: false,
                },
                |_, input| async move { Ok(input) },
            )
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "child",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![
                            crate::ScriptedTurn::tool_call(
                                "confirm",
                                "confirm",
                                serde_json::json!({"private":"approval-only-value"}),
                            ),
                            crate::ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["confirm"]),
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let agent = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: "child".into(),
            version: "1".into(),
        };
        let description = runtime.describe_agent(&agent).await.unwrap();
        let key = InvocationKey {
            caller: WorkspaceIdentity {
                workspace_id: "caller".into(),
                incarnation: "incarnation".into(),
            },
            invocation_id: "invocation".into(),
            target: description.workspace,
            agent: agent.clone(),
        };
        let submit = SubmitRequest {
            key: key.clone(),
            parent_run_id: "parent".into(),
            parent_node_id: "node".into(),
            binding: DelegateBinding {
                alias: "child".into(),
                address: AgentAddress::Local { agent },
                definition_hash: description.definition_hash,
                max_steps: description.max_steps,
            },
            input: "task".into(),
        };
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Submit { request: submit },
                DelegationPermissions {
                    approve: true,
                    resolve: true,
                },
            )
            .await
            .unwrap();
        let cached=tokio::time::timeout(std::time::Duration::from_secs(3),async {
            loop {
                let response=runtime.delegation_snapshot("peer",&key,DelegationPermissions {approve:true,resolve:true}).await.unwrap();
                if matches!(&response,DelegationResponse::Snapshot {snapshot} if !snapshot.approvals.is_empty()) {break response;}
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }).await.unwrap();
        // Construct a historical completed control receipt; verifies only the current authorization projection without claiming crash-recovery coverage.
        let command = DelegationRequest::ResolveUnknown {
            key: key.clone(),
            command_id: "resolved".into(),
            call_id: "previously-resolved-call".into(),
            resolution: crate::Resolution::Completed {
                output: serde_json::Value::Null,
            },
        };
        let mut tx = runtime.write_tx().await.unwrap();
        sqlx::query(
            "INSERT INTO invocation_commands(scope,command_id,body,response) VALUES(?,?,?,?)",
        )
        .bind(store::scope("peer", &key).unwrap())
        .bind("resolved")
        .bind(encode(&command).unwrap())
        .bind(encode(&cached).unwrap())
        .execute(tx.db())
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let response = runtime
            .handle_delegation(
                "peer",
                command,
                DelegationPermissions {
                    approve: false,
                    resolve: true,
                },
            )
            .await
            .unwrap();
        let DelegationResponse::Snapshot { snapshot } = response else {
            panic!("current snapshot is required")
        };
        assert!(snapshot.approvals.is_empty());
        assert!(
            !serde_json::to_string(&snapshot)
                .unwrap()
                .contains("approval-only-value")
        );
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }
}
