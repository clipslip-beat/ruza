//! Durable, individually authorized host calls made by isolated scripts.
mod ledger;
#[cfg(feature = "code-mode")]
mod projection;
mod reconciliation;
pub use ledger::{CodeModeCallRecord, CodeModeCallStatus};

const MAX_RESULT_BYTES: usize = 1024 * 1024;

#[cfg(feature = "code-mode")]
pub(crate) fn script_tool_refs(
    tools: &[crate::registry::Tool],
    agent: &crate::AgentDefinition,
    resumable: bool,
) -> Vec<crate::DefinitionRef> {
    tools
        .iter()
        .filter(|tool| {
            tool.eligible_for_script(resumable) && agent.tools.contains(&tool.definition.id)
        })
        .map(|tool| crate::DefinitionRef {
            kind: crate::DefinitionKind::Tool,
            id: tool.definition.id.clone(),
            version: tool.definition.version.clone(),
        })
        .collect()
}

pub(crate) const CODE_MODE_V21_DDL: &[&str] = &[
    "CREATE TABLE code_mode_resolutions (call_id TEXT PRIMARY KEY REFERENCES code_mode_calls(id) ON DELETE CASCADE,fingerprint TEXT NOT NULL,kind TEXT NOT NULL CHECK(kind IN ('completed','failed')),created_at TEXT NOT NULL)",
];

pub(crate) const CODE_MODE_V19_DDL: &[&str] = &[
    "CREATE TABLE code_mode_calls (id TEXT PRIMARY KEY,run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,outer_call_id TEXT NOT NULL REFERENCES calls(id) ON DELETE CASCADE,ordinal INTEGER NOT NULL CHECK(ordinal>=0),tool_id TEXT NOT NULL,version TEXT,input TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('started','completed','failed','outcome_unknown','rejected')),output TEXT,error TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(outer_call_id,ordinal))",
    "CREATE INDEX code_mode_calls_run ON code_mode_calls(run_id,outer_call_id,ordinal)",
];

pub(crate) const CODE_MODE_V20_DDL: &[&str] = &[
    "CREATE TABLE code_mode_calls (id TEXT PRIMARY KEY,run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,outer_call_id TEXT NOT NULL REFERENCES calls(id) ON DELETE CASCADE,ordinal INTEGER NOT NULL CHECK(ordinal>=0),tool_id TEXT NOT NULL,version TEXT,input TEXT NOT NULL,status TEXT NOT NULL CHECK(status IN ('pending','approved','denied','started','completed','failed','outcome_unknown','rejected')),output TEXT,error TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,UNIQUE(outer_call_id,ordinal))",
    "CREATE INDEX code_mode_calls_run ON code_mode_calls(run_id,outer_call_id,ordinal)",
    "CREATE TABLE code_mode_executions (outer_call_id TEXT PRIMARY KEY REFERENCES calls(id) ON DELETE CASCADE,source TEXT NOT NULL,backend TEXT NOT NULL,tools TEXT NOT NULL,processors TEXT NOT NULL)",
];

#[cfg(feature = "code-mode")]
pub(crate) fn is_approval_pending(error: &crate::Error) -> bool {
    matches!(error, crate::Error::KnownToolFailure { code, .. } if code.as_str() == "code_mode_approval_pending")
}

#[cfg(feature = "code-mode")]
mod engine;
#[cfg(feature = "code-mode")]
pub(crate) mod typescript;
#[cfg(feature = "code-mode")]
pub use engine::{CodeModeBackend, CodeModeBridge, CodeModeLimits, QuickJsBackend};
#[cfg(feature = "code-mode")]
pub use typescript::strip_typescript;
#[cfg(feature = "code-mode-wasm")]
mod wasm;
#[cfg(feature = "code-mode-wasm")]
pub use wasm::WasmtimeBackend;

// A synchronous VM may wait for a read tool that itself uses Tokio's blocking
// pool. Keep the VM on its own bounded thread so that pool can serve the tool.
#[cfg(feature = "code-mode")]
async fn on_vm_thread(
    work: impl FnOnce() -> crate::Result<serde_json::Value> + Send + 'static,
) -> crate::Result<serde_json::Value> {
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("ruza-code-mode".into())
        .spawn(move || {
            let _ = send.send(work());
        })?;
    receive
        .await
        .map_err(|_| crate::Error::Internal("script worker stopped".into()))?
}
#[cfg(feature = "code-mode")]
mod execution {
    use super::engine::{CodeModeBackend, CodeModeBridge, CodeModeLimits};
    use crate::{DefinitionRef, Error, Result, Runtime, ToolContext};
    use serde_json::Value;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };

    pub(super) struct Host {
        pub runtime: Runtime,
        pub context: ToolContext,
        pub tools: Vec<DefinitionRef>,
        pub ordinal: AtomicU64,
        pub active: AtomicBool,
        pub paused: AtomicBool,
        pub replay: Vec<super::CodeModeCallRecord>,
        pub uncertain: AtomicBool,
        pub closed: AtomicBool,
        pub output_failure: Mutex<Option<Error>>,
        pub processors: Vec<crate::processors::ProcessorRef>,
        pub limits: CodeModeLimits,
        pub deadline: tokio::time::Instant,
    }

    pub(super) fn failure(message: impl Into<String>) -> Error {
        Error::KnownToolFailure {
            code: crate::ErrorCode::custom("code_mode_failed"),
            message: message.into(),
            retryable: false,
        }
    }

    impl CodeModeBridge for Host {
        fn call(
            &self,
            name: String,
            arguments: Value,
        ) -> futures::future::BoxFuture<'_, Result<Value>> {
            Box::pin(self.invoke(name, arguments))
        }

        fn call_batch(
            &self,
            calls: Vec<(String, Value)>,
        ) -> futures::future::BoxFuture<'_, Result<Vec<Value>>> {
            Box::pin(self.invoke_batch(calls))
        }
    }

    impl Runtime {
        pub(crate) async fn execute_code_mode(
            &self,
            mut context: ToolContext,
            input: Value,
            tools: Vec<DefinitionRef>,
            backend: Arc<dyn CodeModeBackend>,
            processors: Vec<crate::processors::ProcessorRef>,
        ) -> Result<Value> {
            let source = input
                .get("code")
                .and_then(Value::as_str)
                .ok_or_else(|| failure("code must be a string"))?
                .to_owned();
            let limits = CodeModeLimits::default();
            if source.len() > limits.max_source_bytes {
                return Err(failure("script source exceeds limit"));
            }
            let resumable = tools.iter().any(|reference| {
                self.inner
                    .registry
                    .tool_version(&reference.id, &reference.version)
                    .is_some_and(|tool| tool.definition.require_approval)
            });
            if resumable && !backend.supports_resumable_writes() {
                return Err(failure("backend does not support resumable approvals"));
            }
            let backend_identity = if resumable {
                let replay_identity = backend
                    .resumable_identity()
                    .ok_or_else(|| failure("backend has no stable replay identity"))?;
                serde_json::to_string(&(backend.identity(), replay_identity))?
            } else {
                backend.identity().to_owned()
            };
            let replay = self
                .freeze_code_mode(&context, &source, &backend_identity, &tools, &processors)
                .await?;
            context.cancelled = context.cancelled.child_token();
            let cancelled = context.cancelled.clone();
            let _cancel_on_drop = cancelled.clone().drop_guard();
            let host = Arc::new(Host {
                runtime: self.clone(),
                context,
                tools,
                ordinal: AtomicU64::new(0),
                active: AtomicBool::new(false),
                paused: AtomicBool::new(false),
                replay,
                uncertain: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                output_failure: Mutex::new(None),
                processors,
                limits: limits.clone(),
                deadline: tokio::time::Instant::now()
                    + std::time::Duration::from_millis(limits.timeout_ms),
            });
            use futures::FutureExt;
            let result = tokio::select! {
                result = std::panic::AssertUnwindSafe(async {
                    if resumable {
                        backend.execute_resumable(source, limits.clone(), host.clone(), cancelled.clone()).await
                    } else {
                        backend.execute(source, limits.clone(), host.clone(), cancelled.clone()).await
                    }
                }).catch_unwind() => result.unwrap_or_else(|_| Err(failure("script backend failed"))),
                _ = cancelled.cancelled() => Err(failure("script was cancelled")),
                _ = tokio::time::sleep_until(host.deadline) => Err(failure("script time limit exceeded")),
            };
            host.closed.store(true, Ordering::Release);
            cancelled.cancel();
            let mut tx = self.write_tx().await?;
            sqlx::query("UPDATE code_mode_calls SET status='outcome_unknown',updated_at=? WHERE outer_call_id=? AND status='started'")
                .bind(crate::runtime::now()).bind(host.context.tool_call_id()).execute(tx.db()).await?;
            let unresolved: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM code_mode_calls WHERE outer_call_id=? AND status='outcome_unknown'")
                .bind(host.context.tool_call_id()).fetch_one(tx.db()).await?;
            tx.commit().await?;
            if unresolved != 0 || host.uncertain.load(Ordering::Acquire) {
                return Err(Error::Internal("nested tool outcome is unknown".into()));
            }
            if let Some(error) = host.output_failure.lock().unwrap().take() {
                return Err(error);
            }
            if host.paused.load(Ordering::Acquire) {
                return Err(Error::KnownToolFailure {
                    code: crate::ErrorCode::custom("code_mode_approval_pending"),
                    message: "script is waiting for tool approval".into(),
                    retryable: false,
                });
            }
            if host.ordinal.load(Ordering::Acquire) < host.replay.len() as u64 {
                return Err(failure("script did not consume its durable transcript"));
            }
            let output = result.map_err(|_| failure("script execution failed"))?;
            if serde_json::to_vec(&output)?.len() > limits.max_output_bytes {
                return Err(failure("script output exceeds limit"));
            }
            Ok(output)
        }
    }
}

#[cfg(all(feature = "test-hooks", feature = "code-mode"))]
pub(crate) async fn test_barrier(stage: &str) -> crate::Result<()> {
    let Some(dir) = std::env::var_os("RUZA_TEST_CODE_MODE_BARRIER") else {
        return Ok(());
    };
    if std::env::var("RUZA_TEST_CODE_MODE_STAGE").as_deref() != Ok(stage) {
        return Ok(());
    }
    let dir = std::path::PathBuf::from(dir);
    std::fs::write(dir.join("code-mode-ready"), stage)?;
    while !dir.join("code-mode-release").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}

#[cfg(all(test, feature = "code-mode"))]
mod tests {
    use super::{CodeModeBackend, CodeModeBridge, CodeModeCallStatus, CodeModeLimits};
    use crate::{
        AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
        TargetKind,
    };
    use futures::future::BoxFuture;
    use serde_json::{Value, json};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio_util::sync::CancellationToken;

    struct RetainingBackend {
        retained: Arc<Mutex<Option<Arc<dyn CodeModeBridge>>>>,
        started: Arc<tokio::sync::Notify>,
        dispatch: bool,
    }
    impl CodeModeBackend for RetainingBackend {
        fn identity(&self) -> &str {
            "retaining-test-v1"
        }
        fn execute(
            &self,
            _: String,
            _: CodeModeLimits,
            bridge: Arc<dyn CodeModeBridge>,
            _: CancellationToken,
        ) -> BoxFuture<'_, crate::Result<Value>> {
            Box::pin(async move {
                *self.retained.lock().unwrap() = Some(bridge.clone());
                if self.dispatch {
                    tokio::spawn(async move {
                        let _ = bridge.call("read".into(), json!({})).await;
                    });
                    self.started.notified().await;
                }
                Ok(json!({"done":true}))
            })
        }
    }

    #[tokio::test]
    async fn backend_retention_cannot_dispatch_after_return_or_hide_active_call() {
        for dispatch in [false, true] {
            let retained = Arc::new(Mutex::new(None));
            let started = Arc::new(tokio::sync::Notify::new());
            let count = Arc::new(AtomicUsize::new(0));
            let mut registry = Registry::new();
            registry
                .register_code_mode_with_backend(
                    "code",
                    "1",
                    Arc::new(RetainingBackend {
                        retained: retained.clone(),
                        started: started.clone(),
                        dispatch,
                    }),
                )
                .unwrap();
            let observed = count.clone();
            registry
                .register_async_tool::<Value, Value, _, _>("read", "1", false, move |_, _| {
                    let started = started.clone();
                    let observed = observed.clone();
                    async move {
                        observed.fetch_add(1, Ordering::AcqRel);
                        started.notify_one();
                        std::future::pending::<crate::Result<Value>>().await
                    }
                })
                .unwrap();
            registry.set_tool_read_only("read", "1", true).unwrap();
            registry
                .register_agent(
                    AgentDefinition::new(
                        "agent",
                        "1",
                        AgentModel::Scripted {
                            turns: vec![
                                ScriptedTurn::tool_call(
                                    "code",
                                    "code",
                                    json!({"code":"return 1;"}),
                                ),
                                ScriptedTurn::text("done"),
                            ],
                        },
                    )
                    .with_tools(["code", "read"]),
                )
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let runtime = Runtime::open(dir.path().join("db"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "test",
                    thread.id,
                    Target::new(TargetKind::Agent, "agent"),
                    json!("run"),
                ))
                .await
                .unwrap();
            let settled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let current = runtime.get_run(&run.id).await.unwrap();
                    if !matches!(current.status, RunStatus::Waiting | RunStatus::Running) {
                        break current;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                settled.status,
                if dispatch {
                    RunStatus::OutcomeUnknown
                } else {
                    RunStatus::Success
                }
            );
            let bridge = retained.lock().unwrap().take().unwrap();
            assert!(bridge.call("read".into(), json!({})).await.is_err());
            assert_eq!(count.load(Ordering::Acquire), usize::from(dispatch));
            let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
            assert_eq!(calls.len(), usize::from(dispatch));
            if dispatch {
                assert_eq!(calls[0].status, CodeModeCallStatus::OutcomeUnknown);
            }
            drop(bridge);
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
    }
    #[tokio::test]
    async fn host_results_apply_frozen_processors_and_formatter_before_script_visibility() {
        for formatted in [false, true] {
            let mut registry = Registry::new();
            registry.register_code_mode("code", "1").unwrap();
            registry
                .register_tool::<Value, Value, _>("read", "1", false, |_, _| {
                    Ok(json!({"public":7,"secret":"hidden"}))
                })
                .unwrap();
            registry.set_tool_read_only("read", "1", true).unwrap();
            registry
                .register_processor_stages(
                    "redact",
                    "1",
                    [crate::processors::ProcessorStage::ToolResult],
                    json!({}),
                    |_, mut value, _| {
                        if let Some(object) = value.as_object_mut() {
                            object.remove("secret");
                        }
                        Ok(value)
                    },
                )
                .unwrap();
            if formatted {
                registry
                    .set_tool_model_output_formatter("read", "1", |value| {
                        format!("public={}", value["public"])
                    })
                    .unwrap();
            }
            registry
                .register_agent(
                    AgentDefinition::new(
                        "agent",
                        "1",
                        AgentModel::Scripted {
                            turns: vec![
                                ScriptedTurn::tool_call(
                                    "code",
                                    "code",
                                    json!({"code":"return await tools.call('read', {});"}),
                                ),
                                ScriptedTurn::text("done"),
                            ],
                        },
                    )
                    .with_tools(["code", "read"])
                    .with_tool_result_processors(vec![
                        crate::processors::ProcessorRef::new("redact", "1", json!({})),
                    ]),
                )
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let runtime = Runtime::open(dir.path().join("db"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "test",
                    thread.id,
                    Target::new(TargetKind::Agent, "agent"),
                    json!("run"),
                ))
                .await
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let current = runtime.get_run(&run.id).await.unwrap();
                    if !matches!(current.status, RunStatus::Waiting | RunStatus::Running) {
                        assert_eq!(current.status, RunStatus::Success);
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let expected = if formatted {
                json!("public=7")
            } else {
                json!({"public":7})
            };
            let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
            assert_eq!(calls[0].output.as_ref(), Some(&expected));
            let outer: String = sqlx::query_scalar("SELECT output FROM calls WHERE id=?")
                .bind(&calls[0].outer_call_id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
            assert_eq!(serde_json::from_str::<Value>(&outer).unwrap(), expected);
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
    }
    #[tokio::test]
    async fn invalid_payloads_and_closed_hosts_never_enter_the_ledger() {
        use std::sync::atomic::{AtomicBool, AtomicU64};
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), Registry::new())
            .await
            .unwrap();
        let mut host = super::execution::Host {
            runtime: runtime.clone(),
            context: crate::ToolContext {
                tool_call_id: "absent-parent".into(),
                agent_id: Some("agent".into()),
                workflow_id: None,
                run_id: "absent-run".into(),
                thread_id: "thread".into(),
                resource_id: "resource".into(),
                request_context: json!({}),
                cancelled: CancellationToken::new(),
                workflow_state: None,
                progress: None,
            },
            tools: vec![],
            ordinal: AtomicU64::new(0),
            active: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            replay: vec![],
            uncertain: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            output_failure: Mutex::new(None),
            processors: vec![],
            limits: CodeModeLimits {
                max_arguments_bytes: 16,
                ..Default::default()
            },
            deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(10),
        };
        assert!(
            host.call("x".repeat(257), json!({}))
                .await
                .unwrap_err()
                .to_string()
                .contains("name exceeds")
        );
        assert!(
            host.call("read".into(), json!({"data":"x".repeat(64)}))
                .await
                .unwrap_err()
                .to_string()
                .contains("arguments exceed")
        );
        host.closed.store(true, Ordering::Release);
        assert!(
            host.call("read".into(), json!({}))
                .await
                .unwrap_err()
                .to_string()
                .contains("closed")
        );
        host.closed.store(false, Ordering::Release);
        host.deadline = tokio::time::Instant::now();
        assert!(
            host.call("read".into(), json!({}))
                .await
                .unwrap_err()
                .to_string()
                .contains("closed")
        );
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM code_mode_calls")
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(host.ordinal.load(Ordering::Acquire), 0);
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
    struct AdversarialBackend {
        executions: AtomicUsize,
        concurrent: bool,
    }
    impl CodeModeBackend for AdversarialBackend {
        fn identity(&self) -> &str {
            "adversarial-transcript-test-v1"
        }
        fn resumable_identity(&self) -> Option<&str> {
            Some("adversarial-replay-v1")
        }
        fn execute_resumable(
            &self,
            source: String,
            limits: CodeModeLimits,
            bridge: Arc<dyn CodeModeBridge>,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, crate::Result<Value>> {
            self.execute(source, limits, bridge, cancel)
        }
        fn execute(
            &self,
            _: String,
            _: CodeModeLimits,
            bridge: Arc<dyn CodeModeBridge>,
            _: CancellationToken,
        ) -> BoxFuture<'_, crate::Result<Value>> {
            Box::pin(async move {
                if self.executions.fetch_add(1, Ordering::AcqRel) != 0 {
                    return Ok(json!("skipped old transcript"));
                }
                if self.concurrent {
                    let (first, second) = tokio::join!(
                        bridge.call("read".into(), json!({})),
                        bridge.call("write".into(), json!({}))
                    );
                    let _ = (first, second);
                    return Ok(json!("ignored bridge rejection"));
                }
                bridge.call("read".into(), json!({})).await?;
                bridge.call("write".into(), json!({})).await
            })
        }
    }

    #[tokio::test]
    async fn custom_backends_cannot_skip_replay_or_overlap_host_dispatch() {
        for concurrent in [false, true] {
            let writes = Arc::new(AtomicUsize::new(0));
            let mut registry = Registry::new();
            registry
                .register_code_mode_with_backend(
                    "code",
                    "1",
                    Arc::new(AdversarialBackend {
                        executions: AtomicUsize::new(0),
                        concurrent,
                    }),
                )
                .unwrap();
            registry
                .register_async_tool::<Value, Value, _, _>("read", "1", false, |_, _| async {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok(json!(7))
                })
                .unwrap();
            registry.set_tool_read_only("read", "1", true).unwrap();
            let observed = writes.clone();
            registry
                .register_tool::<Value, Value, _>("write", "1", true, move |_, _| {
                    observed.fetch_add(1, Ordering::AcqRel);
                    Ok(json!(true))
                })
                .unwrap();
            registry
                .register_agent(
                    AgentDefinition::new(
                        "agent",
                        "1",
                        AgentModel::Scripted {
                            turns: vec![
                                ScriptedTurn::tool_call(
                                    "code",
                                    "code",
                                    json!({"code":"return 1;"}),
                                ),
                                ScriptedTurn::text("done"),
                            ],
                        },
                    )
                    .with_tools(["code", "read", "write"]),
                )
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let runtime = Runtime::open(dir.path().join("db"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "test",
                    thread.id,
                    Target::new(TargetKind::Agent, "agent"),
                    json!("go"),
                ))
                .await
                .unwrap();
            let current = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let current = runtime.get_run(&run.id).await.unwrap();
                    if !matches!(current.status, RunStatus::Waiting | RunStatus::Running) {
                        break current;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            if !concurrent {
                assert_eq!(current.status, RunStatus::Suspended);
                runtime
                    .approve_tool_call(&run.id, &current.pending_approvals[0].call_id)
                    .await
                    .unwrap();
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    loop {
                        let current = runtime.get_run(&run.id).await.unwrap();
                        if !matches!(
                            current.status,
                            RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
                        ) {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(writes.load(Ordering::Acquire), 0);
            let state: String =
                sqlx::query_scalar("SELECT status FROM calls WHERE run_id=? AND tool_id='code'")
                    .bind(&run.id)
                    .fetch_one(&runtime.inner.pool)
                    .await
                    .unwrap();
            assert_eq!(state, "failed");
            runtime
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
        }
    }
}
