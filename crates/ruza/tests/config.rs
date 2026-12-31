#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::ScriptedTurn;
use ruza::{
    AgentConfig, AgentModel, DefinitionKind, DefinitionRef, Error, ModelRef, Registry, RunStatus,
    Runtime, StartRun, Target, TargetKind,
};
use serde_json::json;
use sqlx::Connection;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Input {
    value: String,
}
fn turn(content: Vec<ScriptedTurn>) -> ScriptedTurn {
    content.into_iter().collect::<ScriptedTurn>()
}
fn registry(first: Arc<AtomicUsize>, second: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Input, _>("tool", "1", true, move |_, input| {
            first.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_tool::<Input, Input, _>("tool", "2", true, move |_, input| {
            second.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    let call = || ScriptedTurn::tool_call("call", "tool", json!({"value":"hello"}));
    registry
        .register_model_source(
            ModelRef {
                id: "script".into(),
                version: "1".into(),
            },
            "script",
            AgentModel::Scripted {
                turns: vec![turn(vec![call()]), turn(vec![ScriptedTurn::text("done")])],
            },
        )
        .unwrap();
    registry
        .register_model_source(
            ModelRef {
                id: "script".into(),
                version: "2".into(),
            },
            "script v2",
            AgentModel::Scripted {
                turns: vec![
                    turn(vec![call()]),
                    turn(vec![ScriptedTurn::text("done v2")]),
                ],
            },
        )
        .unwrap();
    registry
        .register_model_source(
            ModelRef {
                id: "secret".into(),
                version: "1".into(),
            },
            "secret",
            AgentModel::router_with_key("openai/unused", "SECRET_SENTINEL_824"),
        )
        .unwrap();
    registry
}
fn config(version: &str) -> AgentConfig {
    AgentConfig {
        model_ref: ModelRef {
            id: "script".into(),
            version: version.into(),
        },
        instructions: "test".into(),
        tool_refs: vec![DefinitionRef {
            kind: DefinitionKind::Tool,
            id: "tool".into(),
            version: version.into(),
        }],
        delegates: Vec::new(),
        max_steps: 3,
        model_settings: ruza::ModelSettings {
            max_output_tokens: 1024,
            timeout: ruza::ModelTimeoutSettings { step_ms: 120_000 },
            temperature: None,
            top_p: None,
            ..Default::default()
        },
        structured_output: None,
        ruza_max_output_retries: 0,
        max_processor_retries: 0,
        input_processors: vec![],
        output_processors: vec![],
        tool_result_processors: vec![],
        llm_response_processors: vec![],
        context_budget: None,
        response_cache: None,
    }
}
async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == wanted {
                return run;
            }
            assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn published_versions_pin_tools_across_approval_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let first = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    runtime
        .save_agent_draft("editable", 0, config("1"))
        .await
        .unwrap();
    assert!(matches!(
        runtime.save_agent_draft("editable", 0, config("2")).await,
        Err(Error::Conflict(_))
    ));
    let v1 = runtime.publish_agent_config("editable", 1).await.unwrap();
    assert_eq!(v1.version, "cfg-1");
    assert_eq!(
        runtime
            .catalog()
            .await
            .unwrap()
            .agents
            .iter()
            .find(|a| a.id == "editable")
            .unwrap()
            .version,
        "cfg-1"
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "request",
        thread.id,
        Target::new(TargetKind::Agent, "editable"),
        json!("hello"),
    );
    let run = runtime.start(request.clone()).await.unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    runtime
        .save_agent_draft("editable", 1, config("2"))
        .await
        .unwrap();
    assert_eq!(
        runtime
            .start(request.clone())
            .await
            .unwrap()
            .target
            .version
            .as_deref(),
        Some("cfg-1")
    );
    let v2 = runtime.publish_agent_config("editable", 2).await.unwrap();
    assert_eq!(v2.version, "cfg-2");
    let entry = runtime
        .catalog()
        .await
        .unwrap()
        .agents
        .into_iter()
        .find(|a| a.id == "editable")
        .unwrap();
    assert_eq!(entry.version, "cfg-2");
    assert_eq!(entry.unavailable_reason, None);
    let versions = runtime
        .list_definition_versions(DefinitionKind::Agent, "editable")
        .await
        .unwrap();
    assert_eq!(
        versions
            .iter()
            .map(|v| v.version.as_str())
            .collect::<Vec<_>>(),
        ["cfg-1", "cfg-2"]
    );
    assert_eq!(runtime.get_definition(&v1).await.unwrap().version, "cfg-1");
    assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
    let approval = waiting.pending_approvals[0].call_id.clone();
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    // Historical configurations lack the new fields; an equivalent definition that records a zero budget explicitly must still continue the original run.
    let mut db = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
    )
    .await
    .unwrap();
    let stored: String =
        sqlx::query_scalar("SELECT config FROM agent_config_versions WHERE id=? AND version=?")
            .bind("editable")
            .bind("cfg-1")
            .fetch_one(&mut db)
            .await
            .unwrap();
    assert!(
        serde_json::from_str::<serde_json::Value>(&stored)
            .unwrap()
            .get("max_processor_retries")
            .is_none()
    );
    let definition: String = sqlx::query_scalar("SELECT data FROM definitions WHERE run_id=?")
        .bind(&run.id)
        .fetch_one(&mut db)
        .await
        .unwrap();
    let mut definition: serde_json::Value = serde_json::from_str(&definition).unwrap();
    assert!(definition.get("max_processor_retries").is_none());
    definition["max_processor_retries"] = json!(0);
    sqlx::query("UPDATE definitions SET data=? WHERE run_id=?")
        .bind(serde_json::to_string(&definition).unwrap())
        .bind(&run.id)
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    let runtime = Runtime::open(&path, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    runtime.approve_tool_call(&run.id, &approval).await.unwrap();
    assert_eq!(
        until(&runtime, &run.id, RunStatus::Success).await.output,
        Some(json!("done"))
    );
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 0);
    let thread2 = runtime.create_thread(None, None).await.unwrap();
    let run2 = runtime
        .start(StartRun::new(
            "request2",
            thread2.id,
            Target::new(TargetKind::Agent, "editable"),
            json!("hello"),
        ))
        .await
        .unwrap();
    assert_eq!(run2.target.version.as_deref(), Some("cfg-2"));
    let waiting2 = until(&runtime, &run2.id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&waiting2.id, &waiting2.pending_approvals[0].call_id)
        .await
        .unwrap();
    assert_eq!(
        until(&runtime, &run2.id, RunStatus::Success).await.output,
        Some(json!("done v2"))
    );
    assert_eq!(second.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn missing_sources_fail_and_credentials_are_not_stored() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(
        &path,
        registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    let mut missing = config("1");
    missing.model_ref.id = "missing".into();
    runtime.save_agent_draft("agent", 0, missing).await.unwrap();
    assert!(matches!(
        runtime.publish_agent_config("agent", 1).await,
        Err(Error::Conflict(_))
    ));
    let mut missing_tool = config("missing");
    missing_tool.model_ref.id = "secret".into();
    runtime
        .save_agent_draft("agent", 1, missing_tool)
        .await
        .unwrap();
    assert!(matches!(
        runtime.publish_agent_config("agent", 2).await,
        Err(Error::Conflict(_))
    ));
    let mut secret = config("1");
    secret.model_ref.id = "secret".into();
    let draft = runtime.save_agent_draft("agent", 2, secret).await.unwrap();
    let reference = runtime.publish_agent_config("agent", 3).await.unwrap();
    let published = runtime
        .get_published_agent(&reference)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !serde_json::to_string(&(draft, published))
            .unwrap()
            .contains("SECRET_SENTINEL_824")
    );
    drop(runtime);
    let bytes = std::fs::read(path).unwrap();
    assert!(
        !bytes
            .windows(b"SECRET_SENTINEL_824".len())
            .any(|w| w == b"SECRET_SENTINEL_824")
    );
}

#[tokio::test]
async fn static_agent_id_cannot_shadow_stored_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(
        &path,
        registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    runtime
        .save_agent_draft("editable", 0, config("1"))
        .await
        .unwrap();
    runtime.publish_agent_config("editable", 1).await.unwrap();
    drop(runtime);
    let mut conflicting = registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    conflicting
        .register_agent(ruza::AgentDefinition::new(
            "editable",
            "static",
            AgentModel::Scripted { turns: vec![] },
        ))
        .unwrap();
    assert!(matches!(
        Runtime::open(&path, conflicting).await,
        Err(Error::Conflict(_))
    ));
}

#[tokio::test]
async fn published_agent_fails_when_model_source_is_missing_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(
        &path,
        registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    runtime
        .save_agent_draft("editable", 0, config("1"))
        .await
        .unwrap();
    runtime.publish_agent_config("editable", 1).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let mut missing = Registry::new();
    missing
        .register_tool::<Input, Input, _>("tool", "1", true, |_, input| Ok(input))
        .unwrap();
    let runtime = Runtime::open(&path, missing).await.unwrap();
    let entry = runtime
        .catalog()
        .await
        .unwrap()
        .agents
        .into_iter()
        .find(|a| a.id == "editable")
        .unwrap();
    assert_eq!(entry.version, "cfg-1");
    assert!(entry.unavailable_reason.is_some());
    let versions = runtime
        .list_definition_versions(DefinitionKind::Agent, "editable")
        .await
        .unwrap();
    assert_eq!(versions.len(), 1);
    assert!(versions[0].unavailable_reason.is_some());
    assert!(
        runtime
            .get_definition(&DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "editable".into(),
                version: "cfg-1".into()
            })
            .await
            .unwrap()
            .unavailable_reason
            .is_some()
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let result = runtime
        .start(StartRun::new(
            "missing",
            thread.id,
            Target::new(TargetKind::Agent, "editable"),
            json!("hello"),
        ))
        .await;
    assert!(matches!(result, Err(Error::Conflict(_))));
}

#[tokio::test]
async fn static_agent_draft_is_not_readable_or_writable() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_agent(ruza::AgentDefinition::new(
            "static",
            "1",
            AgentModel::Scripted { turns: vec![] },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    assert!(matches!(
        runtime.get_agent_draft("static").await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        runtime.save_agent_draft("static", 0, config("1")).await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        runtime.publish_agent_config("static", 1).await,
        Err(Error::Conflict(_))
    ));
}

fn guardrail_registry(first: Arc<AtomicUsize>, second: Arc<AtomicUsize>) -> Registry {
    use ruza::processors::OutputStepDecision;

    let mut registry = registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    registry
        .register_model_source(
            ModelRef {
                id: "guard-model".into(),
                version: "1".into(),
            },
            "candidate review offline model",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("call", "tool", json!({"value":"hello"})),
                    ScriptedTurn::text("retry-me"),
                    ScriptedTurn::text("accepted"),
                ],
            },
        )
        .unwrap();
    registry
        .processors_mut()
        .register_output_step(
            "review",
            "1",
            json!({"type":"object"}),
            move |_, response, _| {
                first.fetch_add(1, Ordering::SeqCst);
                async move {
                    Ok(if response.text == "retry-me" {
                        OutputStepDecision::Retry {
                            feedback: "please return an approved answer".into(),
                        }
                    } else {
                        OutputStepDecision::Accept
                    })
                }
            },
        )
        .unwrap();
    registry
        .processors_mut()
        .register_output_step("review", "2", json!({"type":"object"}), move |_, _, _| {
            second.fetch_add(1, Ordering::SeqCst);
            async { Ok(OutputStepDecision::Accept) }
        })
        .unwrap();
    registry
}

fn guardrail_config(version: &str, retries: usize) -> AgentConfig {
    let mut config = config("1");
    config.model_ref.id = "guard-model".into();
    config.max_processor_retries = retries;
    config.output_processors = vec![ruza::processors::ProcessorRef::new(
        "review",
        version,
        json!({}),
    )];
    config
}

#[tokio::test]
async fn published_and_preview_recovery_pin_guardrail_version_and_retry_budget() {
    for preview in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let first = Arc::new(AtomicUsize::new(0));
        let second = Arc::new(AtomicUsize::new(0));
        let runtime = Runtime::open(&path, guardrail_registry(first.clone(), second.clone()))
            .await
            .unwrap();
        runtime
            .save_agent_draft("editable", 0, guardrail_config("1", 1))
            .await
            .unwrap();
        let preview_request = ruza::AgentPreviewRequest::new("preview", 1, "hello");
        let run = if preview {
            runtime
                .preview_agent("editable", preview_request.clone())
                .await
                .unwrap()
                .run
        } else {
            runtime.publish_agent_config("editable", 1).await.unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            runtime
                .start(StartRun::new(
                    "published",
                    thread.id,
                    Target::new(TargetKind::Agent, "editable"),
                    json!("hello"),
                ))
                .await
                .unwrap()
        };
        let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
        assert_eq!(first.load(Ordering::SeqCst), 1);
        runtime
            .save_agent_draft("editable", 1, guardrail_config("2", 0))
            .await
            .unwrap();
        let current = runtime.publish_agent_config("editable", 2).await.unwrap();
        let published = runtime
            .get_published_agent(&current)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(published.config.max_processor_retries, 0);
        assert_eq!(published.config.output_processors[0].version, "2");
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        drop(runtime);
        workspace_support::wait_for_release(&path).await;

        let runtime = Runtime::open(&path, guardrail_registry(first.clone(), second.clone()))
            .await
            .unwrap();
        if preview {
            let replay = runtime
                .preview_agent("editable", preview_request)
                .await
                .unwrap();
            assert_eq!(replay.run.id, run.id);
            assert_eq!(replay.source_revision, 1);
        }
        runtime
            .approve_tool_call(&run.id, &waiting.pending_approvals[0].call_id)
            .await
            .unwrap();
        assert_eq!(
            until(&runtime, &run.id, RunStatus::Success).await.output,
            Some(json!("accepted")),
            "existing run must continue using frozen version and non-zero retry budget"
        );
        assert_eq!(first.load(Ordering::SeqCst), 3);
        assert_eq!(second.load(Ordering::SeqCst), 0);

        let thread = runtime.create_thread(None, None).await.unwrap();
        let latest = runtime
            .start(StartRun::new(
                "latest",
                thread.id,
                Target::new(TargetKind::Agent, "editable"),
                json!("hello"),
            ))
            .await
            .unwrap();
        assert_eq!(latest.target.version.as_deref(), Some("cfg-2"));
        let waiting = until(&runtime, &latest.id, RunStatus::Suspended).await;
        runtime
            .approve_tool_call(&latest.id, &waiting.pending_approvals[0].call_id)
            .await
            .unwrap();
        assert_eq!(
            until(&runtime, &latest.id, RunStatus::Success).await.output,
            Some(json!("retry-me")),
            "new run should use currently published accept processor"
        );
        assert_eq!(first.load(Ordering::SeqCst), 3);
        assert_eq!(second.load(Ordering::SeqCst), 2);
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn output_step_is_rejected_from_input_for_static_publish_and_preview() {
    use ruza::processors::ProcessorRef;

    let mut registry =
        guardrail_registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let reference = ProcessorRef::new("review", "1", json!({}));
    let mut agent =
        ruza::AgentDefinition::new("static", "1", AgentModel::Scripted { turns: vec![] });
    agent.input_processors = vec![reference.clone()];
    assert!(matches!(
        registry.register_agent(agent),
        Err(Error::Invalid(_))
    ));
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let mut config = config("1");
    config.input_processors = vec![reference];
    runtime
        .save_agent_draft("invalid", 0, config)
        .await
        .unwrap();
    assert!(matches!(
        runtime.publish_agent_config("invalid", 1).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime
            .preview_agent(
                "invalid",
                ruza::AgentPreviewRequest::new("preview", 1, "hello")
            )
            .await,
        Err(Error::Invalid(_))
    ));
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
}
