//! Authoring entry points use a real Registry, persisted configuration and a single Runtime open; no real model is contacted.
use ruza::config::AgentPreviewRequest;
use ruza::delegation::DelegateBinding;
use ruza::{
    AgentConfig, AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, ModelRef, Registry,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Connection;
use std::{path::Path, time::Duration};

fn reference(version: &str) -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: version.into(),
    }
}

fn agent(id: &str, version: &str) -> AgentDefinition {
    AgentDefinition::new(
        id,
        version,
        AgentModel::Scripted {
            turns: vec![ScriptedTurn::text("done")],
        },
    )
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_agent(agent("child", "1").with_max_steps(3))
        .unwrap();
    registry
}

fn config(binding: DelegateBinding) -> AgentConfig {
    AgentConfig {
        model_ref: ModelRef {
            id: "child".into(),
            version: "1".into(),
        },
        instructions: "reply only, do not perform delegation".into(),
        tool_refs: vec![],
        delegates: vec![binding],
        max_steps: 3,
        model_settings: Default::default(),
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

async fn snapshot(path: &Path, run: &str) -> Value {
    let mut connection = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new()
            .filename(path)
            .read_only(true),
    )
    .await
    .unwrap();
    let data: String = sqlx::query_scalar("SELECT data FROM definitions WHERE run_id=?")
        .bind(run)
        .fetch_one(&mut connection)
        .await
        .unwrap();
    serde_json::from_str(&data).unwrap()
}

#[tokio::test]
async fn one_runtime_matches_static_binding_and_legacy_snapshot_hash() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("author.sqlite");
    let mut registry = registry();
    let binding = registry
        .local_delegate_binding("research", &reference("1"))
        .unwrap();
    let other_alias = registry
        .local_delegate_binding("other", &reference("1"))
        .unwrap();
    assert_eq!(binding.definition_hash, other_alias.definition_hash);
    registry
        .register_agent(
            agent("parent", "1")
                .with_instructions("PRIVATE_AUTHOR_INSTRUCTIONS")
                .with_delegates(vec![binding.clone()]),
        )
        .unwrap();
    registry
        .register_agent(agent("child", "2").with_max_steps(7))
        .unwrap();
    registry.set_current_definition(&reference("2")).unwrap();
    assert_eq!(
        binding,
        registry
            .local_delegate_binding("research", &reference("1"))
            .unwrap()
    );
    assert_ne!(
        binding.definition_hash,
        registry
            .local_delegate_binding("research", &reference("2"))
            .unwrap()
            .definition_hash
    );
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let public_catalog = serde_json::to_string(&runtime.catalog().await.unwrap()).unwrap();
    assert!(!public_catalog.contains("PRIVATE_AUTHOR_INSTRUCTIONS"));
    assert!(!public_catalog.contains("delegates"));
    assert!(!public_catalog.contains(&binding.definition_hash));
    let description = runtime.describe_agent(&reference("1")).await.unwrap();
    assert_eq!(binding.definition_hash, description.definition_hash);
    assert_eq!(binding.max_steps, description.max_steps);
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "legacy",
            thread.id,
            Target::new(TargetKind::Agent, "child").with_version("1"),
            json!("hello"),
        ))
        .await
        .unwrap();
    let frozen = snapshot(&path, &run.id).await;
    assert!(frozen.get("delegates").is_none());
    // The historical digest comes straight from the full snapshot bytes; empty capability fields must not change the old algorithm.
    let legacy_hash: String = Sha256::digest(serde_json::to_vec(&frozen).unwrap())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(description.definition_hash, legacy_hash);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[test]
fn exact_static_reference_rejects_invalid_or_unregistered_targets() {
    let registry = registry();
    for version in ["", "preview-1", "missing"] {
        assert!(
            registry
                .local_delegate_binding("research", &reference(version))
                .is_err()
        );
    }
    for kind in [DefinitionKind::Tool, DefinitionKind::Workflow] {
        let wrong = DefinitionRef {
            kind,
            ..reference("1")
        };
        assert!(registry.local_delegate_binding("research", &wrong).is_err());
    }
}

#[test]
fn agent_aliases_are_bounded_and_cannot_shadow_tools_or_each_other() {
    let mut registry = registry();
    let binding = registry
        .local_delegate_binding("research", &reference("1"))
        .unwrap();
    for alias in ["", "中文", "space name", "dot.name", &"a".repeat(56)] {
        let mut invalid = binding.clone();
        invalid.alias = alias.into();
        assert!(
            registry
                .register_agent(agent("invalid", "1").with_delegates(vec![invalid]))
                .is_err(),
            "{alias}"
        );
    }
    let mut longest = binding.clone();
    longest.alias = "A_9-".repeat(13) + "abc";
    registry
        .register_agent(agent("valid", "1").with_delegates(vec![longest]))
        .unwrap();
    assert!(
        registry
            .register_agent(
                agent("duplicate", "1").with_delegates(vec![binding.clone(), binding.clone()])
            )
            .is_err()
    );
    for (alias, description) in [
        ("research", ""),
        ("research", " "),
        ("research", &*"a".repeat(4097)),
        ("other", "Is no delegate."),
    ] {
        let described = agent("described", "1")
            .with_delegates(vec![binding.clone()])
            .with_delegate_description(alias, description);
        assert!(registry.register_agent(described).is_err(), "{alias}");
    }
    registry
        .register_tool::<Value, Value, _>("delegate_research", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(agent("ordinary", "1").with_tools(["delegate_research"]))
        .unwrap();
    assert!(
        registry
            .register_agent(
                agent("shadow", "1")
                    .with_tools(["delegate_research"])
                    .with_delegates(vec![binding])
            )
            .is_err()
    );
}

#[test]
fn old_config_omits_empty_delegates_and_nonempty_binding_roundtrips() {
    let registry = registry();
    let binding = registry
        .local_delegate_binding("research", &reference("1"))
        .unwrap();
    let populated = config(binding);
    assert_eq!(
        serde_json::from_value::<AgentConfig>(serde_json::to_value(&populated).unwrap()).unwrap(),
        populated
    );
    let mut empty = populated;
    empty.delegates.clear();
    let legacy = serde_json::to_value(&empty).unwrap();
    assert!(legacy.get("delegates").is_none());
    assert_eq!(
        serde_json::from_value::<AgentConfig>(legacy.clone()).unwrap(),
        empty
    );
    let mut explicit = legacy;
    explicit["delegates"] = json!([]);
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<AgentConfig>(explicit).unwrap()).unwrap(),
        serde_json::to_value(empty).unwrap()
    );
}

#[tokio::test]
async fn draft_publish_and_preview_keep_the_original_binding_after_edit() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.sqlite");
    let mut registry = registry();
    let first = registry
        .local_delegate_binding("research", &reference("1"))
        .unwrap();
    registry
        .register_agent(agent("child", "2").with_max_steps(7))
        .unwrap();
    let second = registry
        .local_delegate_binding("research", &reference("2"))
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let original = config(first.clone());
    for aliases in [vec!["research", "research"], vec!["invalid.alias"]] {
        let mut invalid = original.clone();
        invalid.delegates = aliases
            .into_iter()
            .map(|alias| {
                let mut binding = first.clone();
                binding.alias = alias.into();
                binding
            })
            .collect();
        assert!(
            runtime
                .save_agent_draft("invalid", 0, invalid)
                .await
                .is_err()
        );
    }
    runtime
        .save_agent_draft("editable", 0, original.clone())
        .await
        .unwrap();
    let published = runtime.publish_agent_config("editable", 1).await.unwrap();
    let request = AgentPreviewRequest::new("preview", 1, "hello");
    let preview = runtime
        .preview_agent("editable", request.clone())
        .await
        .unwrap();
    runtime
        .save_agent_draft("editable", 1, config(second.clone()))
        .await
        .unwrap();
    assert_eq!(
        runtime
            .get_agent_draft("editable")
            .await
            .unwrap()
            .unwrap()
            .config
            .delegates,
        vec![second]
    );
    assert_eq!(
        runtime
            .get_published_agent(&published)
            .await
            .unwrap()
            .unwrap()
            .config,
        original
    );
    let replay = runtime.preview_agent("editable", request).await.unwrap();
    assert_eq!(replay.run.id, preview.run.id);
    assert_eq!(
        snapshot(&path, &preview.run.id).await["delegates"],
        json!([first])
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "published",
            thread.id,
            Target::new(TargetKind::Agent, "editable").with_version(published.version),
            json!("hello"),
        ))
        .await
        .unwrap();
    assert_eq!(
        snapshot(&path, &run.id).await["delegates"],
        json!(original.delegates)
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
