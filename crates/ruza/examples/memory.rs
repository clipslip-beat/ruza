//! Working memory, the built-in memory tool and observation notes, with an offline model:
//! `cargo run --locked -p ruza --example memory`.

use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
    memory::{
        MemoryScope, NewObservation, ObservationMemoryConfig, ObservationQuery, WorkingMemoryTarget,
    },
};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let mut registry = Registry::new();
    // `ruza_memory_update@1` rewrites thread-scoped working memory with a compare-and-swap
    // revision. The write commits in the same transaction as the tool call; `false` means the
    // tool runs without approval.
    registry.register_working_memory_tool(WorkingMemoryTarget::Thread, false)?;
    // Successful direct Agent runs also keep short extractive notes for later runs in the thread.
    registry.set_observation_memory(ObservationMemoryConfig::default())?;

    // Offline scripted model: the first turn saves a preference, the second one replies.
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call(
                "remember",
                "ruza_memory_update",
                json!({"expected_revision": 0, "content": "Prefers metric units."}),
            ),
            ScriptedTurn::text("Noted: metric units from now on."),
        ],
    };
    registry.register_agent(
        AgentDefinition::new("assistant", "1", model)
            .with_instructions("Keep the user's lasting preferences in working memory.")
            .with_tools(["ruza_memory_update"]),
    )?;

    let directory = tempfile::tempdir()?;
    let runtime = Runtime::open(directory.path().join("memory.sqlite"), registry).await?;
    // Threads belong to a resource (for example a user); resource-scoped memory spans its threads.
    let thread = runtime.create_thread(None, Some("user-42".into())).await?;
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };

    let run = runtime
        .generate_agent(StartRun::new(
            "remember-units",
            &thread.id,
            Target::new(TargetKind::Agent, "assistant"),
            json!("Please use metric units."),
        ))
        .await?;
    if run.status != RunStatus::Success {
        return Err(ruza::Error::Internal(
            "the agent run did not succeed".into(),
        ));
    }

    // The model's write is visible to the host and to every later run in this thread.
    let memory = runtime
        .get_working_memory(&scope)
        .await?
        .ok_or_else(|| ruza::Error::Internal("working memory was not written".into()))?;
    println!("working memory r{}: {}", memory.revision, memory.content);

    // Host updates use the same compare-and-swap rule: a stale revision returns a conflict.
    let updated = runtime
        .update_working_memory(
            &scope,
            memory.revision,
            "Prefers metric units. Writes in English.",
        )
        .await?;
    println!("working memory r{}: {}", updated.revision, updated.content);
    let stale = runtime
        .update_working_memory(&scope, memory.revision, "lost update")
        .await;
    println!("stale write rejected: {}", stale.is_err());

    // Hosts can also add their own observations next to the automatic notes.
    runtime
        .add_observation(NewObservation {
            scope: scope.clone(),
            category: "preference".into(),
            importance: 3,
            content: "Asked for metric units in the first conversation.".into(),
            source_run_id: Some(run.id.clone()),
        })
        .await?;
    let notes = runtime
        .list_observations(&ObservationQuery {
            scope,
            status: None,
            category: None,
            limit: 10,
        })
        .await?;
    for note in notes {
        println!("observation [{}]: {}", note.category, note.content);
    }

    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
