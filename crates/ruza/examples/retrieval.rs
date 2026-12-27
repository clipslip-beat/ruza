//! Vector retrieval example using OpenAI embeddings (`text-embedding-3-small`).
//!
//! Requires `OPENAI_API_KEY` to be set in the environment before running:
//! `OPENAI_API_KEY=sk-... cargo run -p ruza --example retrieval`

use ruza::{Registry, Runtime, memory::MemoryScope, retrieval::ModelEmbedder};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = rig_core::providers::openai::OpenAI::from_env()?;
    let embedder = ModelEmbedder::from_rig(
        "openai/text-embedding-3-small",
        client.embedding("text-embedding-3-small", None).erase(),
    );
    let dir = tempfile::tempdir()?;
    let runtime = Runtime::open(dir.path().join("retrieval.sqlite"), Registry::new()).await?;
    let thread = runtime.create_thread(None, Some("example".into())).await?;
    let scope = MemoryScope {
        resource_id: thread.resource_id,
        thread_id: Some(thread.id),
    };
    runtime
        .ingest_text(
            &scope,
            "guide",
            "Ruza uses SQLite to store workspaces.",
            200,
            &embedder,
        )
        .await?;
    for hit in runtime
        .search(&scope, "How are workspaces stored?", 3, &embedder)
        .await?
    {
        println!("{}:{} {}", hit.source_id, hit.version, hit.text);
    }
    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
