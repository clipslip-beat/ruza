use ruza::{
    Registry, Runtime,
    memory::MemoryScope,
    retrieval::{ChunkOptions, ChunkStrategy, Document, DocumentFormat},
};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("document-example.sqlite");
    let runtime = Runtime::open(db, Registry::new()).await?;
    let thread = runtime.create_thread(None, Some("example".into())).await?;
    let scope = MemoryScope {
        resource_id: thread.resource_id,
        thread_id: Some(thread.id),
    };
    let document = Document {
        source_id: "guide".into(),
        metadata: Default::default(),
        format: DocumentFormat::Markdown,
        content: "# Workspace\n\nRuza uses SQLite to store workspaces.".into(),
    };
    let options = ChunkOptions {
        max_size: 256,
        overlap: 32,
        strategy: ChunkStrategy::Recursive,
    };
    runtime
        .ingest_keyword_document(&scope, &document, options)
        .await?;
    for hit in runtime.search_keywords(&scope, "SQLite", 5).await? {
        println!("{}@{}: {}", hit.source_id, hit.version, hit.text);
    }
    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
