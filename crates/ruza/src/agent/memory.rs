//! The built-in working memory tool updates this run's private view; other runs continue using their own frozen context.
use crate::{Error, Result, memory::MemoryScope};
use sqlx::Row;

/// Validate the new context before CAS so we don't succeed in updating memory only to find the next turn unusable.
/// Returns the view to be written; the caller persists it only after the same-transaction CAS succeeds.
pub(super) async fn prepare_memory_view(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
    scope: &MemoryScope,
    revision: u64,
    content: &str,
) -> Result<String> {
    let row =
        sqlx::query("SELECT memory_snapshot,retrieval_snapshot FROM run_contexts WHERE run_id=?")
            .bind(run_id)
            .fetch_one(&mut *db)
            .await?;
    let stored: Option<String> = row.get(0);
    let retrieval: Option<String> = row.get(1);
    let mut entries: Vec<serde_json::Value> = stored
        .as_deref()
        .map(crate::runtime::decode)
        .transpose()?
        .unwrap_or_default();
    let (kind, id) = match &scope.thread_id {
        Some(id) => ("thread", id.as_str()),
        None => ("resource", scope.resource_id.as_str()),
    };
    if let Some(entry) = entries
        .iter_mut()
        .find(|entry| entry["scope_kind"] == kind && entry["scope_id"] == *id)
    {
        // Only replace the facts written in this call, preserving the full policy frozen at admission.
        let object = entry
            .as_object_mut()
            .ok_or_else(|| Error::Conflict("working memory view must be an object".into()))?;
        object.insert("revision".into(), serde_json::json!(revision));
        object.insert("content".into(), serde_json::json!(content));
    } else {
        entries.push(serde_json::json!({
            "scope_kind": kind, "scope_id": id, "revision": revision, "content": content
        }));
        entries.sort_by(|left, right| {
            left["scope_kind"]
                .as_str()
                .cmp(&right["scope_kind"].as_str())
        });
    }
    let updated = crate::runtime::encode(&entries)?;
    super::context_documents(Some(&updated), retrieval.as_deref())?;
    Ok(updated)
}
