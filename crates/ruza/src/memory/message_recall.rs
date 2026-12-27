use super::{WorkingMemoryTarget, recall};
use crate::retrieval::{Embedder, RetrievalRef, RetrievalSnapshot};
use crate::{Error, Message, Result, Runtime, StartRun, Thread};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::{HashMap, HashSet};

/// Automatic semantic recall policy for committed messages; `model_id` and `version` pin the index identity.
/// Up to 1000 candidates, 100 hits, and 100,000 Unicode characters.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MessageRecallPolicy {
    pub id: String,
    pub version: String,
    pub model_id: String,
    pub target: WorkingMemoryTarget,
    pub top_k: usize,
    pub max_chars: usize,
    pub max_messages: usize,
}
impl MessageRecallPolicy {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty()
            || self.id.len() > 256
            || self.version.trim().is_empty()
            || self.version.len() > 256
            || self.model_id.trim().is_empty()
            || self.model_id.len() > 1024
            || !(1..=100).contains(&self.top_k)
            || !(1..=100_000).contains(&self.max_chars)
            || !(1..=1000).contains(&self.max_messages)
        {
            return Err(Error::Invalid("invalid message recall policy: ID/version <= 256 bytes, model <= 1024 bytes, top_k 1-100, max_chars 1-100000, max_messages 1-1000".into()));
        }
        Ok(())
    }
}

/// Hits preserve full message identity and raw text so recovery never re-reads mutable indexes.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MessageRecallHit {
    pub message: Message,
    pub model_id: String,
    pub index_version: String,
    pub score: f64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MessageRecallSnapshot {
    pub policy: MessageRecallPolicy,
    pub hits: Vec<MessageRecallHit>,
}
pub(crate) struct PreparedRunRecall {
    document: Option<recall::PreparedSemanticRecall>,
    message: Option<PreparedMessageRecall>,
}
struct PreparedMessageRecall {
    policy: MessageRecallPolicy,
    vector: Vec<f64>,
    candidates: Vec<(Message, Vec<f64>)>,
}

/// All network calls run outside the admission write transaction; committed indexes are reused, and the current request is not indexed.
pub(crate) async fn prepare_run_recall(
    runtime: &Runtime,
    request: &StartRun,
) -> Result<PreparedRunRecall> {
    let query = request
        .input
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| request.input.to_string());
    let doc_fut = async {
        if let Some((policy, embedder)) = runtime.inner.registry.semantic_recall() {
            Ok::<_, Error>(Some(
                recall::prepare_semantic_recall(policy, embedder, &query).await?,
            ))
        } else {
            Ok(None)
        }
    };
    let msg_fut = async {
        if let Some((policy, embedder)) = runtime.inner.registry.message_recall() {
            Ok::<_, Error>(Some(
                prepare_messages(runtime, &request.thread_id, policy, embedder, &query).await?,
            ))
        } else {
            Ok(None)
        }
    };
    let (document, message) = tokio::try_join!(doc_fut, msg_fut)?;
    Ok(PreparedRunRecall { document, message })
}

async fn prepare_messages(
    runtime: &Runtime,
    thread_id: &str,
    policy: &MessageRecallPolicy,
    embedder: &dyn Embedder,
    query: &str,
) -> Result<PreparedMessageRecall> {
    policy.validate()?;
    if embedder.model_id() != policy.model_id {
        return Err(Error::Conflict(
            "message recall embedding model mismatch".into(),
        ));
    }
    if query.trim().is_empty() || query.len() > 16 * 1024 {
        return Err(Error::Invalid(
            "message recall query must be 1-16384 bytes".into(),
        ));
    }
    // Auto-created new threads have no history; do not expand retrieval to other resources.
    let raw: Option<String> = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
        .bind(thread_id)
        .fetch_optional(&runtime.inner.pool)
        .await?;
    let Some(raw) = raw else {
        return Ok(PreparedMessageRecall {
            policy: policy.clone(),
            vector: Vec::new(),
            candidates: Vec::new(),
        });
    };
    let thread: Thread = crate::runtime::decode(&raw)?;
    let resource = policy.target == WorkingMemoryTarget::Resource;
    let mut rows = sqlx::query(
        "SELECT m.data,e.embedding FROM messages m JOIN threads t ON t.id=m.thread_id \
         LEFT JOIN message_embeddings e ON e.message_id=m.id AND e.model_id=? AND e.policy_version=? \
         WHERE json_extract(m.data,'$.role') IN ('user','assistant') \
           AND ((?=0 AND m.thread_id=?) OR (?=1 AND json_extract(t.data,'$.resource_id')=?)) \
         ORDER BY m.rowid DESC LIMIT ?",
    )
    .bind(&policy.model_id)
    .bind(&policy.version)
    .bind(resource)
    .bind(thread_id)
    .bind(resource)
    .bind(&thread.resource_id)
    .bind(policy.max_messages as i64)
    .fetch_all(&runtime.inner.pool)
    .await?;
    rows.reverse();
    let vector = recall::normalized(&embedder.embed(query).await?)?;
    enum CandidateSlot {
        Cached(Message, Vec<f64>),
        Missing(Message, usize),
    }
    let mut slots = Vec::with_capacity(rows.len());
    let mut missing_texts = Vec::new();
    for row in rows {
        let message: Message = crate::runtime::decode(row.get(0))?;
        if !matches!(message.role.as_str(), "user" | "assistant") {
            continue;
        }
        let cached: Option<String> = row.get(1);
        if let Some(raw) = cached {
            slots.push(CandidateSlot::Cached(message, serde_json::from_str(&raw)?));
        } else {
            let text = message
                .content
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| message.content.to_string());
            if text.len() > 100_000 {
                return Err(Error::Invalid(
                    "message to index cannot exceed 100000 bytes".into(),
                ));
            }
            let idx = missing_texts.len();
            missing_texts.push(text);
            slots.push(CandidateSlot::Missing(message, idx));
        }
    }
    let embedded_batch = if missing_texts.is_empty() {
        Vec::new()
    } else {
        let batch = embedder.embed_batch(&missing_texts).await?;
        if batch.len() != missing_texts.len() {
            return Err(Error::Internal(
                "message embedding batch count mismatch".into(),
            ));
        }
        batch
    };
    let mut candidates = Vec::with_capacity(slots.len());
    let mut indexed = Vec::with_capacity(embedded_batch.len());
    for slot in slots {
        let (message, raw_embedding) = match slot {
            CandidateSlot::Cached(message, embedding) => (message, embedding),
            CandidateSlot::Missing(message, idx) => {
                let embedding = embedded_batch[idx].clone();
                indexed.push((message.id.clone(), serde_json::to_string(&embedding)?));
                (message, embedding)
            }
        };
        let embedding = recall::normalized(&raw_embedding)?;
        if embedding.len() != vector.len() {
            return Err(Error::Conflict(
                "message index embedding dimension mismatch".into(),
            ));
        }
        candidates.push((message, embedding));
    }
    // Publish indexes in a short transaction after network computation; never publish partial batches on failure.
    if !indexed.is_empty() {
        let mut tx = runtime.write_tx().await?;
        for (id, vector) in indexed {
            sqlx::query("INSERT INTO message_embeddings(message_id,model_id,policy_version,embedding) VALUES(?,?,?,?) ON CONFLICT DO NOTHING")
                .bind(id).bind(&policy.model_id).bind(&policy.version).bind(vector).execute(tx.db()).await?;
        }
        tx.commit().await?;
    }
    Ok(PreparedMessageRecall {
        policy: policy.clone(),
        vector,
        candidates,
    })
}

/// Final admission transaction re-verifies message records and ownership, excluding messages already in the history window.
pub(crate) async fn freeze_run_recall(
    db: &mut sqlx::SqliteConnection,
    thread: &Thread,
    prepared: &PreparedRunRecall,
    history: &[Message],
) -> Result<(Vec<RetrievalSnapshot>, serde_json::Value)> {
    let mut retrieval = Vec::new();
    let document = if let Some(prepared) = &prepared.document {
        let snapshot = recall::recall_in_tx(db, thread, prepared).await?;
        retrieval.extend(snapshot.hits.clone());
        Some(snapshot)
    } else {
        None
    };
    let message = if let Some(prepared) = &prepared.message {
        struct ScoredCandidate<'a> {
            message: &'a Message,
            score: f64,
        }
        let excluded: HashSet<&str> = history.iter().map(|m| m.id.as_str()).collect();
        let mut scored: Vec<ScoredCandidate<'_>> = prepared
            .candidates
            .iter()
            .filter(|(message, _)| {
                !excluded.contains(message.id.as_str())
                    && (prepared.policy.target != WorkingMemoryTarget::Thread
                        || message.thread_id == thread.id)
            })
            .map(|(message, vector)| {
                let score = vector
                    .iter()
                    .zip(&prepared.vector)
                    .map(|(a, b)| a * b)
                    .sum();
                ScoredCandidate { message, score }
            })
            .collect();
        scored.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.message.id.cmp(&b.message.id))
        });
        let mut hits = Vec::with_capacity(prepared.policy.top_k.min(scored.len()));
        let batch_size = prepared.policy.top_k.max(1);
        for batch in scored.chunks(batch_size) {
            if hits.len() >= prepared.policy.top_k {
                break;
            }
            let placeholders = std::iter::repeat_n("?", batch.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT m.id,m.data FROM messages m JOIN threads t ON t.id=m.thread_id \
                 WHERE json_extract(t.data,'$.resource_id')=? AND m.id IN ({placeholders})"
            );
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(&thread.resource_id);
            for candidate in batch {
                query = query.bind(&candidate.message.id);
            }
            let rows = query.fetch_all(&mut *db).await?;
            let mut verified = HashMap::with_capacity(rows.len());
            for row in rows {
                let id: String = row.get(0);
                let current: Message = crate::runtime::decode(row.get(1))?;
                verified.insert(id, current);
            }
            for candidate in batch {
                if hits.len() >= prepared.policy.top_k {
                    break;
                }
                let Some(current) = verified.get(&candidate.message.id) else {
                    continue;
                };
                if current != candidate.message {
                    continue;
                }
                hits.push(MessageRecallHit {
                    message: candidate.message.clone(),
                    model_id: prepared.policy.model_id.clone(),
                    index_version: prepared.policy.version.clone(),
                    score: candidate.score,
                });
            }
        }
        let mut chars = 0usize;
        for hit in &hits {
            let text = hit
                .message
                .content
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| hit.message.content.to_string());
            chars += text.chars().count();
            if chars > prepared.policy.max_chars {
                return Err(Error::Invalid(
                    "message recall body exceeds max_chars budget".into(),
                ));
            }
            retrieval.push(RetrievalSnapshot {
                reference: RetrievalRef {
                    scope: super::MemoryScope {
                        resource_id: thread.resource_id.clone(),
                        thread_id: Some(hit.message.thread_id.clone()),
                    },
                    source_id: hit.message.id.clone(),
                    version: 1,
                    chunk_index: 0,
                },
                mode: "message".into(),
                text,
                metadata: Default::default(),
            });
        }
        Some(MessageRecallSnapshot {
            policy: prepared.policy.clone(),
            hits,
        })
    } else {
        None
    };
    Ok((
        retrieval,
        serde_json::json!({"document":document,"message":message}),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Registry;
    use std::{
        future::Future,
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
    };
    struct CountingEmbedder(AtomicUsize);
    impl Embedder for CountingEmbedder {
        fn model_id(&self) -> &str {
            "test/message-v1"
        }
        fn embed<'a>(
            &'a self,
            text: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<f64>>> + Send + 'a>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(if text.contains('猫') {
                    vec![1.0, 0.0]
                } else {
                    vec![0.0, 1.0]
                })
            })
        }
    }
    fn policy(target: WorkingMemoryTarget) -> MessageRecallPolicy {
        MessageRecallPolicy {
            id: "messages".into(),
            version: "v1".into(),
            model_id: "test/message-v1".into(),
            target,
            top_k: 2,
            max_chars: 100,
            max_messages: 10,
        }
    }
    async fn insert(runtime: &Runtime, thread: &Thread, id: &str, text: &str) -> Message {
        let message = Message {
            id: id.into(),
            thread_id: thread.id.clone(),
            run_id: format!("old-{id}"),
            role: "user".into(),
            content: serde_json::json!(text),
            created_at: "2026-11-13T00:00:00Z".into(),
        };
        sqlx::query("INSERT INTO messages(id,thread_id,data) VALUES(?,?,?)")
            .bind(id)
            .bind(&thread.id)
            .bind(serde_json::to_string(&message).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        message
    }
    #[tokio::test]
    async fn message_index_is_scoped_idempotent_and_excludes_window() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let first = runtime
            .create_thread(None, Some("alice".into()))
            .await
            .unwrap();
        let sibling = runtime
            .create_thread(None, Some("alice".into()))
            .await
            .unwrap();
        let outsider = runtime
            .create_thread(None, Some("bob".into()))
            .await
            .unwrap();
        let window = insert(&runtime, &first, "message-window", "狗").await;
        let recalled = insert(&runtime, &sibling, "message-recalled", "猫喜欢睡觉").await;
        insert(&runtime, &outsider, "message-private", "猫的机密").await;
        let embedder = CountingEmbedder(AtomicUsize::new(0));
        let policy = policy(WorkingMemoryTarget::Resource);
        let prepared = prepare_messages(&runtime, &first.id, &policy, &embedder, "猫")
            .await
            .unwrap();
        assert_eq!(embedder.0.load(Ordering::SeqCst), 3);
        assert_eq!(prepared.candidates.len(), 2);
        let prepared = prepare_messages(&runtime, &first.id, &policy, &embedder, "猫")
            .await
            .unwrap();
        assert_eq!(embedder.0.load(Ordering::SeqCst), 4);
        let mut tx = runtime.write_tx().await.unwrap();
        let (hits, audit) = freeze_run_recall(
            tx.db(),
            &first,
            &PreparedRunRecall {
                document: None,
                message: Some(prepared),
            },
            &[window],
        )
        .await
        .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].text, "猫喜欢睡觉");
        let snapshot: MessageRecallSnapshot =
            serde_json::from_value(audit["message"].clone()).unwrap();
        assert_eq!(snapshot.hits[0].message, recalled);
        assert_eq!(snapshot.hits[0].index_version, "v1");
        drop(tx);
        drop(runtime);
        crate::workspace_files::wait_for_release(&path).await;
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM message_embeddings")
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(
            serde_json::from_value::<MessageRecallSnapshot>(audit["message"].clone()).unwrap(),
            snapshot
        );
        assert_eq!(
            snapshot.hits[0].message.content,
            serde_json::json!("猫喜欢睡觉")
        );
        // Frozen content deserializes directly without registering or calling an embedding model.
    }
    #[tokio::test]
    async fn message_recall_checks_thread_scope_limits_and_mutated_original() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let original = insert(&runtime, &thread, "one", "猫").await;
        let embedder = CountingEmbedder(AtomicUsize::new(0));
        let selected = policy(WorkingMemoryTarget::Thread);
        let prepared = prepare_messages(&runtime, &thread.id, &selected, &embedder, "猫")
            .await
            .unwrap();
        let mut updated = original;
        updated.content = serde_json::json!("changed");
        sqlx::query("UPDATE messages SET data=? WHERE id=?")
            .bind(serde_json::to_string(&updated).unwrap())
            .bind("one")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        let mut tx = runtime.write_tx().await.unwrap();
        let (hits, _) = freeze_run_recall(
            tx.db(),
            &thread,
            &PreparedRunRecall {
                document: None,
                message: Some(prepared),
            },
            &[],
        )
        .await
        .unwrap();
        assert!(hits.is_empty());
        drop(tx);
        insert(&runtime, &thread, "two", "狗").await;
        insert(&runtime, &thread, "three", "猫喜欢阳光").await;
        let tool_msg = Message {
            id: "tool-ignored".into(),
            thread_id: thread.id.clone(),
            run_id: "old-tool".into(),
            role: "tool".into(),
            content: serde_json::json!("ignored tool output"),
            created_at: "2026-11-13T00:00:01Z".into(),
        };
        sqlx::query("INSERT INTO messages(id,thread_id,data) VALUES(?,?,?)")
            .bind(&tool_msg.id)
            .bind(&thread.id)
            .bind(serde_json::to_string(&tool_msg).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        let mut selected = selected;
        selected.max_messages = 2;
        let windowed = prepare_messages(&runtime, &thread.id, &selected, &embedder, "猫")
            .await
            .unwrap();
        assert_eq!(windowed.candidates.len(), 2);
        assert_eq!(windowed.candidates[0].0.id, "two");
        assert_eq!(windowed.candidates[1].0.id, "three");
        selected.max_messages = 0;
        assert!(
            prepare_messages(&runtime, &thread.id, &selected, &embedder, "猫")
                .await
                .is_err()
        );
        selected.max_messages = 2;
        selected.model_id = "wrong".into();
        assert!(
            prepare_messages(&runtime, &thread.id, &selected, &embedder, "猫")
                .await
                .is_err()
        );
    }
}
