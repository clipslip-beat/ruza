use super::{WorkingMemoryTarget, recall};
use crate::retrieval::{
    Embedder, RetrievalRef, RetrievalSnapshot, decode_vector, embedding_batches, encode_vector,
};
use crate::{Error, Message, Result, Runtime, StartRun, Thread};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::{HashMap, HashSet};

/// Text sent to the embedding model for a prompt or a message; longer text is represented by its
/// beginning. People decide how much they write, so length must never make a thread unusable.
const MAX_EMBEDDED_BYTES: usize = 16 * 1024;

/// Automatic semantic recall policy for committed messages; `model_id` and `version` pin the index identity.
/// Up to 1000 candidates, 100 hits, and 100,000 Unicode characters.
///
/// Of the `top_k` closest messages, those that do not fit are left out and counted in
/// [`MessageRecallSnapshot::over_budget`]: `max_chars` limits their text, and together with working
/// memory and other retrieved text they may take 16 KiB, encoded as JSON. Messages without text are
/// never recalled.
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
    /// Close messages left out because they did not fit.
    #[serde(default)]
    pub over_budget: usize,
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
    let Some(query) = embedded_text(&request.input) else {
        // Nothing to compare with, such as an image without words.
        return Ok(PreparedRunRecall {
            document: None,
            message: None,
        });
    };
    let doc_fut = async {
        if let Some((policy, embedder)) = runtime.inner.registry.semantic_recall() {
            let mut prepared = recall::prepare_semantic_recall(policy, embedder, &query).await?;
            prepared.rank_ahead(runtime, &request.thread_id).await;
            Ok::<_, Error>(Some(prepared))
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

/// The text that stands for `content` in the index, or `None` when it has no words.
fn embedded_text(content: &serde_json::Value) -> Option<String> {
    let (mut text, images) = super::plain_text(content);
    if text.trim().is_empty() || images > 0 && text.replace("[image]", "").trim().is_empty() {
        return None;
    }
    text.truncate(text.floor_char_boundary(MAX_EMBEDDED_BYTES));
    Some(text)
}

async fn prepare_messages(
    runtime: &Runtime,
    thread_id: &crate::ThreadId,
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
           AND json_extract(m.data,'$.withheld') IS NULL \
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
    let usable = |embedding: &[f64]| {
        let embedding = recall::normalized(embedding)?;
        if embedding.len() != vector.len() {
            return Err(Error::Conflict(
                "message index embedding dimension mismatch".into(),
            ));
        }
        Ok(embedding)
    };
    let mut candidates = Vec::with_capacity(rows.len());
    // Messages without an embedding yet: their place among the candidates, and the text to embed.
    let mut missing = Vec::new();
    let mut missing_texts = Vec::new();
    for row in rows {
        let message: Message = crate::runtime::decode(row.get(0))?;
        if let Some(raw) = row.get::<Option<&[u8]>, _>(1) {
            candidates.push((message, usable(&decode_vector(raw)?)?));
        } else if let Some(text) = embedded_text(&message.content) {
            missing.push(candidates.len());
            missing_texts.push(text);
            candidates.push((message, Vec::new()));
        }
    }
    // Each batch is saved, whole, as soon as it arrives. A long thread that recalls for the first
    // time needs many requests, and one that fails must not make the next attempt start over.
    let mut missing = missing.into_iter();
    for texts in embedding_batches(&missing_texts) {
        let embeddings = embedder.embed_batch(texts).await?;
        if embeddings.len() != texts.len() {
            return Err(Error::Internal(
                "message embedding batch count mismatch".into(),
            ));
        }
        let mut indexed = Vec::with_capacity(embeddings.len());
        for (raw, index) in embeddings.iter().zip(missing.by_ref()) {
            let (message, embedding) = &mut candidates[index];
            *embedding = usable(raw)?;
            indexed.push((message.id.clone(), encode_vector(raw)?));
        }
        let mut tx = runtime.write_tx().await?;
        for (id, embedding) in indexed {
            sqlx::query("INSERT INTO message_embeddings(message_id,model_id,policy_version,embedding) VALUES(?,?,?,?) ON CONFLICT DO NOTHING")
                .bind(id).bind(&policy.model_id).bind(&policy.version).bind(embedding).execute(tx.db()).await?;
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
/// Recalled messages take at most `max_bytes` once encoded, less what document recall uses.
pub(crate) async fn freeze_run_recall(
    db: &mut sqlx::SqliteConnection,
    thread: &Thread,
    prepared: &PreparedRunRecall,
    history: &[Message],
    max_bytes: usize,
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
        let mut closest = Vec::with_capacity(prepared.policy.top_k.min(scored.len()));
        let batch_size = prepared.policy.top_k.max(1);
        for batch in scored.chunks(batch_size) {
            if closest.len() >= prepared.policy.top_k {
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
                if closest.len() >= prepared.policy.top_k {
                    break;
                }
                let Some(current) = verified.get(&candidate.message.id) else {
                    continue;
                };
                if current != candidate.message {
                    continue;
                }
                closest.push(MessageRecallHit {
                    message: candidate.message.clone(),
                    model_id: prepared.policy.model_id.clone(),
                    index_version: prepared.policy.version.clone(),
                    score: candidate.score,
                });
            }
        }
        let mut remaining = prepared.policy.max_chars;
        let mut remaining_bytes =
            max_bytes.saturating_sub(crate::runtime::encode(&retrieval)?.len());
        let mut over_budget = 0;
        let mut hits = Vec::with_capacity(closest.len());
        for mut hit in closest {
            let (text, images) = super::plain_text(&hit.message.content);
            if images > 0 {
                // The snapshot records what the model was given, not another copy of the image.
                hit.message.content = text.clone().into();
            }
            let chars = text.chars().count();
            let entry = RetrievalSnapshot {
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
            };
            // One more for the comma between entries.
            let bytes = crate::runtime::encode(&entry)?.len() + 1;
            if chars > remaining || bytes > remaining_bytes {
                over_budget += 1;
                continue;
            }
            remaining -= chars;
            remaining_bytes -= bytes;
            retrieval.push(entry);
            hits.push(hit);
        }
        Some(MessageRecallSnapshot {
            policy: prepared.policy.clone(),
            hits,
            over_budget,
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
    async fn insert(
        runtime: &Runtime,
        thread: &Thread,
        id: &str,
        content: impl Into<serde_json::Value>,
    ) -> Message {
        let message = Message {
            id: id.into(),
            thread_id: thread.id.clone(),
            run_id: format!("old-{id}").into(),
            role: "user".into(),
            content: content.into(),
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
            16 * 1024,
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
    /// Fails the request with the given number; records how many texts each request carried.
    struct FlakyEmbedder {
        fails: usize,
        batches: std::sync::Mutex<Vec<usize>>,
    }
    impl Embedder for FlakyEmbedder {
        fn model_id(&self) -> &str {
            "test/message-v1"
        }
        fn embed<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<f64>>> + Send + 'a>> {
            Box::pin(async { Ok(vec![1.0, 0.0]) })
        }
        fn embed_batch<'a>(
            &'a self,
            texts: &'a [String],
        ) -> crate::retrieval::EmbedBatchFuture<'a> {
            let mut batches = self.batches.lock().unwrap();
            batches.push(texts.len());
            let failed = batches.len() == self.fails;
            Box::pin(async move {
                if failed {
                    return Err(Error::Internal("busy".into()));
                }
                Ok(vec![vec![0.0, 1.0]; texts.len()])
            })
        }
    }
    #[tokio::test]
    async fn a_failed_request_does_not_lose_the_embeddings_already_made() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        for index in 0..150 {
            insert(&runtime, &thread, &format!("m-{index:03}"), "hello").await;
        }
        let mut policy = policy(WorkingMemoryTarget::Thread);
        policy.max_messages = 1000;
        let embedder = FlakyEmbedder {
            fails: 3,
            batches: Default::default(),
        };
        let prepare = || prepare_messages(&runtime, &thread.id, &policy, &embedder, "hi");
        assert!(prepare().await.is_err());
        let prepared = prepare().await.unwrap();
        assert_eq!(*embedder.batches.lock().unwrap(), [64, 64, 22, 22]);
        let ids: Vec<_> = prepared
            .candidates
            .iter()
            .map(|(message, embedding)| {
                assert_eq!(embedding, &[0.0, 1.0]);
                message.id.clone()
            })
            .collect();
        assert_eq!(ids.len(), 150);
        assert!(ids.is_sorted(), "{ids:?}");
    }
    #[tokio::test]
    async fn close_messages_that_do_not_fit_are_left_out_and_counted() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        insert(&runtime, &thread, "a-long", "猫".repeat(101)).await;
        insert(&runtime, &thread, "b-short", "猫喜欢睡觉").await;
        let picture = serde_json::json!([
            {"type": "text", "text": "猫"},
            {"type": "image", "data": "QUJD".repeat(1_000), "media_type": "image/png"},
        ]);
        insert(&runtime, &thread, "b-picture", picture).await;
        insert(&runtime, &thread, "c-blank", " ").await;
        insert(&runtime, &thread, "d-other", "狗").await;
        let embedder = CountingEmbedder(AtomicUsize::new(0));
        let mut policy = policy(WorkingMemoryTarget::Thread);
        policy.top_k = 3;
        let prepared = prepare_messages(&runtime, &thread.id, &policy, &embedder, "猫")
            .await
            .unwrap();
        assert_eq!(prepared.candidates.len(), 4, "a blank message has no index");
        let prepared = PreparedRunRecall {
            document: None,
            message: Some(prepared),
        };
        let mut tx = runtime.write_tx().await.unwrap();
        let (retrieval, audit) = freeze_run_recall(tx.db(), &thread, &prepared, &[], 16 * 1024)
            .await
            .unwrap();
        // The three closest are the cat messages; the dog does not take the place of the long one.
        let snapshot: MessageRecallSnapshot =
            serde_json::from_value(audit["message"].clone()).unwrap();
        assert_eq!(snapshot.over_budget, 1);
        let hits: Vec<_> = snapshot
            .hits
            .iter()
            .map(|hit| (hit.message.id.as_str(), hit.message.content.as_str()))
            .collect();
        // Neither the model nor the snapshot gets a copy of the image data.
        assert_eq!(
            hits,
            [
                ("b-picture", Some("猫\n[image]")),
                ("b-short", Some("猫喜欢睡觉"))
            ]
        );
        let texts: Vec<_> = retrieval.iter().map(|entry| entry.text.as_str()).collect();
        assert_eq!(texts, ["猫\n[image]", "猫喜欢睡觉"]);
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
            16 * 1024,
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
        // An input that was refused, or never got a verdict, is not recalled.
        sqlx::query("UPDATE messages SET data=json_set(data,'$.withheld',json('{\"node\":1}')) WHERE id='three'")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        let windowed = prepare_messages(&runtime, &thread.id, &selected, &embedder, "猫")
            .await
            .unwrap();
        assert_eq!(windowed.candidates.len(), 2);
        assert_eq!(windowed.candidates[0].0.id, "one");
        assert_eq!(windowed.candidates[1].0.id, "two");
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
