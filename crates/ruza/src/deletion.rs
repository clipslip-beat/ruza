//! Deleting threads for good, with everything their runs left behind.
//!
//! A thread owns its messages and notes, its runs with their events and tool ledger, and the hidden
//! threads of the runs that served it: subagents, background work, titles, summaries, reviews and
//! graders.
//! All of it goes in one transaction. A thread that something still depends on stays: a run that has
//! not ended, a call from another node, a reply on its way to a chat platform.
use crate::{Error, Result, RunId, RunStatus, Runtime, ThreadId};
use sqlx::SqliteConnection;
use std::collections::BTreeSet;

/// What a deletion covers, as JSON arrays for `json_each`.
struct Selection {
    threads: String,
    runs: String,
    tasks: String,
}

/// Rows to delete, in an order that never leaves a reference behind. `?1` are the threads, `?2` the
/// runs and `?3` the tasks. The tables of Code Mode follow their calls by themselves.
const OWNED_ROWS: &[&str] = &[
    "agent_messages WHERE node_instance_id IN (SELECT node_instance_id FROM agent_snapshots WHERE run_id IN (SELECT value FROM json_each(?2)))",
    "agent_snapshots WHERE run_id IN (SELECT value FROM json_each(?2))",
    "agent_attempts WHERE run_id IN (SELECT value FROM json_each(?2))",
    "agent_call_map WHERE run_id IN (SELECT value FROM json_each(?2))",
    "approvals WHERE run_id IN (SELECT value FROM json_each(?2))",
    "tool_suspensions WHERE run_id IN (SELECT value FROM json_each(?2))",
    "resume_requests WHERE run_id IN (SELECT value FROM json_each(?2))",
    "signals WHERE run_id IN (SELECT value FROM json_each(?2))",
    "waits WHERE run_id IN (SELECT value FROM json_each(?2))",
    "background_tasks WHERE task_id IN (SELECT value FROM json_each(?3))",
    "tasks WHERE id IN (SELECT value FROM json_each(?3))",
    "invocation_commands WHERE scope IN (SELECT scope FROM inbound_invocations WHERE peer GLOB 'local:*' AND json_extract(data,'$.key.invocation_id') IN (SELECT id FROM child_invocations WHERE parent_run_id IN (SELECT value FROM json_each(?2))))",
    "inbound_invocations WHERE peer GLOB 'local:*' AND json_extract(data,'$.key.invocation_id') IN (SELECT id FROM child_invocations WHERE parent_run_id IN (SELECT value FROM json_each(?2)))",
    "child_invocations WHERE parent_run_id IN (SELECT value FROM json_each(?2))",
    "tool_attempts WHERE call_id IN (SELECT id FROM calls WHERE run_id IN (SELECT value FROM json_each(?2)))",
    "calls WHERE run_id IN (SELECT value FROM json_each(?2))",
    "node_instances WHERE run_id IN (SELECT value FROM json_each(?2))",
    "live_score_jobs WHERE run_id IN (SELECT value FROM json_each(?2))",
    "observation_jobs WHERE run_id IN (SELECT value FROM json_each(?2))",
    "model_replies WHERE run_id IN (SELECT value FROM json_each(?2))",
    "run_budget_members WHERE run_id IN (SELECT value FROM json_each(?2))",
    "run_budgets WHERE root_run_id IN (SELECT value FROM json_each(?2))",
    "workflow_states WHERE run_id IN (SELECT value FROM json_each(?2))",
    "run_contexts WHERE run_id IN (SELECT value FROM json_each(?2))",
    "run_controls WHERE run_id IN (SELECT value FROM json_each(?2))",
    "definitions WHERE run_id IN (SELECT value FROM json_each(?2))",
    "events WHERE run_id IN (SELECT value FROM json_each(?2))",
    "channel_deliveries WHERE thread_id IN (SELECT value FROM json_each(?1))",
    "channel_threads WHERE thread_id IN (SELECT value FROM json_each(?1))",
    "agent_previews WHERE thread_id IN (SELECT value FROM json_each(?1))",
    "thread_inbox WHERE thread_id IN (SELECT value FROM json_each(?1))",
    "thread_jobs WHERE thread_id IN (SELECT value FROM json_each(?1))",
    "message_embeddings WHERE message_id IN (SELECT id FROM messages WHERE thread_id IN (SELECT value FROM json_each(?1)))",
    "messages WHERE thread_id IN (SELECT value FROM json_each(?1))",
    "runs WHERE id IN (SELECT value FROM json_each(?2))",
    "threads WHERE id IN (SELECT value FROM json_each(?1))",
];

/// Rows of memory, by scope: `?1` is its kind and `?2` a JSON array of IDs.
const MEMORY_ROWS: &[&str] = &[
    "working_memory WHERE scope_kind=?1 AND scope_id IN (SELECT value FROM json_each(?2))",
    "observations WHERE scope_kind=?1 AND scope_id IN (SELECT value FROM json_each(?2))",
    "retrieval_fts WHERE rowid IN (SELECT rowid FROM retrieval_chunks WHERE scope_kind=?1 AND scope_id IN (SELECT value FROM json_each(?2)))",
    "retrieval_chunks WHERE scope_kind=?1 AND scope_id IN (SELECT value FROM json_each(?2))",
    "retrieval_documents WHERE scope_kind=?1 AND scope_id IN (SELECT value FROM json_each(?2))",
];

impl Runtime {
    /// Deletes a thread for good, with its messages, notes, documents and runs.
    ///
    /// Notes and documents of the resource, such as what an agent remembers about a person, stay:
    /// see [`Runtime::delete_resource`]. Fails with [`Error::ThreadBusy`] while a run of the thread
    /// or work that it started has not ended, and with [`Error::Conflict`] while something else
    /// depends on the thread.
    ///
    /// The request IDs of deleted runs are free again, so repeating an old request starts a new run.
    /// Backups that an upgrade left next to the database still hold what they held.
    pub async fn delete_thread(&self, id: &ThreadId) -> Result<()> {
        let thread = self.get_thread(id).await?;
        ensure_deletable(&thread.resource_id)?;
        let mut tx = self.write_tx().await?;
        delete(tx.db(), vec![id.clone()], None).await?;
        tx.commit().await?;
        self.write_back_log().await;
        Ok(())
    }

    /// Deletes everything that belongs to a resource, often a user: its threads as
    /// [`Runtime::delete_thread`] does, and what agents remember about it. Returns the number of
    /// threads. Either all of it goes or, when one thread cannot be deleted, nothing.
    pub async fn delete_resource(&self, resource_id: &str) -> Result<u64> {
        ensure_deletable(resource_id)?;
        let mut tx = self.write_tx().await?;
        let threads: Vec<ThreadId> =
            sqlx::query_scalar("SELECT id FROM threads WHERE json_extract(data,'$.resource_id')=?")
                .bind(resource_id)
                .fetch_all(tx.db())
                .await?;
        let count = threads.len() as u64;
        delete(tx.db(), threads, Some(resource_id)).await?;
        tx.commit().await?;
        self.write_back_log().await;
        Ok(count)
    }

    /// The log holds the old pages until it is written back. A reader can prevent that; the next
    /// checkpoint then does it.
    async fn write_back_log(&self) {
        let _ = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&self.inner.queues.writer)
            .await;
    }
}

async fn delete(
    db: &mut SqliteConnection,
    threads: Vec<ThreadId>,
    resource: Option<&str>,
) -> Result<()> {
    let selection = select(db, threads).await?;
    sqlx::query("INSERT INTO retrieval_fts(retrieval_fts,rank) VALUES('secure-delete',1)")
        .execute(&mut *db)
        .await?;
    for rows in OWNED_ROWS {
        sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {rows}")))
            .bind(&selection.threads)
            .bind(&selection.runs)
            .bind(&selection.tasks)
            .execute(&mut *db)
            .await?;
    }
    delete_memory(db, "thread", &selection.threads).await?;
    if let Some(resource) = resource {
        let ids = serde_json::to_string(&[resource])?;
        delete_memory(db, "resource", &ids).await?;
    }
    overwrite_free_pages(db).await
}

/// Fills the pages that hold nothing any more with zeros. Space that is freed inside a page needs no
/// such care: every connection clears it (see `secure_delete` where they are opened).
async fn overwrite_free_pages(db: &mut SqliteConnection) -> Result<()> {
    const PAGES_PER_ROW: i64 = 256;
    let free: i64 = sqlx::query_scalar("PRAGMA freelist_count")
        .fetch_one(&mut *db)
        .await?;
    let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
        .fetch_one(&mut *db)
        .await?;
    sqlx::query("CREATE TABLE free_pages(zeros BLOB)")
        .execute(&mut *db)
        .await?;
    for _ in 0..=free / PAGES_PER_ROW {
        sqlx::query("INSERT INTO free_pages VALUES(zeroblob(?))")
            .bind(PAGES_PER_ROW * page_size)
            .execute(&mut *db)
            .await?;
    }
    sqlx::query("DROP TABLE free_pages").execute(db).await?;
    Ok(())
}

fn ensure_deletable(resource_id: &str) -> Result<()> {
    let kept = ["child:", "experiment:", "judge:", "obsjob:"];
    if kept.iter().any(|prefix| resource_id.starts_with(prefix)) {
        return Err(Error::Conflict(
            "threads of delegated work and evaluations are not deleted on their own".into(),
        ));
    }
    Ok(())
}

async fn delete_memory(db: &mut SqliteConnection, kind: &str, ids: &str) -> Result<()> {
    for rows in MEMORY_ROWS {
        sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {rows}")))
            .bind(kind)
            .bind(ids)
            .execute(&mut *db)
            .await?;
    }
    Ok(())
}

/// The threads with everything they own, unless something still depends on them.
async fn select(db: &mut SqliteConnection, requested: Vec<ThreadId>) -> Result<Selection> {
    let mut threads: BTreeSet<ThreadId> = requested.into_iter().collect();
    loop {
        let known = serde_json::to_string(&threads)?;
        // `;` follows `:` in ASCII, which makes a range of the IDs that start with a run's prefix.
        let owned: Vec<ThreadId> = sqlx::query_scalar(
            "WITH r(id) AS (SELECT id FROM runs WHERE thread_id IN (SELECT value FROM json_each(?1))) \
             SELECT t.id FROM r JOIN threads t ON (t.id>='obsjob:'||r.id||':' AND t.id<'obsjob:'||r.id||';') \
               OR (t.id>='obsjob:run:'||r.id||':' AND t.id<'obsjob:run:'||r.id||';') \
             UNION SELECT t.id FROM thread_jobs j JOIN threads t ON t.id IN ('obsjob:compact:'||j.id,'obsjob:title:'||j.id) \
               WHERE j.thread_id IN (SELECT value FROM json_each(?1)) \
             UNION SELECT judge_thread_id FROM live_score_jobs WHERE judge_thread_id IS NOT NULL AND run_id IN (SELECT id FROM r) \
             UNION SELECT c.thread_id FROM child_invocations p JOIN inbound_invocations i ON i.peer GLOB 'local:*' \
               AND json_extract(i.data,'$.key.invocation_id')=p.id JOIN runs c ON c.id=i.run_id WHERE p.parent_run_id IN (SELECT id FROM r) \
             UNION SELECT c.thread_id FROM background_tasks b JOIN tasks k ON k.id=b.task_id JOIN runs c ON c.id=k.run_id \
               WHERE b.parent_run_id IN (SELECT id FROM r) \
             UNION SELECT c.thread_id FROM run_budget_members m JOIN runs c ON c.id=m.run_id WHERE m.root_run_id IN (SELECT id FROM r)",
        )
        .bind(&known)
        .fetch_all(&mut *db)
        .await?;
        let before = threads.len();
        threads.extend(owned);
        if threads.len() == before {
            break;
        }
    }
    let threads = serde_json::to_string(&threads)?;
    let rows: Vec<(RunId, String)> = sqlx::query_as(
        "SELECT id,json_extract(data,'$.status') FROM runs WHERE thread_id IN (SELECT value FROM json_each(?))",
    )
    .bind(&threads)
    .fetch_all(&mut *db)
    .await?;
    let runs: Vec<&RunId> = rows.iter().map(|(id, _)| id).collect();
    let runs = serde_json::to_string(&runs)?;
    // First what never changes, then what only takes time.
    for (dependents, reason) in [
        (
            "inbound_invocations WHERE run_id IN (SELECT value FROM json_each(?2)) AND peer NOT GLOB 'local:*'",
            "the thread serves a call from another node",
        ),
        (
            "background_tasks b JOIN tasks k ON k.id=b.task_id JOIN runs c ON c.id=k.run_id WHERE c.thread_id IN (SELECT value FROM json_each(?1)) AND b.parent_thread_id NOT IN (SELECT value FROM json_each(?1))",
            "the thread is background work of another thread; delete that one",
        ),
        (
            "judge_reservations WHERE thread_id IN (SELECT value FROM json_each(?1))",
            "the thread belongs to an evaluation",
        ),
    ] {
        refuse_if(db, dependents, reason, &threads, &runs).await?;
    }
    let waiting: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM background_tasks b JOIN tasks k ON k.id=b.task_id WHERE k.enqueue_state='queued' AND b.parent_run_id IN (SELECT value FROM json_each(?)))",
    )
    .bind(&runs)
    .fetch_one(&mut *db)
    .await?;
    if waiting {
        return Err(Error::ThreadBusy);
    }
    for (_, status) in rows {
        let status: RunStatus = serde_json::from_value(status.into())?;
        if !crate::delegation::terminal(&status) {
            return Err(Error::ThreadBusy);
        }
    }
    for (dependents, reason) in [
        (
            "child_invocations WHERE parent_run_id IN (SELECT value FROM json_each(?2)) AND applied=0 AND json_extract(data,'$.history_lost')=0",
            "a delegated call of the thread has not ended",
        ),
        (
            "channel_deliveries WHERE thread_id IN (SELECT value FROM json_each(?1)) AND status IN ('queued','sending')",
            "a reply of the thread is still being delivered",
        ),
    ] {
        refuse_if(db, dependents, reason, &threads, &runs).await?;
    }
    let tasks: Vec<String> = sqlx::query_scalar(
        "SELECT task_id FROM background_tasks WHERE parent_run_id IN (SELECT value FROM json_each(?1)) \
         UNION SELECT id FROM tasks WHERE run_id IN (SELECT value FROM json_each(?1))",
    )
    .bind(&runs)
    .fetch_all(&mut *db)
    .await?;
    Ok(Selection {
        threads,
        runs,
        tasks: serde_json::to_string(&tasks)?,
    })
}

async fn refuse_if(
    db: &mut SqliteConnection,
    dependents: &str,
    reason: &str,
    threads: &str,
    runs: &str,
) -> Result<()> {
    let depends: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS(SELECT 1 FROM {dependents})"
    )))
    .bind(threads)
    .bind(runs)
    .fetch_one(db)
    .await?;
    if depends {
        return Err(Error::Conflict(reason.into()));
    }
    Ok(())
}
