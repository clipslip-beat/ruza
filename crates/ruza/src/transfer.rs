//! Threads as documents: to go on with them on another machine, to hand someone their data, or to
//! try another way from an earlier point.
//!
//! IDs stay the same on every machine. An import can therefore tell a thread that went on elsewhere,
//! which it extends, from one that went on in both places, which it refuses. A fork gets new ones.
use crate::{
    Error, Event, Message, Result, Run, RunId, Runtime, StartRun, Thread, ThreadId,
    agent::activity::TOOL_ACTIVITY_ROLE,
    memory::{
        MemoryScope, WorkingMemory, WorkingMemoryTarget,
        compaction::SUMMARY_ROLE,
        observations::{Observation, ObservationStatus},
    },
    runtime::{IdKind, decode, encode, now, typed_id},
};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use std::collections::{HashMap, HashSet};

const FORMAT: u32 = 1;
/// The roles that messages of an export have, apart from summaries. Results of background work are
/// notes on tools there: only where the work ran can they be told from forged ones.
const ROLES: [&str; 3] = ["user", "assistant", TOOL_ACTIVITY_ROLE];

/// A thread with everything the next run on it reads, and the history that people see.
///
/// It leaves out what belongs to the machine: approvals and attempts of tool calls that are over,
/// request contexts, the files that tools changed, and memory about the resource as a whole.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ThreadExport {
    /// The version of this format.
    pub format: u32,
    pub thread: Thread,
    pub runs: Vec<ExportedRun>,
    /// Without inputs that a processor or reviewer refused, which no model may see.
    pub messages: Vec<Message>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_memory: Option<WorkingMemory>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observations: Vec<Observation>,
    /// Sources of the documents of this thread. Their text is not included: ingest them again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub documents_left_out: Vec<String>,
}

/// A run that has ended, with its events.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExportedRun {
    pub run: Run,
    pub events: Vec<Event>,
}

impl Runtime {
    /// Reads a thread as a document for [`Runtime::import_thread`].
    ///
    /// Fails with [`Error::ThreadBusy`] while a run of the thread, or background work or input that
    /// it waits for, has not ended: that work cannot move.
    pub async fn export_thread(&self, id: &ThreadId) -> Result<ThreadExport> {
        self.read_export(id, true).await
    }

    /// Copies a thread, so that both can go on in different ways. `through` names the last run to
    /// take over; without it, the copy has them all.
    ///
    /// Working memory is copied as it is now, also to an earlier point: it keeps no history. Files
    /// that tools changed stay as they are.
    ///
    /// Fails with [`Error::ThreadBusy`] while something that would be copied has not ended.
    pub async fn fork_thread(&self, id: &ThreadId, through: Option<&RunId>) -> Result<Thread> {
        let mut copy = self.read_export(id, through.is_none()).await?;
        if let Some(through) = through {
            cut(&mut copy, through)?;
        }
        let ended = |it: &ExportedRun| crate::delegation::terminal(&it.run.status);
        if !copy.runs.iter().all(ended) {
            return Err(Error::ThreadBusy);
        }
        rename(&mut copy);
        self.import_thread(copy, None).await
    }

    async fn read_export(&self, id: &ThreadId, settled: bool) -> Result<ThreadExport> {
        let thread = self.get_thread(id).await?;
        ensure_portable(&thread.resource_id)?;
        let mut tx = self.inner.pool.begin().await?;
        if settled {
            ensure_settled(&mut tx, id).await?;
        }
        let mut runs = Vec::new();
        let rows: Vec<String> =
            sqlx::query_scalar("SELECT data FROM runs WHERE thread_id=? ORDER BY rowid")
                .bind(id)
                .fetch_all(&mut *tx)
                .await?;
        for row in rows {
            let mut run: Run = decode(&row)?;
            crate::runtime::project_run(&mut tx, &mut run).await?;
            let events: Vec<String> =
                sqlx::query_scalar("SELECT data FROM events WHERE run_id=? ORDER BY seq")
                    .bind(&run.id)
                    .fetch_all(&mut *tx)
                    .await?;
            let events = events.iter().map(|it| decode(it)).collect::<Result<_>>()?;
            runs.push(ExportedRun { run, events });
        }
        let messages: Vec<String> = sqlx::query_scalar(
            "SELECT data FROM messages WHERE thread_id=? AND json_extract(data,'$.withheld') IS NULL ORDER BY rowid",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        let mut messages: Vec<Message> = messages
            .iter()
            .map(|it| decode(it))
            .collect::<Result<_>>()?;
        for message in &mut messages {
            if message.role == "background_result" {
                let result = std::mem::take(&mut message.content);
                message.content =
                    format!("Background work ended with this result: {result}").into();
                message.role = TOOL_ACTIVITY_ROLE.into();
            }
        }
        let scope = MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: Some(id.clone()),
        };
        let working_memory: Option<(i64, String)> = sqlx::query_as(
            "SELECT revision,content FROM working_memory WHERE scope_kind='thread' AND scope_id=?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let observations = sqlx::query(
            "SELECT id,status,category,importance,content,source_run_id,superseded_by,created_at,updated_at FROM observations WHERE scope_kind='thread' AND scope_id=? ORDER BY rowid",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        let observations = observations
            .iter()
            .map(|row| {
                Ok(Observation {
                    id: row.get("id"),
                    scope: scope.clone(),
                    status: serde_json::from_value(row.get::<String, _>("status").into())?,
                    category: row.get("category"),
                    importance: row.get("importance"),
                    content: row.get("content"),
                    source_run_id: row.get("source_run_id"),
                    superseded_by: row.get("superseded_by"),
                    created_at: row.get("created_at"),
                    updated_at: row.get("updated_at"),
                })
            })
            .collect::<Result<_>>()?;
        let documents_left_out = sqlx::query_scalar(
            "SELECT DISTINCT source_id FROM retrieval_documents WHERE scope_kind='thread' AND scope_id=? AND deleted=0 ORDER BY source_id",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(ThreadExport {
            format: FORMAT,
            thread,
            runs,
            messages,
            working_memory: working_memory.map(|(revision, content)| WorkingMemory {
                scope,
                revision: revision as u64,
                content,
            }),
            observations,
            documents_left_out,
        })
    }

    /// Stores an exported thread under the same ID, for `resource_id` or else for the resource it
    /// had. Runs on it can start right away; what it contains runs nothing by itself.
    ///
    /// A thread that is here already is extended when the export continues it, and keeps its
    /// resource. When it also went on here, nothing changes and the call fails with
    /// [`Error::Conflict`].
    ///
    /// An export is input like any other: whoever wrote it can put words into the mouth of the
    /// assistant, but only on this one thread. The request IDs of its runs do not move along.
    pub async fn import_thread(
        &self,
        export: ThreadExport,
        resource_id: Option<&str>,
    ) -> Result<Thread> {
        check(&export)?;
        let ThreadExport {
            mut thread,
            runs,
            messages,
            working_memory,
            observations,
            ..
        } = export;
        if let Some(resource_id) = resource_id {
            thread.resource_id = resource_id.to_owned();
        }
        ensure_portable(&thread.resource_id)?;
        let mut tx = self.write_tx().await?;
        let db = tx.db();
        let here: Option<String> = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(&thread.id)
            .fetch_optional(&mut *db)
            .await?;
        let mut known_runs = HashSet::new();
        let mut known_messages = 0;
        if let Some(here) = here {
            let here: Thread = decode(&here)?;
            if resource_id.is_some_and(|resource| resource != here.resource_id) {
                return Err(taken());
            }
            ensure_portable(&here.resource_id)?;
            ensure_settled(db, &here.id).await?;
            thread.resource_id = here.resource_id;
            known_runs = sqlx::query_scalar("SELECT id FROM runs WHERE thread_id=?")
                .bind(&thread.id)
                .fetch_all(&mut *db)
                .await?
                .into_iter()
                .collect::<HashSet<RunId>>();
            let known: Vec<String> = sqlx::query_scalar(
                "SELECT id FROM messages WHERE thread_id=? AND json_extract(data,'$.withheld') IS NULL ORDER BY rowid",
            )
            .bind(&thread.id)
            .fetch_all(&mut *db)
            .await?;
            let continues = known.len() <= messages.len()
                && known.iter().zip(&messages).all(|(id, it)| *id == it.id)
                && known_runs
                    .iter()
                    .all(|id| runs.iter().any(|it| it.run.id == *id));
            if !continues {
                return Err(Error::Conflict(
                    "the thread went on here since it was exported, so the two cannot be joined"
                        .into(),
                ));
            }
            known_messages = known.len();
        }
        sqlx::query(
            "INSERT INTO threads(id,data) VALUES (?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
        )
        .bind(&thread.id)
        .bind(encode(&thread)?)
        .execute(&mut *db)
        .await?;
        for ExportedRun { run, events } in runs {
            if known_runs.contains(&run.id) {
                continue;
            }
            // Request IDs are unique in a workspace, and the ones of others stay free.
            let request = StartRun::new(
                format!("import:{}", run.id),
                run.thread_id.clone(),
                run.target.clone(),
                run.input.clone(),
            );
            sqlx::query(
                "INSERT INTO runs(id,request_id,request,thread_id,data) VALUES (?,?,?,?,?)",
            )
            .bind(&run.id)
            .bind(&request.request_id)
            .bind(encode(&request)?)
            .bind(&run.thread_id)
            .bind(encode(&run)?)
            .execute(&mut *db)
            .await
            .map_err(unless_taken)?;
            for event in events {
                sqlx::query("INSERT INTO events(run_id,seq,data) VALUES (?,?,?)")
                    .bind(&run.id)
                    .bind(event.seq as i64)
                    .bind(encode(&event)?)
                    .execute(&mut *db)
                    .await
                    .map_err(unless_taken)?;
            }
        }
        for message in &messages[known_messages..] {
            sqlx::query("INSERT INTO messages(id,thread_id,data) VALUES (?,?,?)")
                .bind(&message.id)
                .bind(&message.thread_id)
                .bind(encode(message)?)
                .execute(&mut *db)
                .await
                .map_err(unless_taken)?;
        }
        if let Some(memory) = working_memory {
            let target = WorkingMemoryTarget::Thread;
            if let Some(policy) = self.inner.registry.bound_working_memory_policy(target)? {
                policy.validate_content(&memory.content)?;
            }
            sqlx::query(
                "INSERT INTO working_memory(scope_kind,scope_id,revision,content) VALUES ('thread',?,?,?) ON CONFLICT(scope_kind,scope_id) DO UPDATE SET revision=excluded.revision,content=excluded.content WHERE excluded.revision>=working_memory.revision",
            )
            .bind(&thread.id)
            .bind(memory.revision as i64)
            .bind(&memory.content)
            .execute(&mut *db)
            .await?;
        }
        for note in observations {
            let stored = sqlx::query(
                "INSERT INTO observations(id,scope_kind,scope_id,status,category,importance,content,source_run_id,superseded_by,embedding,created_at,updated_at) VALUES (?,'thread',?,?,?,?,?,?,?,NULL,?,?) ON CONFLICT(id) DO UPDATE SET status=excluded.status,superseded_by=excluded.superseded_by,updated_at=excluded.updated_at WHERE observations.scope_kind='thread' AND observations.scope_id=excluded.scope_id",
            )
            .bind(&note.id)
            .bind(&thread.id)
            .bind(note.status.as_str())
            .bind(&note.category)
            .bind(note.importance)
            .bind(&note.content)
            .bind(&note.source_run_id)
            .bind(&note.superseded_by)
            .bind(&note.created_at)
            .bind(&note.updated_at)
            .execute(&mut *db)
            .await?;
            if stored.rows_affected() == 0 {
                return Err(taken());
            }
        }
        tx.commit().await?;
        Ok(thread)
    }
}

/// Leaves out what came after a run.
fn cut(export: &mut ThreadExport, through: &RunId) -> Result<()> {
    let last = export.runs.iter().position(|it| it.run.id == *through);
    let last = last.ok_or_else(|| Error::NotFound("the thread has no such run".into()))?;
    export.runs.truncate(last + 1);
    let kept: HashSet<&RunId> = export.runs.iter().map(|it| &it.run.id).collect();
    // A summary names the run that caused it, but may stand behind messages of later ones.
    let said = |it: &Message| it.role != SUMMARY_ROLE && kept.contains(&it.run_id);
    let mut end = export
        .messages
        .iter()
        .rposition(said)
        .map_or(0, |at| at + 1);
    while export
        .messages
        .get(end)
        .is_some_and(|it| it.role == SUMMARY_ROLE)
    {
        end += 1;
    }
    export.observations.retain(|it| {
        it.source_run_id
            .as_ref()
            .is_none_or(|run| kept.contains(run))
    });
    let notes: HashSet<String> = export.observations.iter().map(|it| it.id.clone()).collect();
    for note in &mut export.observations {
        // What replaced it is not known yet at this point.
        if note
            .superseded_by
            .as_ref()
            .is_some_and(|by| !notes.contains(by))
        {
            note.superseded_by = None;
            note.status = ObservationStatus::Active;
        }
    }
    export.messages.truncate(end);
    Ok(())
}

/// Makes an export the document of a new thread, with new IDs wherever the old ones appear.
fn rename(export: &mut ThreadExport) {
    let id = ThreadId::from(typed_id(IdKind::Thread));
    let thread = &mut export.thread;
    thread.id = id.clone();
    if !thread.title.is_empty() {
        let kept: String = thread.title.chars().take(200 - " (fork)".len()).collect();
        thread.title = kept.trim_end_matches(" (fork)").to_owned() + " (fork)";
    }
    thread.archived = false;
    thread.created_at = now();
    thread.updated_at = thread.created_at.clone();
    let mut runs = HashMap::new();
    for ExportedRun { run, events } in &mut export.runs {
        let new = RunId::from(typed_id(IdKind::Run));
        for event in events {
            event.id = crate::events::event_id(&new, event.seq);
            event.run_id = new.clone();
        }
        runs.insert(std::mem::replace(&mut run.id, new.clone()), new);
        run.thread_id = id.clone();
    }
    let mut messages = HashMap::new();
    for message in &mut export.messages {
        let new = typed_id(IdKind::Message);
        messages.insert(std::mem::replace(&mut message.id, new.clone()), new);
        message.thread_id = id.clone();
        if let Some(run) = runs.get(&message.run_id) {
            message.run_id = run.clone();
        }
        if message.role == SUMMARY_ROLE {
            for link in ["through", "previous"] {
                let new = message.content[link]
                    .as_str()
                    .and_then(|it| messages.get(it));
                if let Some(new) = new {
                    message.content[link] = new.as_str().into();
                }
            }
        }
    }
    let notes: HashMap<String, String> = export
        .observations
        .iter()
        .map(|it| (it.id.clone(), crate::memory::observations::observation_id()))
        .collect();
    for note in &mut export.observations {
        note.id = notes[&note.id].clone();
        note.scope.thread_id = Some(id.clone());
        note.source_run_id = note
            .source_run_id
            .as_ref()
            .and_then(|it| runs.get(it).cloned());
        note.superseded_by = note
            .superseded_by
            .as_ref()
            .and_then(|it| notes.get(it).cloned());
    }
    if let Some(memory) = &mut export.working_memory {
        memory.scope.thread_id = Some(id);
    }
}

fn ensure_portable(resource_id: &str) -> Result<()> {
    let internal = ["child:", "experiment:", "judge:", "obsjob:", "preview:"];
    if resource_id.is_empty() || internal.iter().any(|it| resource_id.starts_with(it)) {
        return Err(Error::Conflict(
            "threads of delegated work, previews and evaluations stay where they are".into(),
        ));
    }
    Ok(())
}

async fn ensure_settled(db: &mut SqliteConnection, thread: &ThreadId) -> Result<()> {
    let waits: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM background_tasks WHERE parent_thread_id=?1 AND inbox_id IS NULL) OR EXISTS(SELECT 1 FROM thread_inbox WHERE thread_id=?1 AND status='queued')",
    )
    .bind(thread)
    .fetch_one(&mut *db)
    .await?;
    if waits || crate::runtime::has_open_run(db, "r.thread_id=?", thread).await? {
        return Err(Error::ThreadBusy);
    }
    Ok(())
}

fn taken() -> Error {
    Error::Conflict("something in the export exists here on another thread".into())
}

fn unless_taken(error: sqlx::Error) -> Error {
    match &error {
        sqlx::Error::Database(it) if it.is_unique_violation() => taken(),
        _ => error.into(),
    }
}

/// Whether an export holds together, wherever it comes from.
fn check(export: &ThreadExport) -> Result<()> {
    let invalid = |what: &str| Err(Error::Invalid(format!("invalid export: {what}")));
    if export.format != FORMAT {
        return Err(Error::Invalid(format!(
            "this version reads exports of format {FORMAT}, not {}",
            export.format
        )));
    }
    let thread = &export.thread;
    // Internal threads have a `:` in their ID.
    if !valid_id(&thread.id) || thread.title.chars().count() > 200 {
        return invalid("the thread");
    }
    for ExportedRun { run, events } in &export.runs {
        let settled = crate::delegation::terminal(&run.status)
            && run.pending_approvals.is_empty()
            && run.unknown_calls.is_empty()
            && run.suspended.is_empty()
            && run.suspend_payload.is_none();
        if !valid_id(&run.id) || run.thread_id != thread.id || !settled {
            return invalid("a run belongs to another thread or has not ended");
        }
        let mut last = 0;
        for event in events {
            let ordered = event.seq > last && i64::try_from(event.seq).is_ok();
            if event.run_id != run.id
                || !ordered
                || event.id != crate::events::event_id(&run.id, event.seq)
            {
                return invalid("the events of a run");
            }
            last = event.seq;
        }
        if last != run.last_seq {
            return invalid("a run without its last events");
        }
    }
    let mut seen = HashSet::new();
    for message in &export.messages {
        let summary = message.role == SUMMARY_ROLE;
        // A summary stands for the messages before it, up to the one it names.
        let covers = |id: &str| seen.contains(id);
        if !valid_id(&message.id)
            || message.thread_id != thread.id
            || !(summary || ROLES.contains(&message.role.as_str()))
            || message.role == "user" && !crate::agent::is_readable_input(&message.content)
            || summary && !message.content["through"].as_str().is_some_and(covers)
        {
            return invalid("a message");
        }
        if !seen.insert(message.id.as_str()) {
            return invalid("a message appears twice");
        }
    }
    let own = |scope: &MemoryScope| scope.thread_id.as_ref() == Some(&thread.id);
    if let Some(memory) = &export.working_memory
        && (!own(&memory.scope) || i64::try_from(memory.revision).is_err())
    {
        return invalid("the working memory");
    }
    for note in &export.observations {
        // Notes that the runtime wrote name their run and phase, separated by a `:`.
        if !note.id.split(':').all(valid_id)
            || note.id.len() > 256
            || !own(&note.scope)
            || note.status == ObservationStatus::Active && note.superseded_by.is_some()
        {
            return invalid("an observation");
        }
    }
    Ok(())
}

fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}
