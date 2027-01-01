//! How the state of an agent run is stored between its steps.
//!
//! A step commits its state several times, and a run can take hundreds of steps, so what a commit
//! writes must not grow with the run. The conversation, which is most of the state, is stored one row
//! per message and only added to; the snapshot next to it refers to messages by position.

use super::{
    AgentCheckpoint, AgentStepCheckpoint, EffectiveAgentRequest, guardrail::GuardrailState,
};
use crate::{Error, Result};
use rig_agent::run::AgentRun;
use rig_core::completion::Message;
use std::sync::Arc;

pub(crate) const AGENT_MESSAGES_V25_DDL: &str = "CREATE TABLE agent_messages(node_instance_id TEXT NOT NULL REFERENCES agent_snapshots(node_instance_id) DEFERRABLE INITIALLY DEFERRED,position INTEGER NOT NULL,data TEXT NOT NULL,PRIMARY KEY(node_instance_id,position)) WITHOUT ROWID";

fn missing_message() -> Error {
    Error::Conflict("agent snapshot refers to a missing message".into())
}

/// Everything the run has said so far: the conversation it started from, then its own messages.
pub(super) fn transcript(state: &AgentRun) -> impl Iterator<Item = &Arc<Message>> {
    state.input_chat_history().iter().chain(state.messages())
}

/// A part of the messages of a stored model request. Requests repeat most of the transcript, so what
/// is also there is stored as a position and a count; a message that was trimmed or rewritten is
/// stored whole.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum RequestPart {
    Shared(usize, usize),
    Own(Arc<Message>),
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredRequest {
    /// Left out of the effective request when it equals the input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
    messages: Vec<RequestPart>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredStep {
    turn: usize,
    rig_message_count: usize,
    input: StoredRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    effective: Option<StoredRequest>,
}

impl StoredStep {
    fn new(step: &AgentStepCheckpoint, state: &AgentRun) -> Self {
        let positions = transcript(state)
            .enumerate()
            .map(|(index, message)| (Arc::as_ptr(message), index))
            .collect::<std::collections::HashMap<_, _>>();
        let messages = |request: &EffectiveAgentRequest| {
            let mut parts = Vec::new();
            for message in &request.messages {
                match (positions.get(&Arc::as_ptr(message)), parts.last_mut()) {
                    (Some(index), Some(RequestPart::Shared(start, count)))
                        if *start + *count == *index =>
                    {
                        *count += 1;
                    }
                    (Some(index), _) => parts.push(RequestPart::Shared(*index, 1)),
                    (None, _) => parts.push(RequestPart::Own(message.clone())),
                }
            }
            parts
        };
        Self {
            turn: step.turn,
            rig_message_count: step.rig_message_count,
            input: StoredRequest {
                instructions: Some(step.input.instructions.clone()),
                messages: messages(&step.input),
            },
            effective: step.effective.as_ref().map(|effective| StoredRequest {
                instructions: (effective.instructions != step.input.instructions)
                    .then(|| effective.instructions.clone()),
                messages: messages(effective),
            }),
        }
    }

    fn restore(self, state: &AgentRun) -> Result<AgentStepCheckpoint> {
        let transcript = transcript(state).collect::<Vec<_>>();
        let messages = |stored: Vec<RequestPart>| {
            let mut messages = Vec::new();
            for part in stored {
                match part {
                    RequestPart::Own(message) => messages.push(message),
                    RequestPart::Shared(start, count) => messages.extend(
                        start
                            .checked_add(count)
                            .and_then(|end| transcript.get(start..end))
                            .ok_or_else(missing_message)?
                            .iter()
                            .map(|message| Arc::clone(message)),
                    ),
                }
            }
            Ok::<_, Error>(messages)
        };
        let input = EffectiveAgentRequest {
            instructions: self.input.instructions.ok_or_else(|| {
                Error::Conflict("agent snapshot is missing its instructions".into())
            })?,
            messages: messages(self.input.messages)?,
        };
        let effective = self
            .effective
            .map(|effective| {
                Ok::<_, Error>(EffectiveAgentRequest {
                    instructions: effective
                        .instructions
                        .unwrap_or_else(|| input.instructions.clone()),
                    messages: messages(effective.messages)?,
                })
            })
            .transpose()?;
        Ok(AgentStepCheckpoint {
            turn: self.turn,
            rig_message_count: self.rig_message_count,
            input,
            effective,
        })
    }
}

/// How a checkpoint is written. Messages are most of it and only ever added, so they are rows of
/// their own (format 4); the snapshot says how many there are.
#[derive(serde::Serialize)]
struct Envelope<'a> {
    format_version: u64,
    /// Messages of the conversation the run started from, and its own.
    messages: (usize, usize),
    state: RunWithoutMessages<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<StoredStep>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guardrail: &'a Option<GuardrailState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context: &'a Option<crate::context::ContextState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unreviewed_input: &'a Option<serde_json::Value>,
}

const HISTORY_FIELD: &str = "chat_history";
const MESSAGES_FIELD: &str = "new_messages";
/// Where the run stands. When it is done, that is its response, which repeats these two of its parts.
const PHASE_FIELD: &str = "state";
const DONE: &str = "Done";
const DONE_MESSAGES_FIELD: &str = "messages";
const CALLS_FIELD: &str = "completion_calls";

/// Rig's run state without the two fields that hold its messages.
struct RunWithoutMessages<'a>(&'a AgentRun);

impl serde::Serialize for RunWithoutMessages<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize(StructFilter {
            inner: serializer,
            // Nothing to leave out, and whether it is absent or empty is kept.
            keep_history: self.0.input_chat_history().is_empty(),
            done: self.0.is_done(),
        })
    }
}

/// Passes on a struct except for its messages. Nothing but a struct can be written with it.
struct StructFilter<S> {
    inner: S,
    keep_history: bool,
    done: bool,
}

impl<S: serde::ser::SerializeStruct> serde::ser::SerializeStruct for StructFilter<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<T: serde::Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> std::result::Result<(), S::Error> {
        if key == MESSAGES_FIELD || (key == HISTORY_FIELD && !self.keep_history) {
            self.inner.skip_field(key)
        } else if key == PHASE_FIELD && self.done {
            let mut phase = serde_json::to_value(value).map_err(serde::ser::Error::custom)?;
            if let Some(response) = phase[DONE].as_object_mut() {
                response.remove(DONE_MESSAGES_FIELD);
                response.remove(CALLS_FIELD);
            }
            self.inner.serialize_field(key, &phase)
        } else {
            self.inner.serialize_field(key, value)
        }
    }

    fn end(self) -> std::result::Result<S::Ok, S::Error> {
        self.inner.end()
    }
}

macro_rules! only_structs {
    ($($method:ident($($argument:ty),*) -> $result:ty;)*) => {
        $(fn $method(self, $(_: $argument),*) -> std::result::Result<$result, S::Error> {
            Err(serde::ser::Error::custom("an agent run is a struct"))
        })*
    };
}

impl<S: serde::Serializer> serde::Serializer for StructFilter<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = serde::ser::Impossible<S::Ok, S::Error>;
    type SerializeTuple = serde::ser::Impossible<S::Ok, S::Error>;
    type SerializeTupleStruct = serde::ser::Impossible<S::Ok, S::Error>;
    type SerializeTupleVariant = serde::ser::Impossible<S::Ok, S::Error>;
    type SerializeMap = serde::ser::Impossible<S::Ok, S::Error>;
    type SerializeStruct = StructFilter<S::SerializeStruct>;
    type SerializeStructVariant = serde::ser::Impossible<S::Ok, S::Error>;

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> std::result::Result<Self::SerializeStruct, S::Error> {
        let skipped = 2 - usize::from(self.keep_history);
        Ok(StructFilter {
            inner: self
                .inner
                .serialize_struct(name, len.saturating_sub(skipped))?,
            keep_history: self.keep_history,
            done: self.done,
        })
    }

    only_structs! {
        serialize_bool(bool) -> S::Ok;
        serialize_i8(i8) -> S::Ok;
        serialize_i16(i16) -> S::Ok;
        serialize_i32(i32) -> S::Ok;
        serialize_i64(i64) -> S::Ok;
        serialize_u8(u8) -> S::Ok;
        serialize_u16(u16) -> S::Ok;
        serialize_u32(u32) -> S::Ok;
        serialize_u64(u64) -> S::Ok;
        serialize_f32(f32) -> S::Ok;
        serialize_f64(f64) -> S::Ok;
        serialize_char(char) -> S::Ok;
        serialize_str(&str) -> S::Ok;
        serialize_bytes(&[u8]) -> S::Ok;
        serialize_none() -> S::Ok;
        serialize_unit() -> S::Ok;
        serialize_unit_struct(&'static str) -> S::Ok;
        serialize_unit_variant(&'static str, u32, &'static str) -> S::Ok;
        serialize_seq(Option<usize>) -> Self::SerializeSeq;
        serialize_tuple(usize) -> Self::SerializeTuple;
        serialize_tuple_struct(&'static str, usize) -> Self::SerializeTupleStruct;
        serialize_tuple_variant(&'static str, u32, &'static str, usize) -> Self::SerializeTupleVariant;
        serialize_map(Option<usize>) -> Self::SerializeMap;
        serialize_struct_variant(&'static str, u32, &'static str, usize) -> Self::SerializeStructVariant;
    }

    fn serialize_some<T: serde::Serialize + ?Sized>(
        self,
        _: &T,
    ) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("an agent run is a struct"))
    }

    fn serialize_newtype_struct<T: serde::Serialize + ?Sized>(
        self,
        _: &'static str,
        _: &T,
    ) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("an agent run is a struct"))
    }

    fn serialize_newtype_variant<T: serde::Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("an agent run is a struct"))
    }
}

/// Writes the messages that `checkpoint` has gained and returns the snapshot to store with them, in
/// the same transaction.
pub(super) async fn store_agent_state(
    db: &mut sqlx::SqliteConnection,
    node_id: &str,
    checkpoint: &AgentCheckpoint,
) -> Result<String> {
    let from = first_new_message(db, node_id, checkpoint).await?;
    store_messages(db, node_id, checkpoint, from).await
}

/// How many messages of `checkpoint` are stored already. When others are stored, they are removed.
async fn first_new_message(
    db: &mut sqlx::SqliteConnection,
    node_id: &str,
    checkpoint: &AgentCheckpoint,
) -> Result<usize> {
    use sqlx::Row;
    let last = sqlx::query(
        "SELECT position,data FROM agent_messages WHERE node_instance_id=? ORDER BY position DESC LIMIT 1",
    )
    .bind(node_id)
    .fetch_optional(&mut *db)
    .await?;
    let Some(row) = last else { return Ok(0) };
    // Messages are only added, so when the last one is unchanged the ones before it are too. The
    // prompt can still be rewritten while it is the last one.
    let position = row.get::<i64, _>(0) as usize;
    if let Some(message) = transcript(&checkpoint.state).nth(position)
        && serde_json::to_string(message)? == row.get::<&str, _>(1)
    {
        return Ok(position + 1);
    }
    sqlx::query("DELETE FROM agent_messages WHERE node_instance_id=?")
        .bind(node_id)
        .execute(&mut *db)
        .await?;
    Ok(0)
}

async fn store_messages(
    db: &mut sqlx::SqliteConnection,
    node_id: &str,
    checkpoint: &AgentCheckpoint,
    from: usize,
) -> Result<String> {
    let new = transcript(&checkpoint.state)
        .skip(from)
        .map(serde_json::to_string)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    // A step adds one or two messages, but a new run starts with all those of its thread, and a
    // statement for each of hundreds takes milliseconds.
    if new.len() > 4 {
        sqlx::query("INSERT INTO agent_messages(node_instance_id,position,data) SELECT ?1,?2+key,value FROM json_each(?3)")
            .bind(node_id)
            .bind(from as i64)
            .bind(serde_json::to_string(&new)?)
            .execute(&mut *db)
            .await?;
    } else {
        for (index, message) in new.into_iter().enumerate() {
            sqlx::query(
                "INSERT INTO agent_messages(node_instance_id,position,data) VALUES (?,?,?)",
            )
            .bind(node_id)
            .bind((from + index) as i64)
            .bind(message)
            .execute(&mut *db)
            .await?;
        }
    }
    #[cfg(debug_assertions)]
    {
        let stored: Vec<String> = sqlx::query_scalar(
            "SELECT data FROM agent_messages WHERE node_instance_id=? ORDER BY position",
        )
        .bind(node_id)
        .fetch_all(&mut *db)
        .await?;
        let expected = transcript(&checkpoint.state)
            .map(serde_json::to_string)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        assert_eq!(stored, expected, "stored messages must equal the run's");
    }
    snapshot_text(checkpoint)
}

/// The snapshot of a checkpoint, which leaves its messages out.
fn snapshot_text(checkpoint: &AgentCheckpoint) -> Result<String> {
    let history = checkpoint.input_chat_history().len();
    Ok(serde_json::to_string(&Envelope {
        format_version: 4,
        messages: (history, checkpoint.messages().len()),
        state: RunWithoutMessages(&checkpoint.state),
        step: checkpoint
            .step
            .as_ref()
            .map(|step| StoredStep::new(step, &checkpoint.state)),
        guardrail: &checkpoint.guardrail,
        context: &checkpoint.context,
        unreviewed_input: &checkpoint.unreviewed_input,
    })?)
}

/// Reads the checkpoint of a node from its snapshot, together with the messages the snapshot counts.
pub(super) async fn read_agent_state(
    db: &mut sqlx::SqliteConnection,
    node_id: &str,
    stored: &str,
) -> Result<AgentCheckpoint> {
    #[derive(serde::Deserialize)]
    struct Head {
        format_version: serde_json::Value,
        #[serde(default)]
        messages: Option<(usize, usize)>,
    }
    let messages = match serde_json::from_str::<Head>(stored) {
        Ok(Head {
            format_version,
            messages: Some((history, own)),
        }) if format_version == 4 => {
            // A snapshot read just before others were added counts fewer than there are.
            sqlx::query_scalar(
                "SELECT data FROM agent_messages WHERE node_instance_id=? AND position<? ORDER BY position",
            )
            .bind(node_id)
            .bind((history + own) as i64)
            .fetch_all(&mut *db)
            .await?
        }
        _ => Vec::new(),
    };
    decode_agent_state(stored, &messages)
}

/// The state this driver committed last, with the text it was stored as.
///
/// Reading a long run back costs more than any other part of a step, and between two steps the
/// stored text rarely changes. When it did, because an approval or a stop was recorded, the text
/// differs and the state is read again.
#[derive(Default)]
pub(super) struct CommittedState {
    kept: Option<(String, AgentCheckpoint)>,
    /// The last stored message and its position.
    last: Option<(usize, Arc<Message>)>,
}

impl CommittedState {
    pub(super) fn keep(&mut self, text: String, state: AgentCheckpoint) {
        self.kept = Some((text, state));
    }

    pub(super) async fn take(
        &mut self,
        db: &mut sqlx::SqliteConnection,
        node_id: &str,
        stored: &str,
    ) -> Result<AgentCheckpoint> {
        match self.kept.take() {
            Some((text, state)) if text == stored => {
                #[cfg(debug_assertions)]
                assert_eq!(
                    serde_json::to_value(&state).ok(),
                    serde_json::to_value(read_agent_state(db, node_id, stored).await?).ok(),
                    "a kept agent state must equal the stored one"
                );
                Ok(state)
            }
            _ => {
                self.last = None;
                read_agent_state(db, node_id, stored).await
            }
        }
    }

    /// [`store_agent_state`] for the driver, which knows what it stored last. Every store of the
    /// driver goes through here, so that this stays true.
    pub(super) async fn store(
        &mut self,
        db: &mut sqlx::SqliteConnection,
        node_id: &str,
        checkpoint: &AgentCheckpoint,
    ) -> Result<String> {
        let known = self.last.take().filter(|(position, last)| {
            transcript(&checkpoint.state)
                .nth(*position)
                .is_some_and(|message| Arc::ptr_eq(message, last))
        });
        let from = match known {
            Some((position, _)) => position + 1,
            None => first_new_message(db, node_id, checkpoint).await?,
        };
        let text = store_messages(db, node_id, checkpoint, from).await?;
        self.last = transcript(&checkpoint.state)
            .enumerate()
            .last()
            .map(|(position, message)| (position, message.clone()));
        Ok(text)
    }
}

/// The Rig release whose run states this build writes.
pub(super) const RIG_VERSION: &str = "0.47.2";

/// Whether this build reads agent checkpoints started under a Rig release; see [`upgrade_run_state`].
pub(super) fn reads_checkpoints_of(rig_version: &str) -> bool {
    matches!(rig_version, "0.46.0" | RIG_VERSION)
}

/// Rewrites a run state stored under Rig 0.46 (format 5) as format 7, so sessions that were waiting
/// or interrupted continue after an upgrade.
///
/// Rig accepts only its own format number, but the two differ only while a model turn is parked before
/// its next step, which includes every call that waits for approval or was interrupted. Format 7
/// records which calls the output limit cut off; format 5 did not know and treated none as cut off,
/// so an empty list keeps its behavior. Any other format is left for Rig to refuse.
pub(super) fn upgrade_run_state(state: &mut serde_json::Value) {
    if state["format"] != 5 || state["state"].get("ResolvingToolCalls").is_some() {
        return;
    }
    if let Some(turn) = state
        .pointer_mut("/state/AwaitingAdvance")
        .and_then(serde_json::Value::as_object_mut)
    {
        turn.remove("has_tool_calls");
        turn.insert("cut_off".into(), serde_json::json!([]));
    }
    state["format"] = serde_json::json!(7);
}

/// Reads a snapshot of any format. From format 4 on, its messages are passed in, in order.
fn decode_agent_state(value: &str, messages: &[String]) -> Result<AgentCheckpoint> {
    let mut value: serde_json::Value = serde_json::from_str(value)?;
    let version = value.get("format_version").and_then(|value| value.as_u64());
    if !matches!(version, Some(1..=4)) {
        return Err(Error::Conflict("incompatible agent snapshot format".into()));
    }
    let object = value
        .as_object_mut()
        .ok_or_else(|| Error::Conflict("incompatible agent snapshot format".into()))?;
    // Parse once and move fields to avoid deep-cloning the full state; v1 still ignores `step` entirely.
    let mut state = object
        .remove("state")
        .ok_or_else(|| Error::Conflict("agent snapshot is missing state".into()))?;
    if version == Some(4) {
        restore_messages(&mut state, object.remove("messages"), messages)?;
    }
    upgrade_run_state(&mut state);
    let state: AgentRun = serde_json::from_value(state)?;
    let step = object.remove("step").unwrap_or_default();
    let step = match version {
        Some(4) => serde_json::from_value::<Option<StoredStep>>(step)?
            .map(|step| step.restore(&state))
            .transpose()?,
        Some(2 | 3) => serde_json::from_value(step)?,
        _ => None,
    };
    let guardrail = if version == Some(3) {
        Some(serde_json::from_value(
            object
                .remove("guardrail")
                .ok_or_else(|| Error::Conflict("agent review checkpoint is missing".into()))?,
        )?)
    } else {
        match object.remove("guardrail") {
            Some(value) if version == Some(4) && !value.is_null() => {
                Some(serde_json::from_value(value)?)
            }
            _ => None,
        }
    };
    // Context fitting progress is optional in every format; older snapshots simply have none.
    let context = match object.remove("context") {
        Some(value) if !value.is_null() => Some(serde_json::from_value(value)?),
        _ => None,
    };
    Ok(AgentCheckpoint {
        state,
        step,
        guardrail,
        context,
        unreviewed_input: object.remove("unreviewed_input"),
    })
}

/// Puts the messages of a run back into its state.
fn restore_messages(
    state: &mut serde_json::Value,
    counts: Option<serde_json::Value>,
    messages: &[String],
) -> Result<()> {
    let (history, own): (usize, usize) =
        serde_json::from_value(counts.unwrap_or_default()).map_err(|_| missing_message())?;
    if messages.len() != history + own {
        return Err(missing_message());
    }
    let mut messages = messages
        .iter()
        .map(|message| serde_json::from_str(message))
        .collect::<std::result::Result<Vec<serde_json::Value>, _>>()?;
    let own = messages.split_off(history);
    let state = state.as_object_mut().ok_or_else(missing_message)?;
    let calls = state.get(CALLS_FIELD).cloned();
    if let Some(response) = state
        .get_mut(PHASE_FIELD)
        .and_then(|phase| phase.get_mut(DONE))
        .and_then(serde_json::Value::as_object_mut)
    {
        response.insert(DONE_MESSAGES_FIELD.into(), own.clone().into());
        response.extend(calls.map(|calls| (CALLS_FIELD.to_owned(), calls)));
    }
    if !messages.is_empty() {
        state.insert(HISTORY_FIELD.into(), messages.into());
    }
    state.insert(MESSAGES_FIELD.into(), own.into());
    Ok(())
}

/// Both parts of a stored checkpoint in one text, for tests that need no database.
#[cfg(test)]
pub(super) fn encode_agent_state(checkpoint: &AgentCheckpoint) -> Result<String> {
    let mut value: serde_json::Value = serde_json::from_str(&snapshot_text(checkpoint)?)?;
    value["rows"] = transcript(&checkpoint.state)
        .map(serde_json::to_string)
        .collect::<std::result::Result<Vec<_>, _>>()?
        .into();
    Ok(value.to_string())
}

/// Reads what [`encode_agent_state`] wrote, or a snapshot of an older format.
#[cfg(test)]
pub(super) fn decode_text(stored: &str) -> Result<AgentCheckpoint> {
    let mut value: serde_json::Value = serde_json::from_str(stored)?;
    let rows = value
        .as_object_mut()
        .and_then(|value| value.remove("rows"))
        .map(serde_json::from_value::<Vec<String>>)
        .transpose()?;
    decode_agent_state(&value.to_string(), &rows.unwrap_or_default())
}
