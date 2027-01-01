//! Durable summary of the tools an agent used during one run.
//!
//! Thread history only keeps user input and final replies, so a later run would not know which
//! files were read or which commands ran. When a root agent run ends, a `tool` message with a
//! bounded summary of its tool calls is stored: before the final reply when it succeeded, and in
//! place of one when it failed or was canceled, so that the next run neither repeats what was done
//! nor assumes what was not. A run stopped by a guardrail leaves no summary, because its tool calls
//! may hold what the guardrail kept out.
//!
//! The model gets the latest calls back as calls with results. As a text in its own name they would
//! teach it to write such a text instead of calling a tool. Only an agent without tools sees the
//! text, because providers refuse calls in a request that offers no tools. The calls are stored with
//! the message under a key that [`Message`] does not have; where it is missing, as in messages of
//! older versions and in copied threads, they are read from the events of the run.

use crate::{
    Message, Result, RunStatus,
    runtime::{IdKind, decode, encode, typed_id},
};
use rig_core::completion::{
    Message as ModelMessage,
    message::{
        AssistantContent, AssistantMessage, CallId, ToolCall, ToolFunction, ToolName,
        ToolResultContent,
    },
};
use sqlx::Row;

/// Role of tool activity messages in thread history.
pub const TOOL_ACTIVITY_ROLE: &str = "tool";
const MAX_INPUT_CHARS: usize = 400;
const MAX_OUTPUT_CHARS: usize = 2_000;
const MIN_OUTPUT_CHARS: usize = 20;
const MAX_TOTAL_CHARS: usize = 12_000;
const MAX_CALLS: usize = 100;
/// Calls of one run that the model gets as calls.
const MAX_SHOWN_CALLS: usize = 30;
/// What a call costs besides its arguments and its result, in characters.
const CALL_OVERHEAD: usize = 100;
const ANSWERED: &str =
    "Tools I used while answering the previous request (outputs may be truncated):\n";
const FAILED: &str = "The previous request ended with an error before I could answer it. Tools I had used by then (outputs may be truncated):\n";
const CANCELED: &str = "The previous request was canceled before I could answer it. Tools I had used by then (outputs may be truncated):\n";

/// What became of one call.
enum Outcome {
    Done(serde_json::Value),
    Failed(serde_json::Value),
    Declined(serde_json::Value),
    Started,
    NotRun,
}

struct Call {
    id: String,
    tool: String,
    args: serde_json::Value,
    outcome: Outcome,
}

impl Call {
    fn output(&self) -> Option<String> {
        match &self.outcome {
            Outcome::Done(value) | Outcome::Failed(value) | Outcome::Declined(value) => match value
            {
                serde_json::Value::Null => None,
                serde_json::Value::String(text) => Some(text.clone()),
                value => Some(value.to_string()),
            },
            Outcome::Started | Outcome::NotRun => None,
        }
    }
}

/// Stores the activity message of a run that ends without a reply.
pub(crate) async fn store_unfinished_in_tx(
    db: &mut sqlx::SqliteConnection,
    run: &crate::Run,
) -> Result<()> {
    if run.target.kind != crate::TargetKind::Agent
        || !matches!(run.status, RunStatus::Failed | RunStatus::Canceled)
    {
        return Ok(());
    }
    store_in_tx(db, run, run.updated_at.clone()).await
}

/// A call as the model gets to see it later.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct ShownCall {
    /// Calls of the same step were made together.
    step: String,
    tool: String,
    args: serde_json::Value,
    result: String,
}

#[derive(serde::Serialize)]
struct StoredActivity<'a> {
    #[serde(flatten)]
    message: &'a Message,
    shown_calls: Vec<ShownCall>,
}

/// Stores the activity message of `run`, unless the run called no tools.
pub(crate) async fn store_in_tx(
    db: &mut sqlx::SqliteConnection,
    run: &crate::Run,
    created_at: String,
) -> Result<()> {
    let calls = calls_of_run(db, &run.id).await?;
    if calls.is_empty() {
        return Ok(());
    }
    let message = activity_message(run, &calls, created_at);
    let stored = StoredActivity {
        message: &message,
        shown_calls: shown_calls(&calls),
    };
    sqlx::query("INSERT INTO messages VALUES (?,?,?)")
        .bind(&message.id)
        .bind(&message.thread_id)
        .bind(encode(&stored)?)
        .execute(db)
        .await?;
    Ok(())
}

/// The calls that the agent of a run made itself, in order.
async fn calls_of_run(db: &mut sqlx::SqliteConnection, run_id: &crate::RunId) -> Result<Vec<Call>> {
    let rows = sqlx::query(
        "SELECT data FROM events WHERE run_id=? AND json_extract(data,'$.type') IN ('tool-call','tool-call-approval','tool-result','tool-error','tool-output-denied') ORDER BY seq",
    )
    .bind(run_id)
    .fetch_all(&mut *db)
    .await?;
    let mut calls: Vec<Call> = Vec::new();
    for row in rows {
        let event: crate::Event = decode(row.get(0))?;
        let payload = &event.payload;
        let id = payload["tool_call_id"].as_str().unwrap_or_default();
        let known = calls.iter_mut().find(|call| call.id == id);
        // A call that needs approval is only announced as started once it has it.
        if matches!(
            event.event_type.as_str(),
            "tool-call" | "tool-call-approval"
        ) {
            if known.is_none() {
                calls.push(Call {
                    id: id.to_owned(),
                    tool: payload["tool_name"].as_str().unwrap_or("tool").to_owned(),
                    args: payload["args"].clone(),
                    outcome: Outcome::NotRun,
                });
            }
            continue;
        }
        let Some(call) = known else { continue };
        call.outcome = match event.event_type.as_str() {
            "tool-output-denied" => Outcome::Declined(payload["approval"]["reason"].clone()),
            "tool-result" if payload["is_error"].as_bool() != Some(true) => {
                Outcome::Done(payload["result"].clone())
            }
            // The model saw the reply to a declined call as an error too.
            _ if matches!(call.outcome, Outcome::Declined(_)) => continue,
            _ => Outcome::Failed(payload["error"].clone()),
        };
    }
    for call in &mut calls {
        if matches!(call.outcome, Outcome::NotRun)
            && sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tool_attempts WHERE call_id=?)")
                .bind(&call.id)
                .fetch_one(&mut *db)
                .await?
        {
            call.outcome = Outcome::Started;
        }
    }
    Ok(calls)
}

/// The text about the calls of `run` that people and agents without tools see.
fn activity_message(run: &crate::Run, calls: &[Call], created_at: String) -> Message {
    let mut text = String::from(match run.status {
        RunStatus::Failed => FAILED,
        RunStatus::Canceled => CANCELED,
        _ => ANSWERED,
    });
    // The latest calls matter most to whoever continues.
    let omitted = calls.len().saturating_sub(MAX_CALLS);
    if omitted > 0 {
        text.push_str(&format!("\n({omitted} earlier tool calls omitted)\n"));
    }
    let mut left = MAX_TOTAL_CHARS;
    for (index, call) in calls.iter().enumerate().skip(omitted) {
        let label = match &call.outcome {
            Outcome::Done(_) => "done",
            Outcome::Failed(_) => "failed",
            Outcome::Declined(_) => "declined by the user, not run",
            Outcome::Started => "started, result unknown",
            Outcome::NotRun => "not run",
        };
        // Every call gets its share of what the calls before it left over.
        let share = left / (calls.len() - index);
        let mut entry = format!(
            "\n{}. {} {} -> {label}\n",
            index + 1,
            call.tool,
            clip(&call.args.to_string(), MAX_INPUT_CHARS.min(share / 2)),
        );
        let room = share.saturating_sub(entry.chars().count() + 2);
        if let Some(output) = call.output().filter(|_| room >= MIN_OUTPUT_CHARS) {
            entry.push_str(&clip(&output, MAX_OUTPUT_CHARS.min(room)));
            entry.push('\n');
        }
        left = left.saturating_sub(entry.chars().count());
        text.push_str(&entry);
    }
    Message {
        id: typed_id(IdKind::Message),
        thread_id: run.thread_id.clone(),
        run_id: run.id.clone(),
        role: TOOL_ACTIVITY_ROLE.into(),
        content: serde_json::Value::String(text),
        created_at,
    }
}

/// The calls that an activity message stands for, as the model made them, or `None` if they are not
/// known any more.
pub(crate) async fn call_messages(
    db: &mut sqlx::SqliteConnection,
    message: &Message,
) -> Result<Option<Vec<ModelMessage>>> {
    let text = message.content.as_str().unwrap_or_default();
    // Providers want the reply that ends a request to be a text, and the model should know.
    let end = if text.starts_with(FAILED) {
        Some("The request ended with an error before I could answer it.")
    } else if text.starts_with(CANCELED) {
        Some("The request was canceled before I could answer it.")
    } else if text.starts_with(ANSWERED) {
        None
    } else {
        return Ok(None);
    };
    let stored: Option<String> =
        sqlx::query_scalar("SELECT json_extract(data,'$.shown_calls') FROM messages WHERE id=?")
            .bind(&message.id)
            .fetch_optional(&mut *db)
            .await?
            .flatten();
    let calls = match stored {
        Some(calls) => decode(&calls)?,
        None => shown_calls(&calls_of_run(db, &message.run_id).await?),
    };
    Ok(as_messages(message.run_id.as_ref(), calls, end))
}

fn shown_calls(calls: &[Call]) -> Vec<ShownCall> {
    let omitted = calls.len().saturating_sub(MAX_SHOWN_CALLS);
    let mut left = MAX_TOTAL_CHARS;
    let mut shown = Vec::new();
    for (index, call) in calls.iter().enumerate().skip(omitted) {
        let share = (left / (calls.len() - index)).saturating_sub(CALL_OVERHEAD);
        let args = clip_args(&call.args, MAX_INPUT_CHARS.min(share / 2));
        let used = args.to_string().chars().count();
        let room = MAX_OUTPUT_CHARS.min(share.saturating_sub(used));
        let output = call.output().map(|output| match room {
            MIN_OUTPUT_CHARS.. => clip(output.trim_end(), room),
            _ => "(output left out)".to_owned(),
        });
        let mut result = match &call.outcome {
            Outcome::Done(_) => output.unwrap_or_else(|| "done".into()),
            Outcome::Failed(_) => format!("Error: {}", output.unwrap_or_default()),
            Outcome::Declined(_) => format!(
                "Declined by the user, not run. {}",
                output.unwrap_or_default()
            ),
            Outcome::Started => "Started, result unknown.".into(),
            Outcome::NotRun => "Not run.".into(),
        };
        if index == omitted && omitted > 0 {
            result.insert_str(0, &format!("({omitted} earlier calls left out)\n"));
        }
        left = left.saturating_sub(CALL_OVERHEAD + used + result.chars().count());
        shown.push(ShownCall {
            // An ID ends with the number of the step and that of the call in it.
            step: call
                .id
                .rsplit_once(':')
                .map_or_else(|| index.to_string(), |(step, _)| step.to_owned()),
            tool: call.tool.clone(),
            args,
            result: result.trim_end().to_owned(),
        });
    }
    shown
}

fn as_messages(
    run_id: &str,
    calls: Vec<ShownCall>,
    end: Option<&str>,
) -> Option<Vec<ModelMessage>> {
    if calls.is_empty() {
        return None;
    }
    let run = &run_id[run_id.len().saturating_sub(12)..];
    let mut messages = Vec::new();
    for (number, step) in calls.chunk_by(|a, b| a.step == b.step).enumerate() {
        let mut made = Vec::new();
        let mut results = Vec::new();
        for (index, call) in step.iter().enumerate() {
            let result = ToolResultContent::text(&call.result);
            let call = ToolCall::new(
                CallId::from_wire(format!("past_{run}_{number}_{index}")),
                ToolFunction::new(ToolName::new(call.tool.clone()).ok()?, call.args.clone()),
            );
            results.push(call.result(vec![result]));
            made.push(AssistantContent::ToolCall(call));
        }
        messages.push(ModelMessage::Assistant(AssistantMessage::new(made)));
        messages.push(ModelMessage::tool_results(results));
    }
    messages.extend(end.map(ModelMessage::assistant));
    Some(messages)
}

/// Arguments with their long texts cut, so that they stay an object of about `limit` characters.
fn clip_args(args: &serde_json::Value, limit: usize) -> serde_json::Value {
    fn texts(value: &serde_json::Value) -> usize {
        match value {
            serde_json::Value::String(_) => 1,
            serde_json::Value::Array(items) => items.iter().map(texts).sum(),
            serde_json::Value::Object(fields) => fields.values().map(texts).sum(),
            _ => 0,
        }
    }
    fn cut(value: &mut serde_json::Value, limit: usize) {
        match value {
            serde_json::Value::String(text) => {
                let more = text.chars().count().saturating_sub(limit);
                if more > 0 {
                    *text = format!(
                        "{} ({more} more characters left out here)",
                        clip(text, limit)
                    );
                }
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(|it| cut(it, limit)),
            serde_json::Value::Object(fields) => {
                fields.values_mut().for_each(|it| cut(it, limit));
            }
            _ => {}
        }
    }
    let nothing = serde_json::json!({});
    if !args.is_object() {
        return nothing;
    }
    let mut args = args.clone();
    if args.to_string().chars().count() > limit {
        let each = (limit / texts(&args).max(1)).max(MIN_OUTPUT_CHARS);
        cut(&mut args, each);
        if args.to_string().chars().count() > limit * 2 + 200 {
            return nothing;
        }
    }
    args
}

fn clip(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_owned();
    }
    let cut: String = text.chars().take(limit).collect();
    format!("{cut}…")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn call(id: &str, tool: &str, args: serde_json::Value, outcome: Outcome) -> Call {
        Call {
            id: id.into(),
            tool: tool.into(),
            args,
            outcome,
        }
    }

    fn shown(calls: &[Call], end: Option<&str>) -> Vec<String> {
        let messages = as_messages("run_0123456789abcdef", shown_calls(calls), end).unwrap();
        let parts = messages.iter().flat_map(|message| {
            let value = serde_json::to_value(message).unwrap();
            value["content"].as_array().unwrap().clone()
        });
        let show = |part: serde_json::Value| match part["type"].as_str().unwrap() {
            "toolcall" => format!("{} {}", part["id"], part["function"]),
            "toolresult" => part["content"][0]["text"].as_str().unwrap().to_owned(),
            _ => part["text"].as_str().unwrap().to_owned(),
        };
        parts.map(show).collect()
    }

    #[test]
    fn a_model_gets_earlier_calls_as_calls() {
        let calls = [
            call(
                "n:1:0",
                "read",
                json!({"path": "a"}),
                Outcome::Done(json!("text\n")),
            ),
            call("n:2:0", "sum", json!({}), Outcome::Done(json!({"n": 2}))),
            call(
                "n:3:0",
                "send",
                json!({}),
                Outcome::Failed(json!("no network")),
            ),
            call(
                "n:4:0",
                "write",
                json!({}),
                Outcome::Declined(json!("wrong file")),
            ),
            call("n:5:0", "write", json!({}), Outcome::Started),
            call("n:6:0", "write", json!({}), Outcome::NotRun),
        ];
        let shown = shown(&calls, Some("Canceled."));
        assert!(shown[0].contains("past_456789abcdef_0_0"), "{}", shown[0]);
        assert!(shown[0].contains(r#"{"path":"a"}"#), "{}", shown[0]);
        let results: Vec<_> = shown.iter().skip(1).step_by(2).collect();
        assert_eq!(
            results,
            [
                "text",
                r#"{"n":2}"#,
                "Error: no network",
                "Declined by the user, not run. wrong file",
                "Started, result unknown.",
                "Not run.",
            ]
        );
        assert_eq!(shown.last().unwrap(), "Canceled.");
    }

    #[test]
    fn calls_of_one_step_stay_together() {
        let calls = [("n:1:0", "a"), ("n:1:1", "b"), ("n:2:0", "c")]
            .map(|(id, tool)| call(id, tool, json!({}), Outcome::Done(json!(tool))));
        let messages = as_messages("run", shown_calls(&calls), None).unwrap();
        assert_eq!(messages.len(), 4);
        assert_eq!(shown(&calls, None).len(), 6);
    }

    #[test]
    fn earlier_calls_stay_within_the_limits() {
        let long = "x".repeat(50_000);
        let calls: Vec<_> = (0..MAX_SHOWN_CALLS + 5)
            .map(|index| {
                let args = json!({"path": "a", "content": long});
                let id = format!("n:{index}:0");
                call(&id, "write", args, Outcome::Done(json!(long)))
            })
            .collect();
        let shown = shown(&calls, None);
        assert_eq!(shown.len(), 2 * MAX_SHOWN_CALLS);
        assert!(shown[1].starts_with("(5 earlier calls left out)\n"));
        assert!(shown[0].contains("more characters left out here"));
        let total: usize = shown.iter().map(|it| it.chars().count()).sum();
        assert!(total < MAX_TOTAL_CHARS * 5 / 4, "{total}");
        let many = json!({"items": vec!["y".repeat(30); 500]});
        assert_eq!(clip_args(&many, 400), json!({}));
        assert_eq!(clip_args(&json!("text"), 400), json!({}));
    }

    #[test]
    fn clips_on_character_boundaries() {
        assert_eq!(clip("héllo", 3), "hél…");
        assert_eq!(clip("ok", 3), "ok");
    }
}
