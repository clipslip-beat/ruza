//! Durable summary of the tools an agent used during one run.
//!
//! Thread history only keeps user input and final replies, so a later run would not know which
//! files were read or which commands ran. When a root agent run completes, a `tool` message with a
//! bounded summary of its tool calls is stored right before the final reply. History building
//! presents it to the model as its own earlier note, which keeps provider tool-call pairing rules
//! out of the picture.

use crate::{
    Message, Result,
    runtime::{IdKind, decode, typed_id},
};
use sqlx::Row;

/// Role of tool activity messages in thread history.
pub const TOOL_ACTIVITY_ROLE: &str = "tool";
const MAX_INPUT_CHARS: usize = 400;
const MAX_OUTPUT_CHARS: usize = 2_000;
const MAX_TOTAL_CHARS: usize = 12_000;

/// Builds the activity message for `run_id`, or `None` when the run called no tools.
pub(crate) async fn tool_activity_message(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
    thread_id: &crate::ThreadId,
    created_at: String,
) -> Result<Option<Message>> {
    let rows = sqlx::query(
        "SELECT data FROM events WHERE run_id=? AND json_extract(data,'$.type') IN ('tool-call','tool-result') ORDER BY seq",
    )
    .bind(run_id)
    .fetch_all(&mut *db)
    .await?;
    let mut calls: Vec<(String, String, serde_json::Value, Option<serde_json::Value>)> = Vec::new();
    for row in rows {
        let event: crate::Event = decode(row.get(0))?;
        let payload = &event.payload;
        let id = payload["tool_call_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if event.event_type == "tool-call" {
            if !calls.iter().any(|(existing, ..)| *existing == id) {
                let name = payload["tool_name"].as_str().unwrap_or("tool").to_owned();
                calls.push((id, name, payload["args"].clone(), None));
            }
        } else if let Some(call) = calls.iter_mut().find(|(existing, ..)| *existing == id) {
            let result = if payload["is_error"].as_bool() == Some(true) {
                serde_json::json!({"error": payload["error"].clone()})
            } else {
                payload["result"].clone()
            };
            call.3 = Some(result);
        }
    }
    if calls.is_empty() {
        return Ok(None);
    }
    let mut text = String::from(
        "Tools I used while answering the previous request (outputs may be truncated):\n",
    );
    for (index, (_, tool, args, result)) in calls.iter().enumerate() {
        text.push_str(&format!(
            "\n{}. {tool} {} -> {}\n",
            index + 1,
            clip(&args.to_string(), MAX_INPUT_CHARS),
            if result.is_some() {
                "done"
            } else {
                "no result"
            }
        ));
        if let Some(result) = result {
            let output = match result {
                serde_json::Value::String(text) => text.clone(),
                value => value.to_string(),
            };
            let budget = MAX_TOTAL_CHARS.saturating_sub(text.chars().count());
            if budget < 80 {
                text.push_str("(further tool output omitted)\n");
                break;
            }
            text.push_str(&clip(&output, MAX_OUTPUT_CHARS.min(budget)));
            text.push('\n');
        }
    }
    Ok(Some(Message {
        id: typed_id(IdKind::Message),
        thread_id: thread_id.to_owned(),
        run_id: run_id.to_owned(),
        role: TOOL_ACTIVITY_ROLE.into(),
        content: serde_json::Value::String(text),
        created_at,
    }))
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
    use super::clip;

    #[test]
    fn clips_on_character_boundaries() {
        assert_eq!(clip("héllo", 3), "hél…");
        assert_eq!(clip("ok", 3), "ok");
    }
}
