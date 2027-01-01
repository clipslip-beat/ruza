//! Tells a model that it goes round in circles.
//!
//! Small models in particular can read the same file again and again until the steps or the budget
//! of a run are used up. The call still runs, because waiting for something looks just the same.
use rig_core::completion::message::{
    AssistantContent, Message, ToolCall, ToolFunction, ToolResultContent, UserContent,
};
use std::sync::Arc;

/// How often the same call may be made before the model is told.
const LIMIT: usize = 3;
/// The longest circle that is noticed, such as an edit that fails and a read: two steps.
const MAX_CIRCLE: usize = 4;
/// Steps to look back.
const MAX_STEPS: usize = 64;
const MARK: &str = "\n\n[You made this same call ";

#[derive(PartialEq)]
struct Step<'a> {
    call: &'a ToolFunction,
    result: &'a str,
}

/// Adds a note to `result` if the steps right before led to the same `call` and the same result
/// again and again.
pub(super) fn with_note(messages: &[Arc<Message>], call: &ToolCall, result: String) -> String {
    let mut steps = vec![Step {
        call: &call.function,
        result: &result,
    }];
    steps.extend(steps_before(messages, call));
    let times = (1..=MAX_CIRCLE)
        .map(|circle| {
            let same = steps.iter().zip(&steps[circle.min(steps.len())..]);
            let same = same.take_while(|(later, earlier)| later == earlier).count();
            same.div_ceil(circle) + 1
        })
        .max()
        .unwrap_or(1);
    if times < LIMIT {
        return result;
    }
    format!(
        "{result}{MARK}{times} times, with the same result each time. Do something else, or finish.]"
    )
}

/// The steps before `call` with one call and a text as its result, the latest first.
fn steps_before<'a>(messages: &'a [Arc<Message>], call: &ToolCall) -> Vec<Step<'a>> {
    let mut steps = Vec::new();
    let mut later: &[UserContent] = &[];
    for message in messages.iter().rev() {
        match &**message {
            Message::User { content } => later = content,
            Message::Assistant(message) => {
                let mut calls = message.content.iter().filter_map(|it| match it {
                    AssistantContent::ToolCall(call) => Some(call),
                    _ => None,
                });
                let (Some(only), None) = (calls.next(), calls.next()) else {
                    break;
                };
                // The step that `call` belongs to has no answer yet.
                if only.id == call.id {
                    continue;
                }
                let [UserContent::ToolResult(result)] = later else {
                    break;
                };
                let [ToolResultContent::Text(text)] = &result.content[..] else {
                    break;
                };
                steps.push(Step {
                    call: &only.function,
                    result: text.text.split(MARK).next().unwrap_or_default(),
                });
                if steps.len() == MAX_STEPS {
                    break;
                }
            }
            _ => break,
        }
    }
    steps
}

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::completion::message::{AssistantMessage, ToolName};
    use serde_json::{Value, json};

    fn call(id: usize, path: &str) -> ToolCall {
        let arguments: Value = json!({"path": path});
        ToolCall::from_wire(
            format!("call-{id}"),
            ToolFunction::new(ToolName::new("read").unwrap(), arguments),
        )
    }

    /// The results that a model sees if it reads `steps`, pairs of a path and what is in the file.
    fn results(steps: &[(&str, &str)]) -> Vec<String> {
        let mut messages = vec![Arc::new(Message::user("go"))];
        let mut seen = Vec::new();
        for (id, (path, text)) in steps.iter().enumerate() {
            let call = call(id, path);
            messages.push(Arc::new(Message::Assistant(AssistantMessage::new(vec![
                AssistantContent::ToolCall(call.clone()),
            ]))));
            let result = with_note(&messages, &call, (*text).to_owned());
            messages.push(Arc::new(Message::tool_results(vec![
                call.result(vec![ToolResultContent::text(result.clone())]),
            ])));
            seen.push(result);
        }
        seen
    }

    #[test]
    fn the_third_same_call_with_the_same_result_gets_a_note() {
        let seen = results(&[("a", "x"); 4]);
        assert_eq!(seen[..2], ["x", "x"]);
        assert!(seen[2].starts_with("x\n\n[You made this same call 3 times"));
        assert!(seen[3].starts_with("x\n\n[You made this same call 4 times"));
    }

    #[test]
    fn a_circle_of_several_steps_is_noticed() {
        let seen = results(&[("a", "x"), ("b", "y"), ("a", "x"), ("b", "y"), ("a", "x")]);
        assert!(seen[..4].iter().all(|it| it.len() == 1));
        assert!(seen[4].starts_with("x\n\n[You made this same call 3 times"));
    }

    #[test]
    fn a_check_after_each_change_is_not_a_circle() {
        let steps = [("t", "x"), ("a", "1"), ("t", "x"), ("a", "2"), ("t", "x")];
        assert!(results(&steps).iter().all(|it| it.len() == 1));
    }

    #[test]
    fn other_calls_and_other_results_start_again() {
        for steps in [
            [("a", "x"), ("a", "x"), ("b", "x"), ("a", "x")],
            [("a", "x"), ("a", "x"), ("a", "y"), ("a", "x")],
        ] {
            assert!(results(&steps).iter().all(|it| it.len() == 1));
        }
    }
}
