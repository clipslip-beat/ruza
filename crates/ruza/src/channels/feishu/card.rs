//! What is posted: cards, whose text people read in the language of their app.

use super::super::{ChannelContent, ChannelDelivery};
use crate::{Approval, ErrorCode, RunStatus};
use serde_json::{Value, json};

/// A request with a card may have 30 KB, and one with plain text 150 KB.
const MAX_CARD_BYTES: usize = 29_000;
const MAX_TEXT_BYTES: usize = 140_000;
const CUT: &str = "\n\n[…]";

/// The content of one message.
#[derive(Debug, PartialEq)]
pub(super) struct Content {
    pub(super) kind: &'static str,
    /// JSON in a string, as the platform wants it.
    pub(super) body: String,
}

/// English and Chinese.
type Text = (&'static str, &'static str);

pub(super) const APPROVE: Text = ("Approve", "批准");
pub(super) const DECLINE: Text = ("Decline", "拒绝");
const ASKS: Text = ("May this tool run?", "是否允许运行此工具？");
const TOO_LONG: Text = (
    "The input is too long to show it here in full, so it can only be declined here. To approve it, use another client.",
    "输入内容过长，无法在此完整展示，仅支持拒绝。如需批准，请使用其他客户端。",
);
const APPROVED: Text = ("Approved", "已批准");
const DECLINED: Text = ("Declined", "已拒绝");
pub(super) const NOT_ALLOWED: Text = (
    "You may not decide this. Your ID:",
    "你无权进行此操作。你的 ID：",
);
pub(super) const DECIDED: Text = (
    "This is no longer waiting for a decision.",
    "该请求已处理，无需重复操作。",
);
pub(super) const FAILED: Text = ("That did not work. Please try again.", "操作失败，请重试。");
pub(super) const STARTED_OVER: Text = ("Started a new conversation.", "已开启新对话。");
const EMPTY: Text = ("(empty reply)", "（空回复）");
const CANCELLED: Text = ("The run was cancelled.", "运行已取消。");
const ENDED: Text = (
    "The run ended without an answer.",
    "运行已结束，未返回结果。",
);

/// Plain text, so that nothing in `suffix` is taken for markup.
fn label((english, chinese): Text, suffix: &str) -> Value {
    let english = format!("{english}{suffix}");
    json!({
        "tag": "plain_text",
        "content": english,
        "i18n_content": {"en_us": english, "zh_cn": format!("{chinese}{suffix}")},
    })
}

fn verbatim(text: &str) -> Value {
    json!({"tag": "div", "text": {"tag": "plain_text", "content": text}})
}

fn card(card: &Value) -> Content {
    Content {
        kind: "interactive",
        body: card.to_string(),
    }
}

/// Length of the content inside the request, where it is escaped once more.
fn sent_bytes(body: &str) -> usize {
    json!(body).to_string().len()
}

/// A short message that is no reply of the agent.
pub(super) fn notice(text: Text, suffix: &str) -> Content {
    card(&json!({
        "schema": "2.0",
        "body": {"elements": [{"tag": "div", "text": label(text, suffix)}]},
    }))
}

/// The preferred content of a delivery, and for a reply the same as plain text in case that the
/// platform does not accept the card.
pub(super) fn of_delivery(delivery: &ChannelDelivery) -> (Content, Option<Content>) {
    match &delivery.content {
        ChannelContent::Reply { output } => match output {
            Value::String(text) if text.trim().is_empty() => (notice(EMPTY, ""), None),
            Value::String(text) => reply(text),
            Value::Null => (notice(EMPTY, ""), None),
            output => reply(&format!("```json\n{output:#}\n```")),
        },
        ChannelContent::Ended { status, code } => (ended(status, code.as_ref()), None),
        ChannelContent::Approval { approval } => (request(approval, &delivery.conversation), None),
    }
}

fn reply(text: &str) -> (Content, Option<Content>) {
    // The markup for mentions would let a text that the agent has read notify a whole group.
    let text = without_mentions(text);
    let shown = card(&json!({
        "schema": "2.0",
        "body": {"elements": [{"tag": "markdown", "content": text}]},
    }));
    let plain = plain(&text);
    if sent_bytes(&shown.body) > MAX_CARD_BYTES {
        return (plain, None);
    }
    (shown, Some(plain))
}

fn without_mentions(text: &str) -> String {
    let mut safe = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('<') {
        let (before, tag) = rest.split_at(at + 1);
        safe += before;
        let name = tag.trim_start_matches(|it: char| it == '/' || it.is_whitespace());
        if name
            .get(..2)
            .is_some_and(|name| name.eq_ignore_ascii_case("at"))
        {
            safe.push('\u{200b}');
        }
        rest = tag;
    }
    safe + rest
}

fn plain(text: &str) -> Content {
    let content = |text: &str| Content {
        kind: "text",
        body: json!({"text": text}).to_string(),
    };
    let whole = content(text);
    if sent_bytes(&whole.body) <= MAX_TEXT_BYTES {
        return whole;
    }
    let (mut low, mut high) = (0, text.len());
    while low < high {
        let middle = (low + high).div_ceil(2);
        let cut = &text[..text.floor_char_boundary(middle)];
        if sent_bytes(&content(cut).body) + 2 * CUT.len() <= MAX_TEXT_BYTES {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    let kept = &text[..text.floor_char_boundary(low)];
    content(&format!("{kept}{CUT}"))
}

fn ended(status: &RunStatus, code: Option<&ErrorCode>) -> Content {
    if *status == RunStatus::Canceled {
        return notice(CANCELLED, "");
    }
    let code = code
        .and_then(|code| serde_json::to_value(code).ok())
        .and_then(|code| code.as_str().map(|code| format!(" ({code})")));
    notice(ENDED, &code.unwrap_or_default())
}

fn button(text: Text, kind: &str, approval: &Approval, conversation: &str, approve: bool) -> Value {
    json!({
        "tag": "button",
        "type": kind,
        "text": label(text, ""),
        "behaviors": [{"type": "callback", "value": {
            "approval_id": approval.id,
            "conversation": conversation,
            "approve": approve,
        }}],
    })
}

fn approval_card(approval: &Approval, title: Text, color: &str, below: Vec<Value>) -> Value {
    let input = format!("{:#}", approval.input);
    let mut elements = vec![verbatim(&approval.tool_id), verbatim(&input)];
    elements.extend(below);
    json!({
        "schema": "2.0",
        // Everybody in the chat sees the decision.
        "config": {"update_multi": true},
        "header": {"title": label(title, ""), "template": color},
        "body": {"elements": elements},
    })
}

/// Asks for a decision. Nobody can approve here what the card does not show in full.
fn request(approval: &Approval, conversation: &str) -> Content {
    let approve = button(APPROVE, "primary", approval, conversation, true);
    let decline = button(DECLINE, "danger", approval, conversation, false);
    let whole = card(&approval_card(
        approval,
        ASKS,
        "orange",
        vec![approve, decline.clone()],
    ));
    if sent_bytes(&whole.body) <= MAX_CARD_BYTES {
        return whole;
    }
    card(&json!({
        "schema": "2.0",
        "config": {"update_multi": true},
        "header": {"title": label(ASKS, ""), "template": "orange"},
        "body": {"elements": [
            verbatim(&approval.tool_id),
            {"tag": "div", "text": label(TOO_LONG, "")},
            decline,
        ]},
    }))
}

/// What takes the place of the card once `sender` has decided.
pub(super) fn decided(approval: &Approval, approve: bool, sender: &str) -> Option<Value> {
    let (title, color) = if approve {
        (APPROVED, "green")
    } else {
        (DECLINED, "grey")
    };
    // The ID comes from the platform, and it shows as the person's name.
    let person = json!({"tag": "markdown", "content": format!("<at id={sender}></at>")});
    let card = approval_card(approval, title, color, vec![person]);
    (sent_bytes(&card.to_string()) <= MAX_CARD_BYTES).then_some(card)
}

/// A short hint for the person who pressed a button.
pub(super) fn toast(kind: &str, (english, chinese): Text, suffix: &str) -> Value {
    let english = format!("{english}{suffix}");
    json!({
        "type": kind,
        "content": english,
        "i18n": {"en_us": english, "zh_cn": format!("{chinese}{suffix}")},
    })
}

pub(super) fn decision_text(approve: bool) -> Text {
    if approve { APPROVED } else { DECLINED }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ApprovalStatus;

    fn approval(input: Value) -> Approval {
        Approval {
            id: "a1".into(),
            run_id: "r1".into(),
            call_id: "c1".into(),
            tool_id: "shell".into(),
            input,
            definition_version: "1".into(),
            status: ApprovalStatus::Pending,
            reason: None,
        }
    }

    #[test]
    fn a_reply_cannot_mention_anyone() {
        let (shown, plain) = reply("a < b, <at id=all></at> and < AT user_id=\"all\">");
        for body in [shown.body, plain.unwrap().body] {
            assert!(!body.contains("<at") && !body.contains("< AT"), "{body}");
            assert!(body.contains("a < b"), "{body}");
        }
    }

    #[test]
    fn long_replies_are_plain_text_and_very_long_ones_are_cut() {
        let (content, fallback) = reply("short");
        assert_eq!(
            (content.kind, fallback.unwrap().kind),
            ("interactive", "text")
        );
        let (content, _) = reply(&"长\n".repeat(8_000));
        assert_eq!(content.kind, "text");
        assert!(!content.body.contains("[…]"));
        let (content, _) = reply(&"长\"\n".repeat(80_000));
        let bytes = sent_bytes(&content.body);
        assert!((130_000..=MAX_TEXT_BYTES).contains(&bytes), "{bytes}");
        assert!(content.body.ends_with("[…]\"}"));
    }

    #[test]
    fn what_a_card_cannot_show_in_full_cannot_be_approved_there() {
        let short = request(&approval(json!({"command": "ls"})), "oc_1");
        assert!(short.body.contains("\"approve\":true"));
        let long = request(&approval(json!({"command": "x".repeat(40_000)})), "oc_1");
        assert!(!long.body.contains("\"approve\":true"));
        assert!(long.body.contains("\"approve\":false"));
        assert!(sent_bytes(&long.body) <= MAX_CARD_BYTES);
    }
}
