//! What arrives from the platform, reduced to what the channel needs.

use serde_json::Value;

/// Separates the chat from the topic in the name of a conversation.
const TOPIC: char = ':';

#[derive(Debug, PartialEq)]
pub(super) enum Incoming {
    Message {
        conversation: String,
        message_id: String,
        sender: String,
        text: String,
    },
    Decision {
        conversation: String,
        approval_id: String,
        approve: bool,
        sender: String,
    },
    /// Other events, messages of bots, and group messages that do not mention this bot.
    Ignored,
}

pub(super) fn chat_of(conversation: &str) -> &str {
    conversation.split(TOPIC).next().unwrap_or(conversation)
}

/// Reads an event. `bot` is the open ID of this bot.
pub(super) fn read(payload: &Value, bot: &str) -> Incoming {
    let event = &payload["event"];
    match payload["header"]["event_type"].as_str() {
        Some("im.message.receive_v1") => message(event, bot),
        Some("card.action.trigger") => decision(event),
        _ => None,
    }
    .unwrap_or(Incoming::Ignored)
}

fn message(event: &Value, bot: &str) -> Option<Incoming> {
    if event["sender"]["sender_type"] != "user" {
        return None;
    }
    let message = &event["message"];
    let mentions: Vec<(&str, &Value)> = message["mentions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|mention| Some((mention["key"].as_str()?, mention)))
        .collect();
    let is_bot = |mention: &Value| mention["id"]["open_id"] == bot;
    if message["chat_type"] != "p2p" && !mentions.iter().any(|(_, mention)| is_bot(mention)) {
        return None;
    }
    let content: Value = serde_json::from_str(message["content"].as_str()?).ok()?;
    let kind = message["message_type"].as_str()?;
    let mut text = match kind {
        "text" => content["text"].as_str()?.to_owned(),
        "post" => rich_text(&content),
        _ => format!("(A message of the type `{kind}` was sent, which cannot be read here.)"),
    };
    // Longer keys first: `@_user_1` is also the beginning of `@_user_10`.
    let mut names = mentions;
    names.sort_by_key(|(key, _)| std::cmp::Reverse(key.len()));
    for (key, mention) in names {
        let name = match mention["name"].as_str() {
            Some(name) if !is_bot(mention) => format!("@{name}"),
            _ => String::new(),
        };
        text = text.replace(key, &name);
    }
    let mut text = text.trim();
    if text.is_empty() {
        // Models refuse a message without content, and it would stay in the conversation.
        text = "(This message has no text.)";
    }
    let chat = message["chat_id"].as_str()?;
    Some(Incoming::Message {
        conversation: match message["thread_id"].as_str() {
            Some(topic) if !topic.is_empty() => format!("{chat}{TOPIC}{topic}"),
            _ => chat.into(),
        },
        message_id: message["message_id"].as_str()?.into(),
        sender: event["sender"]["sender_id"]["open_id"].as_str()?.into(),
        text: text.into(),
    })
}

/// The text of a message with paragraphs, links and the like, as Markdown.
fn rich_text(content: &Value) -> String {
    let title = content["title"].as_str().unwrap_or_default();
    let mut lines = vec![title.to_owned()];
    for paragraph in content["content"].as_array().into_iter().flatten() {
        let mut line = String::new();
        for node in paragraph.as_array().into_iter().flatten() {
            let text = node["text"].as_str().unwrap_or_default();
            match node["tag"].as_str().unwrap_or_default() {
                "a" => {
                    line += &format!("[{text}]({})", node["href"].as_str().unwrap_or_default());
                }
                // The key of a mention, which is replaced like those of plain text.
                "at" => line += node["user_id"].as_str().unwrap_or_default(),
                "img" => line += "(picture)",
                "media" => line += "(video)",
                "code_block" => {
                    let language = node["language"].as_str().unwrap_or_default().to_lowercase();
                    line += &format!("```{language}\n{}\n```", text.trim_end());
                }
                _ => line += text,
            }
        }
        lines.push(line);
    }
    lines.join("\n")
}

fn decision(event: &Value) -> Option<Incoming> {
    let value = &event["action"]["value"];
    let conversation = value["conversation"].as_str()?;
    // A card can be forwarded, and its buttons work there too.
    if event["context"]["open_chat_id"] != chat_of(conversation) {
        return None;
    }
    Some(Incoming::Decision {
        conversation: conversation.into(),
        approval_id: value["approval_id"].as_str()?.into(),
        approve: value["approve"].as_bool()?,
        sender: event["operator"]["open_id"].as_str()?.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(chat_type: &str, kind: &str, content: Value, mentions: Value) -> Value {
        json!({
            "header": {"event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_ann"}},
                "message": {
                    "message_id": "om_1", "chat_id": "oc_1", "chat_type": chat_type,
                    "message_type": kind, "content": content.to_string(), "mentions": mentions,
                },
            },
        })
    }

    fn text(event: &Value) -> String {
        match read(event, "ou_bot") {
            Incoming::Message { text, .. } => text,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_group_is_answered_only_when_the_bot_is_mentioned() {
        let hello = json!({"text": "@_user_1 ask @_user_10 about it"});
        let bot = json!({"key": "@_user_1", "id": {"open_id": "ou_bot"}, "name": "Helper"});
        let bob = json!({"key": "@_user_10", "id": {"open_id": "ou_bob"}, "name": "Bob"});
        let mentioned = event("group", "text", hello.clone(), json!([bot, bob]));
        assert_eq!(text(&mentioned), "ask @Bob about it");
        for (chat_type, mentions, answered) in [
            ("group", json!([bob]), false),
            ("group", json!(null), false),
            ("p2p", json!(null), true),
        ] {
            let read = read(&event(chat_type, "text", hello.clone(), mentions), "ou_bot");
            assert_eq!(read != Incoming::Ignored, answered, "{chat_type}");
        }
    }

    #[test]
    fn topics_have_their_own_conversation_and_bots_are_not_answered() {
        let mut topic = event("p2p", "text", json!({"text": "hi"}), json!([]));
        topic["event"]["message"]["thread_id"] = "omt_7".into();
        let Incoming::Message { conversation, .. } = read(&topic, "ou_bot") else {
            panic!()
        };
        assert_eq!(conversation, "oc_1:omt_7");
        assert_eq!(chat_of(&conversation), "oc_1");
        topic["event"]["sender"]["sender_type"] = "app".into();
        assert_eq!(read(&topic, "ou_bot"), Incoming::Ignored);
    }

    #[test]
    fn rich_text_becomes_markdown_and_other_messages_are_named() {
        let post = json!({"title": "Bug", "content": [
            [{"tag": "at", "user_id": "@_user_1"}, {"tag": "text", "text": " see "},
             {"tag": "a", "text": "this", "href": "https://example.com"}],
            [{"tag": "code_block", "language": "RUST", "text": "fn main() {}\n"}],
            [{"tag": "img", "image_key": "img_1"}],
        ]});
        let bot = json!([{"key": "@_user_1", "id": {"open_id": "ou_bot"}, "name": "Helper"}]);
        assert_eq!(
            text(&event("group", "post", post, bot)),
            "Bug\n see [this](https://example.com)\n```rust\nfn main() {}\n```\n(picture)"
        );
        let mentions = json!([{"key": "@_user_1", "id": {"open_id": "ou_bot"}, "name": "Helper"}]);
        let bare = event("group", "text", json!({"text": "@_user_1 "}), mentions);
        assert_eq!(text(&bare), "(This message has no text.)");
        let picture = event("p2p", "image", json!({"image_key": "img_1"}), json!([]));
        assert!(text(&picture).contains("`image`"));
    }

    #[test]
    fn a_decision_counts_only_in_the_chat_that_was_asked() {
        let mut click = json!({
            "header": {"event_type": "card.action.trigger"},
            "event": {
                "operator": {"open_id": "ou_ann"},
                "action": {"value": {
                    "conversation": "oc_1:omt_7", "approval_id": "a1", "approve": true,
                }},
                "context": {"open_chat_id": "oc_1"},
            },
        });
        assert_eq!(
            read(&click, "ou_bot"),
            Incoming::Decision {
                conversation: "oc_1:omt_7".into(),
                approval_id: "a1".into(),
                approve: true,
                sender: "ou_ann".into(),
            }
        );
        click["event"]["context"]["open_chat_id"] = "oc_2".into();
        assert_eq!(read(&click, "ou_bot"), Incoming::Ignored);
    }
}
