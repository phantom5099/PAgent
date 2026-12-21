use pagent::sessions::{StoredPart, StoredToolCall, TurnId, UiTurnItemView, UiTurnView};
use serde_json::Value;

use super::map_ui_turn;

#[test]
fn session_history_preserves_assistant_text_after_tool_calls() {
    let ui_json: Value = serde_json::to_value(map_ui_turn(UiTurnView {
        turn_id: TurnId::FIRST,
        items: vec![
            UiTurnItemView::UserMessage {
                parts: vec![StoredPart::Text {
                    text: "hello".to_owned(),
                }],
            },
            UiTurnItemView::ToolCall {
                call: StoredToolCall {
                    id: "tc-1".to_owned(),
                    name: "read_file".to_owned(),
                    arguments_json: "{}".to_owned(),
                },
            },
            UiTurnItemView::AssistantMessage {
                content: "echo:gpt-5.4".to_owned(),
            },
        ],
    }))
    .unwrap();
    assert_eq!(ui_json["turnId"], 1);
    assert_eq!(ui_json["items"][2]["type"], "assistant_message");
    assert_eq!(ui_json["items"][2]["content"], "echo:gpt-5.4");
}
