use serde_json::json;

use super::{mimo_payload, mimo_text};
use crate::ValidatedAudio;

#[test]
fn mimo_encodes_audio_with_language_and_joins_transcript_parts() {
    let audio = ValidatedAudio::from_bytes(b"ID3".to_vec()).unwrap();
    let body = mimo_payload(audio, "asr", "ZH-cn").unwrap();
    assert_eq!(body["asr_options"]["language"], "zh");
    assert_eq!(
        body["messages"][0]["content"][0]["input_audio"],
        json!({"data": "data:audio/mpeg;base64,SUQz", "format": "mp3"})
    );
    let response = json!({"choices":[{"message":{"content":[{"text":" 早"},{"text":"上好 "}]}}]});
    assert_eq!(mimo_text(&response).unwrap(), "早上好");
}
