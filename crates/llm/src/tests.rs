use tokio_util::sync::CancellationToken;

use crate::{
    error::LlmError,
    openai_chat::ChatAccumulator,
    openai_responses::ResponsesAccumulator,
    secret::ApiKey,
    transport::{consume_sse_byte_stream, summarize_redacted_http_error},
    types::{StreamDelta, TokenUsage},
};

#[test]
fn api_key_redacts_debug_and_display_and_rejects_invalid_values() {
    let key = ApiKey::parse(" sk-secret-12345 ".to_owned()).unwrap();
    assert_eq!(format!("{key}"), "[REDACTED]");
    assert_eq!(format!("{key:?}"), "[REDACTED]");
    assert_eq!(key.expose_secret(), "sk-secret-12345");

    for raw in ["   ", "sk-bad\nheader", "sk-has space"] {
        assert!(matches!(
            ApiKey::parse(raw.to_owned()),
            Err(LlmError::InvalidApiKey)
        ));
    }
}

#[test]
fn chat_accumulator_merges_non_empty_tool_ids_and_rejects_stream_errors() {
    let mut acc = ChatAccumulator::default();
    let mut deltas = Vec::new();

    let done1 = acc
        .feed_sse_data(
            r#"{"choices":[{"delta":{"reasoning_content":"think "}}]}"#,
            &mut |d| deltas.push(d),
        )
        .unwrap();
    assert!(!done1);

    acc.feed_sse_data(
        r#"{"choices":[{"delta":{"content":"hello","tool_calls":[{"index":0,"id":"call_1","function":{"name":"read","arguments":"{\"p\":"}}]}}]}"#,
        &mut |d| deltas.push(d),
    )
    .unwrap();
    // 后续分片携带空字符串 id/name 不得覆写已有 id
    acc.feed_sse_data(
        r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"","function":{"name":"","arguments":"\"a\"}"}}]}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":4}}}"#,
        &mut |d| deltas.push(d),
    )
    .unwrap();
    let finished = acc
        .feed_sse_data("[DONE]", &mut |d| deltas.push(d))
        .unwrap();
    assert!(finished);

    assert_eq!(
        deltas,
        vec![
            StreamDelta::Reasoning("think ".to_owned()),
            StreamDelta::Text("hello".to_owned()),
        ]
    );
    let resp = acc.finish();
    assert_eq!(resp.text, "hello");
    assert_eq!(resp.reasoning.unwrap().text, "think ");
    assert_eq!(resp.tool_calls.len(), 1);
    assert_eq!(resp.tool_calls[0].id, "call_1");
    assert_eq!(resp.tool_calls[0].arguments_json, r#"{"p":"a"}"#);
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 10,
            output_tokens: 5,
            cached_input_tokens: 4,
        })
    );

    let mut err_acc = ChatAccumulator::default();
    let stream_err = err_acc
        .feed_sse_data(
            r#"{"error":{"type":"rate_limit_error","code":"429"}}"#,
            &mut |_| {},
        )
        .unwrap_err();
    assert!(matches!(stream_err, LlmError::Stream { .. }));
}

#[test]
fn responses_accumulator_parses_deltas_rejects_failed_and_tracks_completion() {
    let mut acc = ResponsesAccumulator::default();
    let mut deltas = Vec::new();

    acc.feed_sse_data(
        r#"{"type":"response.reasoning_summary_text.delta","delta":"step1"}"#,
        &mut |d| deltas.push(d),
    )
    .unwrap();
    let delta_done = acc
        .feed_sse_data(
            r#"{"type":"response.output_text.delta","delta":"answer"}"#,
            &mut |d| deltas.push(d),
        )
        .unwrap();
    assert!(!delta_done);
    let done = acc
        .feed_sse_data(
            r#"{"type":"response.completed","response":{"usage":{"input_tokens":20,"output_tokens":7,"input_tokens_details":{"cached_tokens":3}}}}"#,
            &mut |d| deltas.push(d),
        )
        .unwrap();
    assert!(done);

    let resp = acc.finalize_stream().unwrap();
    assert_eq!(resp.text, "answer");
    assert_eq!(resp.reasoning.unwrap().text, "step1");
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 20,
            output_tokens: 7,
            cached_input_tokens: 3,
        })
    );

    let mut failed = ResponsesAccumulator::default();
    let err = failed
        .feed_sse_data(r#"{"type":"response.failed"}"#, &mut |_| {})
        .unwrap_err();
    assert!(matches!(err, LlmError::Stream { .. }));
}

#[test]
fn redacted_http_error_summary_never_leaks_secret_or_raw_message() {
    let raw = br#"{"error":{"type":"invalid_request_error","code":"invalid_api_key","message":"Incorrect API key provided: sk-TOP-SECRET-999"}}"#;
    let summary = summarize_redacted_http_error(401, raw);
    assert!(!summary.contains("sk-TOP-SECRET-999"));
    assert!(summary.contains("401"));
    assert!(summary.contains("authentication_error"));

    // 即便外来 type/code 本身完全由 <=64 位 [A-Za-z0-9_.-] 组成（如形似密钥的 token），也严禁把外来原文拼进错误或日志
    let token_leak_body =
        br#"{"error":{"type":"sk-TYPE_TOKEN-123","code":"sk-CODE_TOKEN.456","message":"raw"}}"#;
    let redacted_unknown = summarize_redacted_http_error(599, token_leak_body);
    assert!(!redacted_unknown.contains("sk-TYPE_TOKEN-123"));
    assert!(!redacted_unknown.contains("sk-CODE_TOKEN.456"));
    assert_eq!(
        redacted_unknown,
        "upstream rejected request with HTTP status 599"
    );

    let mut chat = ChatAccumulator::default();
    let err = chat
        .feed_sse_data(
            r#"{"error":{"type":"sk-LEAK_123","code":"sk-LEAK_456","message":"raw secret"}}"#,
            &mut |_| {},
        )
        .unwrap_err();
    let rendered = err.to_string();
    assert!(!rendered.contains("sk-LEAK_123"));
    assert!(!rendered.contains("sk-LEAK_456"));
    assert!(!rendered.contains("raw secret"));
}

#[tokio::test]
async fn chat_and_responses_sse_streams_reject_truncated_eof_and_require_protocol_completion() {
    let cancel = CancellationToken::new();

    // 1. Chat: 收到 [DONE] 或 finish_reason（含后续 usage 帧）返回 Ok，裸 EOF 返回 LlmError::Stream
    let chat_done_bytes =
        "data: {\"choices\":[{\"delta\":{\"content\":\"part\"}}]}\n\ndata: [DONE]\n\n";
    let mut chat_done = ChatAccumulator::default();
    consume_sse_byte_stream(
        futures_util::stream::iter([Ok::<_, std::io::Error>(chat_done_bytes.as_bytes())]),
        &cancel,
        |data| chat_done.feed_sse_data(data, &mut |_| {}),
    )
    .await
    .unwrap();
    assert_eq!(chat_done.finalize_stream().unwrap().text, "part");

    let chat_finish_with_usage = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5}}\n\n",
    );
    let mut chat_finish = ChatAccumulator::default();
    consume_sse_byte_stream(
        futures_util::stream::iter([Ok::<_, std::io::Error>(chat_finish_with_usage.as_bytes())]),
        &cancel,
        |data| chat_finish.feed_sse_data(data, &mut |_| {}),
    )
    .await
    .unwrap();
    let finished = chat_finish.finalize_stream().unwrap();
    assert_eq!(finished.text, "ok");
    assert_eq!(
        finished.usage,
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 5,
            cached_input_tokens: 0,
        })
    );

    let chat_truncated_bytes = "data: {\"choices\":[{\"delta\":{\"content\":\"half\"}}]}\n\n";
    let mut chat_trunc = ChatAccumulator::default();
    consume_sse_byte_stream(
        futures_util::stream::iter([Ok::<_, std::io::Error>(chat_truncated_bytes.as_bytes())]),
        &cancel,
        |data| chat_trunc.feed_sse_data(data, &mut |_| {}),
    )
    .await
    .unwrap();
    assert!(matches!(
        chat_trunc.finalize_stream(),
        Err(LlmError::Stream { .. })
    ));

    // 2. Responses: 仅 response.completed 返回 Ok；裸 EOF 与仅 [DONE] 均必须返回 LlmError::Stream
    let resp_ok_bytes = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"ans\"}\n\ndata: {\"type\":\"response.completed\"}\n\n";
    let mut resp_ok = ResponsesAccumulator::default();
    consume_sse_byte_stream(
        futures_util::stream::iter([Ok::<_, std::io::Error>(resp_ok_bytes.as_bytes())]),
        &cancel,
        |data| resp_ok.feed_sse_data(data, &mut |_| {}),
    )
    .await
    .unwrap();
    assert_eq!(resp_ok.finalize_stream().unwrap().text, "ans");

    for incomplete in [
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"half\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"half\"}\n\ndata: [DONE]\n\n",
    ] {
        let mut acc = ResponsesAccumulator::default();
        consume_sse_byte_stream(
            futures_util::stream::iter([Ok::<_, std::io::Error>(incomplete.as_bytes())]),
            &cancel,
            |data| acc.feed_sse_data(data, &mut |_| {}),
        )
        .await
        .unwrap();
        assert!(matches!(
            acc.finalize_stream(),
            Err(LlmError::Stream { .. })
        ));
    }
}
