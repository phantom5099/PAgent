//! 共享 HTTP POST + 有界脱敏错误读取 + `biased` 取消优先的 SSE 传输辅助模块。

use std::error::Error;

use eventsource_stream::Eventsource;
use futures_util::{Stream, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{error::LlmError, secret::ApiKey};

const MAX_ERROR_BODY_BYTES: usize = 8 * 1024;

#[derive(Deserialize)]
struct SafeErrorEnvelope {
    #[serde(default)]
    error: Option<SafeErrorDetail>,
}

#[derive(Deserialize)]
struct SafeErrorDetail {
    #[serde(rename = "type", default)]
    error_type: Option<String>,
    #[serde(default)]
    code: Option<Value>,
}

/// 发起带取消优先级的 SSE POST 请求并逐帧交由回调处理；回调返回 `Ok(true)` 时提前结束读取。
pub(crate) async fn post_sse_stream<F>(
    http: &Client,
    endpoint: &str,
    api_key: &ApiKey,
    payload: &Value,
    cancel: &CancellationToken,
    on_data: F,
) -> Result<(), LlmError>
where
    F: FnMut(&str) -> Result<bool, LlmError>,
{
    if cancel.is_cancelled() {
        return Err(LlmError::Cancelled);
    }

    let send_fut = http
        .post(endpoint)
        .bearer_auth(api_key.expose_secret())
        .json(payload)
        .send();

    let response = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(LlmError::Cancelled),
        res = send_fut => {
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            res.map_err(|err| LlmError::Http {
                status: err.status().map(|s| s.as_u16()),
                message: "failed to send model completion request".to_owned(),
                source: Some(Box::new(err)),
            })?
        }
    };

    let status = response.status();
    if !status.is_success() {
        let raw = read_bounded_error_body(response, cancel).await?;
        let summary = summarize_redacted_http_error(status.as_u16(), &raw);
        return Err(LlmError::Http {
            status: Some(status.as_u16()),
            message: summary,
            source: None,
        });
    }

    consume_sse_byte_stream(response.bytes_stream(), cancel, on_data).await
}

/// 消费任意字节流并按 SSE 帧交由回调处理；回调返回 `Ok(true)` 时停止读取，否则读至 EOF。
pub(crate) async fn consume_sse_byte_stream<S, B, E, F>(
    bytes_stream: S,
    cancel: &CancellationToken,
    mut on_data: F,
) -> Result<(), LlmError>
where
    S: Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: Error + Send + Sync + 'static,
    F: FnMut(&str) -> Result<bool, LlmError>,
{
    let mut stream = bytes_stream.eventsource();
    loop {
        let next_event = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(LlmError::Cancelled),
            item = stream.next() => item,
        };
        if cancel.is_cancelled() {
            return Err(LlmError::Cancelled);
        }
        let Some(event_res) = next_event else {
            return Ok(());
        };
        let event = event_res.map_err(|err| LlmError::Stream {
            message: "SSE framing error".to_owned(),
            source: Some(Box::new(err)),
        })?;
        if on_data(&event.data)? {
            return Ok(());
        }
    }
}

async fn read_bounded_error_body(
    mut response: reqwest::Response,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, LlmError> {
    let mut buf = Vec::new();
    while buf.len() < MAX_ERROR_BODY_BYTES {
        let next_chunk = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(LlmError::Cancelled),
            chunk = response.chunk() => chunk,
        };
        if cancel.is_cancelled() {
            return Err(LlmError::Cancelled);
        }
        match next_chunk {
            Ok(Some(bytes)) => {
                let remaining = MAX_ERROR_BODY_BYTES.saturating_sub(buf.len());
                let take = bytes.len().min(remaining);
                if let Some(slice) = bytes.get(..take) {
                    buf.extend_from_slice(slice);
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    Ok(buf)
}

/// 将上游流内 `error.type` / `error.code` 收敛为内置协议真实使用的稳定静态错误标识，绝不回显任何外来原文。
pub(crate) fn summarize_redacted_error_fields(
    error_type: Option<&str>,
    code: Option<&Value>,
    prefix: &str,
) -> String {
    match classify_known_error(error_type, code) {
        Some(category) => format!("{prefix} ({category})"),
        None => prefix.to_owned(),
    }
}

/// 基于固定 HTTP 状态码（含标准 `StatusCode::canonical_reason`）与稳定上游错误标识生成脱敏摘要，绝不将原始响应体或外来字段拼入日志。
pub(crate) fn summarize_redacted_http_error(status: u16, raw_body: &[u8]) -> String {
    let body_category = serde_json::from_slice::<SafeErrorEnvelope>(raw_body)
        .ok()
        .and_then(|parsed| parsed.error)
        .and_then(|d| classify_known_error(d.error_type.as_deref(), d.code.as_ref()));
    let reason = body_category.or_else(|| {
        reqwest::StatusCode::from_u16(status)
            .ok()
            .and_then(|s| s.canonical_reason())
    });
    match reason {
        Some(label) => format!("upstream rejected request with HTTP status {status} ({label})"),
        None => format!("upstream rejected request with HTTP status {status}"),
    }
}

pub(crate) fn audio_format_from_mime(mime_type: &str) -> Option<&'static str> {
    match mime_type {
        "audio/wav" | "audio/x-wav" => Some("wav"),
        "audio/mpeg" | "audio/mp3" => Some("mp3"),
        "audio/ogg" => Some("ogg"),
        "audio/flac" => Some("flac"),
        _ => None,
    }
}

fn classify_known_error(error_type: Option<&str>, code: Option<&Value>) -> Option<&'static str> {
    code.and_then(Value::as_str)
        .and_then(known_upstream_code)
        .or_else(|| error_type.and_then(known_upstream_code))
}

fn known_upstream_code(token: &str) -> Option<&'static str> {
    match token.trim() {
        "invalid_api_key" | "authentication_error" => Some("authentication_error"),
        "insufficient_quota" | "insufficient_balance" => Some("insufficient_quota"),
        "rate_limit_error" | "rate_limit_exceeded" => Some("rate_limit_exceeded"),
        "context_length_exceeded" => Some("context_length_exceeded"),
        "model_not_found" => Some("model_not_found"),
        "invalid_request_error" => Some("invalid_request_error"),
        "server_error" => Some("server_error"),
        _ => None,
    }
}
