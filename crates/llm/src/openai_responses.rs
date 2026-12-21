//! `OpenAI` Responses API 流式推理驱动（`/responses` SSE 解析 + 终态完整性校验 + 保序工具调用）。

use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    catalog::ResolvedModel,
    error::LlmError,
    secret::ApiKey,
    transport::{audio_format_from_mime, post_sse_stream},
    types::{
        CompletionRequest, CompletionResponse, ContentPart, ModelMessage, ReasoningBlock,
        StreamDelta, TokenUsage, ToolCallRequest,
    },
};

#[cfg(test)]
mod tests;

#[derive(Default)]
struct PartialResponsesCall {
    key: String,
    call_id: String,
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct ResponsesEvent {
    #[serde(rename = "type")]
    event_type: String,
    #[serde(default)]
    delta: Option<String>,
    #[serde(default)]
    item_id: Option<String>,
    #[serde(default)]
    item: Option<ResponsesItem>,
    #[serde(default)]
    response: Option<ResponsesCompletedPayload>,
}

#[derive(Deserialize)]
struct ResponsesItem {
    #[serde(default)]
    id: Option<String>,
    #[serde(rename = "type", default)]
    item_type: Option<String>,
    #[serde(default)]
    call_id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[derive(Deserialize)]
struct ResponsesCompletedPayload {
    #[serde(default)]
    usage: Option<ResponsesUsage>,
}

#[derive(Deserialize)]
struct ResponsesUsage {
    #[serde(default)]
    input_tokens: u64,
    #[serde(default)]
    output_tokens: u64,
    #[serde(default)]
    input_tokens_details: Option<ResponsesInputDetails>,
}

#[derive(Deserialize)]
struct ResponsesInputDetails {
    #[serde(default)]
    cached_tokens: u64,
}

pub(crate) async fn stream_responses_completion(
    http: &Client,
    route: &ResolvedModel<'_>,
    api_key: &ApiKey,
    req: &CompletionRequest,
    on_delta: &mut (dyn FnMut(StreamDelta) + Send),
    cancel: &CancellationToken,
) -> Result<CompletionResponse, LlmError> {
    let endpoint = format!("{}/responses", route.provider.base_url);
    let payload = build_responses_payload(req, route)?;
    let mut acc = ResponsesAccumulator::default();

    post_sse_stream(http, &endpoint, api_key, &payload, cancel, |data| {
        acc.feed_sse_data(data, on_delta)
    })
    .await?;

    acc.finalize_stream()
}

#[derive(Default)]
pub(crate) struct ResponsesAccumulator {
    text: String,
    reasoning: String,
    tool_calls: Vec<PartialResponsesCall>,
    usage: Option<TokenUsage>,
    completed: bool,
}

impl ResponsesAccumulator {
    pub(crate) fn feed_sse_data(
        &mut self,
        data: &str,
        on_delta: &mut (dyn FnMut(StreamDelta) + Send),
    ) -> Result<bool, LlmError> {
        let trimmed = data.trim();
        if trimmed.is_empty() {
            return Ok(false);
        }
        if trimmed == "[DONE]" {
            return Ok(true);
        }

        let evt: ResponsesEvent =
            serde_json::from_str(trimmed).map_err(|err| LlmError::Stream {
                message: "failed to parse responses SSE event".to_owned(),
                source: Some(Box::new(err)),
            })?;

        match evt.event_type.as_str() {
            "response.output_text.delta" => {
                if let Some(delta) = evt.delta
                    && !delta.is_empty()
                {
                    self.text.push_str(&delta);
                    on_delta(StreamDelta::Text(delta));
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                if let Some(delta) = evt.delta
                    && !delta.is_empty()
                {
                    self.reasoning.push_str(&delta);
                    on_delta(StreamDelta::Reasoning(delta));
                }
            }
            "response.output_item.added" | "response.output_item.done" => {
                if let Some(item) = evt.item
                    && item.item_type.as_deref() == Some("function_call")
                    && let Some(key) = item.id.or_else(|| item.call_id.clone())
                {
                    self.upsert_call(&key, |entry| {
                        if let Some(call_id) = item.call_id
                            && !call_id.is_empty()
                        {
                            entry.call_id = call_id;
                        }
                        if let Some(name) = item.name
                            && !name.is_empty()
                        {
                            entry.name = name;
                        }
                        if let Some(args) = item.arguments
                            && !args.is_empty()
                        {
                            entry.arguments = args;
                        }
                    });
                }
            }
            "response.function_call_arguments.delta" => {
                if let (Some(key), Some(delta)) = (evt.item_id, evt.delta)
                    && !delta.is_empty()
                {
                    self.upsert_call(&key, |entry| entry.arguments.push_str(&delta));
                }
            }
            "response.completed" => {
                self.completed = true;
                if let Some(payload) = evt.response
                    && let Some(usage) = payload.usage
                {
                    self.usage = Some(TokenUsage {
                        input_tokens: usage.input_tokens,
                        output_tokens: usage.output_tokens,
                        cached_input_tokens: usage
                            .input_tokens_details
                            .map_or(0, |details| details.cached_tokens),
                    });
                }
                return Ok(true);
            }
            "response.failed" | "response.incomplete" | "error" => {
                return Err(LlmError::Stream {
                    message: format!(
                        "upstream responses stream terminated with '{}'",
                        evt.event_type
                    ),
                    source: None,
                });
            }
            _ => {}
        }

        Ok(false)
    }

    pub(crate) fn finalize_stream(self) -> Result<CompletionResponse, LlmError> {
        if !self.completed {
            return Err(LlmError::Stream {
                message: "responses SSE stream ended before response.completed".to_owned(),
                source: None,
            });
        }
        Ok(self.finish())
    }

    pub(crate) fn finish(self) -> CompletionResponse {
        let reasoning = (!self.reasoning.is_empty()).then_some(ReasoningBlock {
            text: self.reasoning,
        });
        let tool_calls = self
            .tool_calls
            .into_iter()
            .filter(|tc| !tc.name.is_empty())
            .map(|tc| ToolCallRequest {
                id: tc.call_id,
                name: tc.name,
                arguments_json: tc.arguments,
            })
            .collect();
        CompletionResponse {
            text: self.text,
            reasoning,
            tool_calls,
            usage: self.usage,
        }
    }

    fn upsert_call(&mut self, key: &str, update: impl FnOnce(&mut PartialResponsesCall)) {
        if let Some(existing) = self.tool_calls.iter_mut().find(|c| c.key == key) {
            update(existing);
            return;
        }
        let mut created = PartialResponsesCall {
            key: key.to_owned(),
            call_id: String::new(),
            name: String::new(),
            arguments: String::new(),
        };
        update(&mut created);
        self.tool_calls.push(created);
    }
}

fn build_responses_payload(
    req: &CompletionRequest,
    route: &ResolvedModel<'_>,
) -> Result<Value, LlmError> {
    let mut input = Vec::new();
    for msg in &req.messages {
        match msg {
            ModelMessage::System { name: _, text } => {
                input.push(json!({ "role": "developer", "content": text }));
            }
            ModelMessage::User { parts } => {
                let mut encoded = Vec::with_capacity(parts.len());
                for p in parts {
                    match p {
                        ContentPart::Text(text) => {
                            encoded.push(json!({ "type": "input_text", "text": text }));
                        }
                        ContentPart::Media {
                            mime_type,
                            data_base64,
                            filename: _,
                        } => {
                            if mime_type.starts_with("image/") {
                                encoded.push(json!({
                                    "type": "input_image",
                                    "image_url": format!("data:{mime_type};base64,{data_base64}")
                                }));
                            } else if let Some(fmt) = audio_format_from_mime(mime_type) {
                                encoded.push(json!({
                                    "type": "input_audio",
                                    "input_audio": { "data": data_base64, "format": fmt }
                                }));
                            } else {
                                return Err(LlmError::UnsupportedMedia {
                                    model_id: req.model_id.clone(),
                                    mime_type: mime_type.clone(),
                                });
                            }
                        }
                    }
                }
                input.push(json!({ "role": "user", "content": encoded }));
            }
            ModelMessage::Assistant {
                text,
                reasoning: _,
                tool_calls,
            } => {
                if !text.is_empty() {
                    input.push(json!({ "role": "assistant", "content": text }));
                }
                for tc in tool_calls {
                    input.push(json!({
                        "type": "function_call",
                        "call_id": tc.id,
                        "name": tc.name,
                        "arguments": tc.arguments_json,
                    }));
                }
            }
            ModelMessage::Tool {
                call_id,
                name: _,
                output,
            } => {
                input.push(json!({
                    "type": "function_call_output",
                    "call_id": call_id,
                    "output": output,
                }));
            }
        }
    }

    let mut body = json!({
        "model": route.upstream_id,
        "instructions": req.system,
        "input": input,
        "stream": true,
    });

    if !req.tools.is_empty() {
        let mut tools = Vec::with_capacity(req.tools.len());
        for t in &req.tools {
            let params: Value = serde_json::from_str(&t.parameters_schema_json).map_err(|err| {
                LlmError::Stream {
                    message: format!("invalid tool parameters schema for '{}'", t.name),
                    source: Some(Box::new(err)),
                }
            })?;
            tools.push(json!({
                "type": "function",
                "name": t.name,
                "description": t.description,
                "parameters": params,
            }));
        }
        if let Some(obj) = body.as_object_mut() {
            obj.insert("tools".to_owned(), Value::Array(tools));
        }
    }

    Ok(body)
}
