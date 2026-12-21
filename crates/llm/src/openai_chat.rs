//! `OpenAI` Chat Completions 与 `DeepSeek` 推理流驱动（纯 SSE 解析 + `CancellationToken` 取消即中止）。

use std::collections::BTreeMap;

use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    catalog::ResolvedModel,
    error::LlmError,
    secret::ApiKey,
    transport::{audio_format_from_mime, post_sse_stream, summarize_redacted_error_fields},
    types::{
        CompletionRequest, CompletionResponse, ContentPart, ModelMessage, ReasoningBlock,
        StreamDelta, TokenUsage, ToolCallRequest,
    },
};

#[cfg(test)]
mod tests;

#[derive(Default)]
struct PartialToolCall {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct ChatChunk {
    #[serde(default)]
    choices: Vec<ChatChoice>,
    #[serde(default)]
    usage: Option<ChatUsage>,
    #[serde(default)]
    error: Option<ChatStreamError>,
}

#[derive(Deserialize)]
struct ChatStreamError {
    #[serde(rename = "type", default)]
    error_type: Option<String>,
    #[serde(default)]
    code: Option<Value>,
}

#[derive(Deserialize)]
struct ChatChoice {
    #[serde(default)]
    delta: ChatDelta,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Default, Deserialize)]
struct ChatDelta {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ChatToolCallDelta>,
}

#[derive(Deserialize)]
struct ChatToolCallDelta {
    #[serde(default)]
    index: usize,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    function: Option<ChatFunctionDelta>,
}

#[derive(Deserialize)]
struct ChatFunctionDelta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[derive(Deserialize)]
struct ChatUsage {
    #[serde(default)]
    prompt_tokens: u64,
    #[serde(default)]
    completion_tokens: u64,
    #[serde(default)]
    prompt_tokens_details: Option<ChatPromptDetails>,
}

#[derive(Deserialize)]
struct ChatPromptDetails {
    #[serde(default)]
    cached_tokens: u64,
}

pub(crate) async fn stream_chat_completion(
    http: &Client,
    route: &ResolvedModel<'_>,
    api_key: &ApiKey,
    req: &CompletionRequest,
    on_delta: &mut (dyn FnMut(StreamDelta) + Send),
    cancel: &CancellationToken,
) -> Result<CompletionResponse, LlmError> {
    let endpoint = format!("{}/chat/completions", route.provider.base_url);
    let payload = build_chat_payload(req, route)?;
    let mut acc = ChatAccumulator::default();

    post_sse_stream(http, &endpoint, api_key, &payload, cancel, |data| {
        acc.feed_sse_data(data, on_delta)
    })
    .await?;

    acc.finalize_stream()
}

#[derive(Default)]
pub(crate) struct ChatAccumulator {
    text: String,
    reasoning: String,
    tool_calls: BTreeMap<usize, PartialToolCall>,
    usage: Option<TokenUsage>,
    saw_finish_reason: bool,
    saw_done: bool,
}

impl ChatAccumulator {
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
            self.saw_done = true;
            return Ok(true);
        }

        let chunk: ChatChunk = serde_json::from_str(trimmed).map_err(|err| LlmError::Stream {
            message: "failed to parse chat SSE chunk".to_owned(),
            source: Some(Box::new(err)),
        })?;

        if let Some(err) = chunk.error {
            let message = summarize_redacted_error_fields(
                err.error_type.as_deref(),
                err.code.as_ref(),
                "upstream chat stream error",
            );
            return Err(LlmError::Stream {
                message,
                source: None,
            });
        }

        if let Some(usage) = chunk.usage {
            self.usage = Some(TokenUsage {
                input_tokens: usage.prompt_tokens,
                output_tokens: usage.completion_tokens,
                cached_input_tokens: usage
                    .prompt_tokens_details
                    .map_or(0, |details| details.cached_tokens),
            });
        }

        for choice in chunk.choices {
            if choice
                .finish_reason
                .as_deref()
                .is_some_and(|r| !r.trim().is_empty())
            {
                self.saw_finish_reason = true;
            }
            if let Some(rc) = choice.delta.reasoning_content
                && !rc.is_empty()
            {
                self.reasoning.push_str(&rc);
                on_delta(StreamDelta::Reasoning(rc));
            }
            if let Some(content) = choice.delta.content
                && !content.is_empty()
            {
                self.text.push_str(&content);
                on_delta(StreamDelta::Text(content));
            }
            for tc in choice.delta.tool_calls {
                let entry = self.tool_calls.entry(tc.index).or_default();
                if let Some(id) = tc.id
                    && !id.is_empty()
                {
                    entry.id = id;
                }
                if let Some(func) = tc.function {
                    if let Some(name) = func.name
                        && !name.is_empty()
                    {
                        entry.name.push_str(&name);
                    }
                    if let Some(args) = func.arguments
                        && !args.is_empty()
                    {
                        entry.arguments.push_str(&args);
                    }
                }
            }
        }

        Ok(false)
    }

    pub(crate) fn finalize_stream(self) -> Result<CompletionResponse, LlmError> {
        if !self.saw_done && !self.saw_finish_reason {
            return Err(LlmError::Stream {
                message: "chat SSE stream ended before [DONE] or finish_reason".to_owned(),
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
            .into_values()
            .filter(|tc| !tc.name.is_empty())
            .map(|tc| ToolCallRequest {
                id: tc.id,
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
}

fn build_chat_payload(
    req: &CompletionRequest,
    route: &ResolvedModel<'_>,
) -> Result<Value, LlmError> {
    let mut messages = Vec::with_capacity(req.messages.len() + 1);
    if !req.system.is_empty() {
        messages.push(json!({ "role": "system", "content": req.system }));
    }
    for msg in &req.messages {
        messages.push(encode_chat_message(&req.model_id, msg)?);
    }

    let mut body = json!({
        "model": route.upstream_id,
        "messages": messages,
        "stream": true,
        "stream_options": { "include_usage": true },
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
                "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": params,
                }
            }));
        }
        if let Some(obj) = body.as_object_mut() {
            obj.insert("tools".to_owned(), Value::Array(tools));
        }
    }

    Ok(body)
}

fn encode_chat_message(model_id: &str, msg: &ModelMessage) -> Result<Value, LlmError> {
    match msg {
        ModelMessage::System { name, text } => {
            let mut obj = json!({ "role": "system", "content": text });
            if let Some(n) = name
                && let Some(map) = obj.as_object_mut()
            {
                map.insert("name".to_owned(), Value::String(n.clone()));
            }
            Ok(obj)
        }
        ModelMessage::User { parts } => {
            if let [ContentPart::Text(single)] = parts.as_slice() {
                return Ok(json!({ "role": "user", "content": single }));
            }
            let mut encoded = Vec::with_capacity(parts.len());
            for part in parts {
                match part {
                    ContentPart::Text(text) => {
                        encoded.push(json!({ "type": "text", "text": text }));
                    }
                    ContentPart::Media {
                        mime_type,
                        data_base64,
                        filename: _,
                    } => {
                        if mime_type.starts_with("image/") {
                            let data_url = format!("data:{mime_type};base64,{data_base64}");
                            encoded.push(json!({
                                "type": "image_url",
                                "image_url": { "url": data_url }
                            }));
                        } else if let Some(fmt) = audio_format_from_mime(mime_type) {
                            encoded.push(json!({
                                "type": "input_audio",
                                "input_audio": { "data": data_base64, "format": fmt }
                            }));
                        } else {
                            return Err(LlmError::UnsupportedMedia {
                                model_id: model_id.to_owned(),
                                mime_type: mime_type.clone(),
                            });
                        }
                    }
                }
            }
            Ok(json!({ "role": "user", "content": encoded }))
        }
        ModelMessage::Assistant {
            text,
            reasoning,
            tool_calls,
        } => {
            let mut obj = json!({ "role": "assistant", "content": text });
            if let Some(map) = obj.as_object_mut() {
                if let Some(r) = reasoning {
                    map.insert(
                        "reasoning_content".to_owned(),
                        Value::String(r.text.clone()),
                    );
                }
                if !tool_calls.is_empty() {
                    let tcs: Vec<Value> = tool_calls
                        .iter()
                        .map(|tc| {
                            json!({
                                "id": tc.id,
                                "type": "function",
                                "function": {
                                    "name": tc.name,
                                    "arguments": tc.arguments_json,
                                }
                            })
                        })
                        .collect();
                    map.insert("tool_calls".to_owned(), Value::Array(tcs));
                }
            }
            Ok(obj)
        }
        ModelMessage::Tool {
            call_id,
            name,
            output,
        } => Ok(json!({
            "role": "tool",
            "tool_call_id": call_id,
            "name": name,
            "content": output,
        })),
    }
}
