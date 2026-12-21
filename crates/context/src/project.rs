//! 在转录和模型消息间转换内容，按助手回复划分工具调用与结果的配对范围。

use std::collections::{HashMap, HashSet};

use llm::{
    CompletionResponse, ContentPart, ModelMessage, ReasoningBlock, TokenUsage, ToolCallRequest,
};
use session::{
    AssetId, PermissionMode, SettlementKind, StoredPart, StoredReasoning, StoredTokenUsage,
    StoredToolCall, TranscriptRecord, TurnId,
};

pub(crate) const MICRO_COMPACT_MIN_CHARS: usize = 120;

/// 已在阻塞池中加载并编码完成的媒体资产映射（`None` 表示磁盘缺失降级占位）。
pub(crate) struct LoadedMediaEntry {
    pub(crate) mime_type: String,
    pub(crate) data_base64: String,
}

/// 以闭区间列表表示的微压缩回合集合（避免对大跨度 `start..=end` 展开 `HashSet` 放大内存）。
#[derive(Debug, Default)]
pub(crate) struct TurnRanges {
    ranges: Vec<(TurnId, TurnId)>,
}

impl TurnRanges {
    pub(crate) fn insert_range(&mut self, start: TurnId, end: TurnId) {
        if start <= end {
            self.ranges.push((start, end));
        }
    }

    #[must_use]
    pub(crate) fn contains(&self, turn_id: TurnId) -> bool {
        self.ranges
            .iter()
            .any(|&(start, end)| turn_id >= start && turn_id <= end)
    }
}

fn mode_name(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::ReadOnly => "read_only",
        PermissionMode::Workspace => "workspace",
        PermissionMode::FullAccess => "full_access",
    }
}

pub(crate) fn mode_guidance(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::ReadOnly => {
            "Files are read-only and network access is restricted. File tools request temporary write access automatically. Explicitly request a wider sandbox for commands that need it. Full access also removes network isolation."
        }
        PermissionMode::Workspace => {
            "The workspace and platform temporary directory are writable. Network access is restricted. File tools request wider access automatically. Explicitly request full access for commands outside these limits. This also removes network isolation."
        }
        PermissionMode::FullAccess => {
            "File and network access are unrestricted. Shell commands run without OS sandbox isolation."
        }
    }
}

pub(crate) fn permission_message(
    previous: Option<PermissionMode>,
    current: PermissionMode,
) -> ModelMessage {
    let mode = mode_name(current);
    let guidance = mode_guidance(current);
    let text = match previous {
        Some(from) => format!(
            "<permission_mode_changed>\nPermission mode changed from {} to {mode}. {guidance}\n</permission_mode_changed>",
            mode_name(from)
        ),
        None => format!(
            "<permission_mode>\nCurrent permission mode is {mode}. {guidance}\n</permission_mode>"
        ),
    };
    ModelMessage::System {
        name: Some("permission_mode".to_owned()),
        text,
    }
}

fn project_token_usage(usage: Option<TokenUsage>) -> Option<StoredTokenUsage> {
    usage.map(|u| StoredTokenUsage {
        input_tokens: u.input_tokens,
        output_tokens: u.output_tokens,
        cached_input_tokens: u.cached_input_tokens,
    })
}

/// 将本步回复转换为用量、待保存的助手记录和待执行的工具调用。
///
/// 正文为空白且没有工具调用时，第二项为 `None`。第一项仍保留模型报告的用量。
#[must_use]
pub fn project_assistant_response(
    turn_id: TurnId,
    response: CompletionResponse,
) -> (
    Option<StoredTokenUsage>,
    Option<(TranscriptRecord, Vec<StoredToolCall>)>,
) {
    let usage = project_token_usage(response.usage);
    if response.text.trim().is_empty() && response.tool_calls.is_empty() {
        return (usage, None);
    }
    let tool_calls: Vec<StoredToolCall> = response
        .tool_calls
        .into_iter()
        .map(|tc| StoredToolCall {
            id: tc.id,
            name: tc.name,
            arguments_json: tc.arguments_json,
        })
        .collect();
    let record = TranscriptRecord::Assistant {
        turn_id,
        content: response.text,
        reasoning: response.reasoning.map(|r| StoredReasoning { text: r.text }),
        tool_calls: tool_calls.clone(),
        usage,
    };
    (usage, Some((record, tool_calls)))
}

/// 收集可见记录中全部需要从磁盘读取的媒体资产 ID（去重）。
pub(crate) fn collect_needed_assets(records: &[TranscriptRecord]) -> Vec<AssetId> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for rec in records {
        if let TranscriptRecord::User { content, .. } = rec {
            for part in content {
                match part {
                    StoredPart::Text { .. } => {}
                    StoredPart::Media(m) => {
                        if seen.insert(m.asset.clone()) {
                            out.push(m.asset.clone());
                        }
                    }
                }
            }
        }
    }
    out
}

/// 纯内存、不可失败投影：将可见记录切片投影为中立模型消息序列。
pub(crate) fn project_records_slice<'a, I>(
    records: I,
    compacted: &TurnRanges,
    loaded_media: Option<&HashMap<AssetId, Option<LoadedMediaEntry>>>,
) -> Vec<ModelMessage>
where
    I: IntoIterator<Item = &'a TranscriptRecord>,
{
    let mut raw_messages = Vec::new();
    let mut permission = None;

    for rec in records {
        match rec {
            TranscriptRecord::SessionMeta(meta) => {
                raw_messages.push(permission_message(permission, meta.permission_mode));
                permission = Some(meta.permission_mode);
            }
            TranscriptRecord::Rollback { .. }
            | TranscriptRecord::Compact { .. }
            | TranscriptRecord::InboxObserved { .. } => {}
            TranscriptRecord::User { content, .. } => {
                let parts = project_user_parts(content, loaded_media);
                raw_messages.push(ModelMessage::User { parts });
            }
            TranscriptRecord::Assistant {
                content,
                reasoning,
                tool_calls,
                ..
            } => {
                raw_messages.push(ModelMessage::Assistant {
                    text: content.clone(),
                    reasoning: reasoning.as_ref().map(|r| ReasoningBlock {
                        text: r.text.clone(),
                    }),
                    tool_calls: tool_calls
                        .iter()
                        .map(|tc| ToolCallRequest {
                            id: tc.id.clone(),
                            name: tc.name.clone(),
                            arguments_json: tc.arguments_json.clone(),
                        })
                        .collect(),
                });
            }
            TranscriptRecord::ToolResult {
                turn_id,
                tool_call_id,
                tool_name,
                output,
            } => {
                let projected_output = if compacted.contains(*turn_id)
                    && output.chars().count() > MICRO_COMPACT_MIN_CHARS
                {
                    format!("[Earlier: used {tool_name}]")
                } else {
                    output.clone()
                };
                raw_messages.push(ModelMessage::Tool {
                    call_id: tool_call_id.clone(),
                    name: tool_name.clone(),
                    output: projected_output,
                });
            }
            TranscriptRecord::Summary { summary_text, .. } => {
                raw_messages.push(ModelMessage::System {
                    name: Some("compacted_history".to_owned()),
                    text: summary_text.clone(),
                });
            }
            TranscriptRecord::AdditionalContext { text, .. } => {
                raw_messages.push(ModelMessage::System {
                    name: Some("additional_context".to_owned()),
                    text: text.clone(),
                });
            }
            TranscriptRecord::NewTask { .. }
            | TranscriptRecord::AgentMessage { .. }
            | TranscriptRecord::AgentSettlement { .. } => {
                if let Some(msg) = project_multi_agent_record(rec) {
                    raw_messages.push(msg);
                }
            }
        }
    }

    let paired = filter_unpaired_tools_positional(raw_messages);
    merge_adjacent_same_role(paired)
}

fn project_multi_agent_record(rec: &TranscriptRecord) -> Option<ModelMessage> {
    let text = match rec {
        TranscriptRecord::NewTask {
            self_path,
            delegator_path,
            root_path,
            description,
            prompt,
            ..
        } => format!(
            "[NEW_TASK]\nYour agent path: {self_path}\nDelegated by: {delegator_path}\nRoot agent: {root_path}\nTask description: {description}\n\n{prompt}"
        ),
        TranscriptRecord::AgentMessage {
            from_path,
            to_path,
            content,
            ..
        } => format!("[AGENT_MESSAGE from={from_path} to={to_path}]\n{content}"),
        TranscriptRecord::AgentSettlement {
            from_path,
            outcome,
            closing_text,
            ..
        } => render_settlement_message(from_path.as_str(), outcome, closing_text.as_deref()),
        TranscriptRecord::SessionMeta(_)
        | TranscriptRecord::AdditionalContext { .. }
        | TranscriptRecord::User { .. }
        | TranscriptRecord::Assistant { .. }
        | TranscriptRecord::ToolResult { .. }
        | TranscriptRecord::Compact { .. }
        | TranscriptRecord::Summary { .. }
        | TranscriptRecord::Rollback { .. }
        | TranscriptRecord::InboxObserved { .. } => return None,
    };
    Some(ModelMessage::User {
        parts: vec![ContentPart::Text(text)],
    })
}

fn render_settlement_message(
    from_path: &str,
    outcome: &SettlementKind,
    closing_text: Option<&str>,
) -> String {
    let status_line = match outcome {
        SettlementKind::Completed => "completed".to_owned(),
        SettlementKind::Interrupted => "interrupted".to_owned(),
        SettlementKind::Failed { reason } => format!("failed ({reason})"),
    };
    if let Some(body) = closing_text.filter(|s| !s.trim().is_empty()) {
        format!("[AGENT_SETTLEMENT from={from_path} outcome={status_line}]\n{body}")
    } else {
        format!("[AGENT_SETTLEMENT from={from_path} outcome={status_line}]")
    }
}

fn project_user_parts(
    parts: &[StoredPart],
    loaded_media: Option<&HashMap<AssetId, Option<LoadedMediaEntry>>>,
) -> Vec<ContentPart> {
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        match part {
            StoredPart::Text { text } => out.push(ContentPart::Text(text.clone())),
            StoredPart::Media(media) => match loaded_media {
                Some(map) => match map.get(&media.asset) {
                    Some(Some(entry)) => out.push(ContentPart::Media {
                        mime_type: entry.mime_type.clone(),
                        data_base64: entry.data_base64.clone(),
                        filename: media.filename.clone(),
                    }),
                    Some(None) | None => out.push(ContentPart::Text(format!(
                        "[media missing: {}]",
                        media.asset.as_str()
                    ))),
                },
                None => out.push(ContentPart::Media {
                    mime_type: media.mime_type.clone(),
                    data_base64: String::new(),
                    filename: media.filename.clone(),
                }),
            },
        }
    }
    out
}

struct PendingToolGroup {
    assistant_text: String,
    assistant_reasoning: Option<ReasoningBlock>,
    tool_calls: Vec<ToolCallRequest>,
    results: HashMap<String, (String, String)>,
    interleaved: Vec<ModelMessage>,
}

impl PendingToolGroup {
    /// 中断可能只留下部分执行结果。保留真实配对，穿插的来信排在这组结果之后。
    fn finish(mut self, out: &mut Vec<ModelMessage>) {
        let mut matched = Vec::with_capacity(self.results.len());
        self.tool_calls.retain(|call| {
            let Some((call_id, (name, output))) = self.results.remove_entry(&call.id) else {
                return false;
            };
            matched.push(ModelMessage::Tool {
                call_id,
                name,
                output,
            });
            true
        });
        if !matched.is_empty() {
            out.push(ModelMessage::Assistant {
                text: self.assistant_text,
                reasoning: self.assistant_reasoning,
                tool_calls: self.tool_calls,
            });
            out.extend(matched);
        }
        out.extend(self.interleaved);
    }
}

/// 以相邻助手消息为配对边界，避免不同步骤复用的调用 ID 互相匹配。
fn filter_unpaired_tools_positional(messages: Vec<ModelMessage>) -> Vec<ModelMessage> {
    let mut out = Vec::with_capacity(messages.len());
    let mut pending: Option<PendingToolGroup> = None;

    for msg in messages {
        match msg {
            ModelMessage::Assistant {
                text,
                reasoning,
                tool_calls,
            } => {
                if let Some(group) = pending.take() {
                    group.finish(&mut out);
                }
                if tool_calls.is_empty() {
                    out.push(ModelMessage::Assistant {
                        text,
                        reasoning,
                        tool_calls,
                    });
                } else {
                    pending = Some(PendingToolGroup {
                        assistant_text: text,
                        assistant_reasoning: reasoning,
                        results: HashMap::with_capacity(tool_calls.len()),
                        tool_calls,
                        interleaved: Vec::new(),
                    });
                }
            }
            ModelMessage::Tool {
                call_id,
                name,
                output,
            } => {
                if let Some(group) = pending.as_mut() {
                    group.results.entry(call_id).or_insert((name, output));
                }
            }
            ModelMessage::System { .. } | ModelMessage::User { .. } => {
                if let Some(group) = pending.as_mut() {
                    group.interleaved.push(msg);
                } else {
                    out.push(msg);
                }
            }
        }
    }
    if let Some(group) = pending {
        group.finish(&mut out);
    }
    out
}

fn merge_adjacent_same_role(messages: Vec<ModelMessage>) -> Vec<ModelMessage> {
    let mut merged: Vec<ModelMessage> = Vec::with_capacity(messages.len());
    for msg in messages {
        match (merged.last_mut(), msg) {
            (
                Some(ModelMessage::User { parts: prev_parts }),
                ModelMessage::User { parts: curr_parts },
            ) => {
                prev_parts.extend(curr_parts);
            }
            (
                Some(ModelMessage::Assistant {
                    text: prev_text,
                    reasoning: prev_reasoning,
                    tool_calls: prev_calls,
                }),
                ModelMessage::Assistant {
                    text: curr_text,
                    reasoning: curr_reasoning,
                    tool_calls: curr_calls,
                },
            ) if prev_calls.is_empty() && curr_calls.is_empty() => {
                if !prev_text.is_empty() && !curr_text.is_empty() {
                    prev_text.push('\n');
                }
                prev_text.push_str(&curr_text);
                if let Some(curr_r) = curr_reasoning {
                    match prev_reasoning {
                        Some(prev_r) => {
                            if !prev_r.text.is_empty() && !curr_r.text.is_empty() {
                                prev_r.text.push('\n');
                            }
                            prev_r.text.push_str(&curr_r.text);
                        }
                        None => *prev_reasoning = Some(curr_r),
                    }
                }
            }
            (_, other) => merged.push(other),
        }
    }
    merged
}
