//! 轻量确定性 token 估算器（无需外部 tokenizer，支持直接零拷贝估算转录记录切片）。

use session::{StoredPart, TranscriptRecord, TurnId};

use crate::project::{MICRO_COMPACT_MIN_CHARS, TurnRanges, mode_guidance};

const MEDIA_PLACEHOLDER_TOKENS: u64 = 1_000;
const MICRO_COMPACT_PLACEHOLDER_TOKENS: u64 = 8;

/// 估算一段文本的近似 token 数（ASCII 约 4 字符/token，非 ASCII 约 1.5 字节/token）。
#[must_use]
pub(crate) fn estimate_text_tokens(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    let mut ascii_bytes: u64 = 0;
    let mut non_ascii_bytes: u64 = 0;
    for byte in text.bytes() {
        if byte.is_ascii() {
            ascii_bytes += 1;
        } else {
            non_ascii_bytes += 1;
        }
    }
    ascii_bytes.div_ceil(4) + (non_ascii_bytes * 2).div_ceil(3)
}

/// 直接估算单条转录记录投影后的近似 token 数（零 `ModelMessage` 克隆分配）。
#[must_use]
pub(crate) fn estimate_record_tokens(rec: &TranscriptRecord, compacted: &TurnRanges) -> u64 {
    match rec {
        TranscriptRecord::SessionMeta(meta) => {
            estimate_system_tokens(mode_guidance(meta.permission_mode)) + 18
        }
        TranscriptRecord::Rollback { .. }
        | TranscriptRecord::Compact { .. }
        | TranscriptRecord::InboxObserved { .. } => 0,
        TranscriptRecord::Summary {
            summary_text: text, ..
        }
        | TranscriptRecord::AdditionalContext { text, .. } => estimate_system_tokens(text),
        TranscriptRecord::User { content, .. } => {
            let mut sum = 4;
            for part in content {
                match part {
                    StoredPart::Text { text } => sum += estimate_text_tokens(text),
                    StoredPart::Media(_) => sum += MEDIA_PLACEHOLDER_TOKENS,
                }
            }
            sum
        }
        TranscriptRecord::Assistant {
            content,
            reasoning,
            tool_calls,
            ..
        } => {
            let mut sum = 4 + estimate_text_tokens(content);
            if let Some(r) = reasoning {
                sum += estimate_text_tokens(&r.text);
            }
            for tc in tool_calls {
                sum +=
                    4 + estimate_text_tokens(&tc.name) + estimate_text_tokens(&tc.arguments_json);
            }
            sum
        }
        TranscriptRecord::ToolResult {
            turn_id,
            tool_name,
            output,
            ..
        } => {
            if compacted.contains(*turn_id) && output.chars().count() > MICRO_COMPACT_MIN_CHARS {
                4 + estimate_text_tokens(tool_name) + MICRO_COMPACT_PLACEHOLDER_TOKENS
            } else {
                4 + estimate_text_tokens(tool_name) + estimate_text_tokens(output)
            }
        }
        TranscriptRecord::NewTask {
            description,
            prompt,
            ..
        } => 20 + estimate_text_tokens(description) + estimate_text_tokens(prompt),
        TranscriptRecord::AgentMessage { content, .. } => 12 + estimate_text_tokens(content),
        TranscriptRecord::AgentSettlement {
            outcome,
            closing_text,
            ..
        } => {
            let reason_tokens = match outcome {
                session::SettlementKind::Failed { reason } => estimate_text_tokens(reason),
                session::SettlementKind::Completed | session::SettlementKind::Interrupted => 0,
            };
            let body_tokens = closing_text.as_deref().map_or(0, estimate_text_tokens);
            16 + reason_tokens + body_tokens
        }
    }
}

/// 直接估算一组转录记录投影后的近似总 token 数（零拷贝）。
#[must_use]
pub(crate) fn estimate_records_tokens<'a, I>(records: I, compacted: &TurnRanges) -> u64
where
    I: IntoIterator<Item = &'a TranscriptRecord>,
{
    records
        .into_iter()
        .map(|rec| estimate_record_tokens(rec, compacted))
        .sum()
}

/// 计算单条系统消息的近似 token 数。
#[must_use]
pub(crate) fn estimate_system_tokens(text: &str) -> u64 {
    4 + estimate_text_tokens(text)
}

#[must_use]
pub(crate) fn record_max_turn(rec: &TranscriptRecord) -> Option<TurnId> {
    match rec {
        TranscriptRecord::AdditionalContext { turn_id, .. }
        | TranscriptRecord::User { turn_id, .. }
        | TranscriptRecord::Assistant { turn_id, .. }
        | TranscriptRecord::ToolResult { turn_id, .. }
        | TranscriptRecord::NewTask { turn_id, .. }
        | TranscriptRecord::AgentMessage { turn_id, .. }
        | TranscriptRecord::AgentSettlement { turn_id, .. } => Some(*turn_id),
        TranscriptRecord::Summary { end_turn_id, .. } => Some(*end_turn_id),
        TranscriptRecord::SessionMeta(_)
        | TranscriptRecord::Compact { .. }
        | TranscriptRecord::Rollback { .. }
        | TranscriptRecord::InboxObserved { .. } => None,
    }
}
