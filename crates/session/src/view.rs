//! 还原回滚后的有效记录与收件顺序，再按回合生成界面历史。

use std::collections::{BTreeMap, HashSet, VecDeque};

use crate::{
    ids::TurnId,
    record::{StoredPart, StoredToolCall, TranscriptRecord, UserSource},
};

/// 单条面向历史展示的回合条目只读视图。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UiTurnItemView {
    /// 用户消息条目。
    UserMessage {
        /// 内容块列表。
        parts: Vec<StoredPart>,
    },
    /// 助手思考链条目。
    Reasoning {
        /// 思考链正文。
        content: String,
    },
    /// 助手回复文本条目。
    AssistantMessage {
        /// 回复文本。
        content: String,
    },
    /// 工具调用条目。
    ToolCall {
        /// 调用详情。
        call: StoredToolCall,
    },
    /// 工具结果条目。
    ToolResult {
        /// 对应的调用 ID。
        call_id: String,
        /// 工具名称。
        name: String,
        /// 原始输出文本。
        output: String,
    },
    /// 二级压缩摘要条目。
    Summary {
        /// 摘要唯一 ID。
        uuid: String,
        /// 覆盖起始回合。
        start_turn_id: TurnId,
        /// 覆盖结束回合。
        end_turn_id: TurnId,
        /// 摘要正文。
        content: String,
    },
}

/// 折叠后的单个回合只读视图。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UiTurnView {
    /// 回合编号。
    pub turn_id: TurnId,
    /// 回合内按出现顺序排列的展示条目。
    pub items: Vec<UiTurnItemView>,
}

/// 按实际接收顺序还原有效历史，按 `uuid` 去重摘要。接管记录向量，不修改磁盘。
///
/// [`TranscriptRecord::Rollback`] 隐藏在它之前写入、覆盖到目标回合或更晚回合的记录。
/// 排队来信在 [`TranscriptRecord::InboxObserved`] 处依次释放，无标记时在换轮或读完时释放。
#[must_use]
pub fn resolve_effective_records(records: Vec<TranscriptRecord>) -> Vec<TranscriptRecord> {
    let hidden_indices = collect_rolled_back_indices(&records);
    let mut seen_summary_uuids: HashSet<String> = HashSet::new();
    let mut out = Vec::with_capacity(records.len());
    let mut pending_turn: Option<TurnId> = None;
    let mut fifo_inbox: VecDeque<TranscriptRecord> = VecDeque::new();

    for (idx, rec) in records.into_iter().enumerate() {
        if hidden_indices.contains(&idx) || matches!(rec, TranscriptRecord::Rollback { .. }) {
            continue;
        }
        if let TranscriptRecord::Summary { uuid, .. } = &rec
            && !seen_summary_uuids.insert(uuid.clone())
        {
            continue;
        }
        if let Some(tid) = rec.turn_id()
            && pending_turn.is_some_and(|prev| prev != tid)
        {
            out.extend(fifo_inbox.drain(..));
            pending_turn = Some(tid);
        } else if let Some(tid) = rec.turn_id()
            && pending_turn.is_none()
        {
            pending_turn = Some(tid);
        }

        if rec.is_queued_in_turn() {
            fifo_inbox.push_back(rec);
        } else if matches!(rec, TranscriptRecord::InboxObserved { .. }) {
            out.extend(fifo_inbox.drain(..));
        } else {
            out.push(rec);
        }
    }
    out.extend(fifo_inbox);
    out
}

pub(crate) fn fold_ui_turns(records: Vec<TranscriptRecord>) -> Vec<UiTurnView> {
    let ordered = resolve_effective_records(records);
    let mut turns: BTreeMap<TurnId, Vec<UiTurnItemView>> = BTreeMap::new();

    for rec in ordered {
        push_record_to_turns(rec, &mut turns);
    }

    turns
        .into_iter()
        .map(|(turn_id, items)| UiTurnView { turn_id, items })
        .collect()
}

fn push_record_to_turns(rec: TranscriptRecord, turns: &mut BTreeMap<TurnId, Vec<UiTurnItemView>>) {
    match rec {
        TranscriptRecord::SessionMeta(_)
        | TranscriptRecord::AdditionalContext { .. }
        | TranscriptRecord::Compact { .. }
        | TranscriptRecord::Rollback { .. }
        | TranscriptRecord::InboxObserved { .. } => {}
        TranscriptRecord::Summary {
            uuid,
            start_turn_id,
            end_turn_id,
            summary_text,
        } => {
            turns
                .entry(end_turn_id)
                .or_default()
                .push(UiTurnItemView::Summary {
                    uuid,
                    start_turn_id,
                    end_turn_id,
                    content: summary_text,
                });
        }
        TranscriptRecord::User {
            turn_id,
            content,
            source,
        } => match source {
            UserSource::User => {
                turns
                    .entry(turn_id)
                    .or_default()
                    .push(UiTurnItemView::UserMessage { parts: content });
            }
        },
        TranscriptRecord::Assistant {
            turn_id,
            content,
            reasoning,
            tool_calls,
            usage: _,
        } => {
            let items = turns.entry(turn_id).or_default();
            if let Some(r) = reasoning
                && !r.text.is_empty()
            {
                items.push(UiTurnItemView::Reasoning { content: r.text });
            }
            if !content.is_empty() {
                items.push(UiTurnItemView::AssistantMessage { content });
            }
            for call in tool_calls {
                items.push(UiTurnItemView::ToolCall { call });
            }
        }
        TranscriptRecord::ToolResult {
            turn_id,
            tool_call_id,
            tool_name,
            output,
        } => {
            turns
                .entry(turn_id)
                .or_default()
                .push(UiTurnItemView::ToolResult {
                    call_id: tool_call_id,
                    name: tool_name,
                    output,
                });
        }
        TranscriptRecord::NewTask { .. }
        | TranscriptRecord::AgentMessage { .. }
        | TranscriptRecord::AgentSettlement { .. } => {
            push_multi_agent_record(rec, turns);
        }
    }
}

fn push_multi_agent_record(
    rec: TranscriptRecord,
    turns: &mut BTreeMap<TurnId, Vec<UiTurnItemView>>,
) {
    let (turn_id, text) = match rec {
        TranscriptRecord::NewTask {
            turn_id,
            self_path,
            delegator_path,
            root_path,
            description,
            prompt,
        } => (
            turn_id,
            format!(
                "[new_task self={self_path} delegator={delegator_path} root={root_path}] {description}\n{prompt}"
            ),
        ),
        TranscriptRecord::AgentMessage {
            turn_id,
            from_path,
            to_path,
            content,
            queued_in_turn: _,
        } => (
            turn_id,
            format!("[agent_message from={from_path} to={to_path}]\n{content}"),
        ),
        TranscriptRecord::AgentSettlement {
            turn_id,
            from_path,
            outcome,
            closing_text,
            queued_in_turn: _,
        } => {
            let status = match outcome {
                crate::record::SettlementKind::Completed => "completed".to_owned(),
                crate::record::SettlementKind::Interrupted => "interrupted".to_owned(),
                crate::record::SettlementKind::Failed { reason } => format!("failed ({reason})"),
            };
            let rendered = match closing_text.filter(|t| !t.trim().is_empty()) {
                Some(b) => format!("[agent_settlement from={from_path} outcome={status}]\n{b}"),
                None => format!("[agent_settlement from={from_path} outcome={status}]"),
            };
            (turn_id, rendered)
        }
        TranscriptRecord::SessionMeta(_)
        | TranscriptRecord::AdditionalContext { .. }
        | TranscriptRecord::User { .. }
        | TranscriptRecord::Assistant { .. }
        | TranscriptRecord::ToolResult { .. }
        | TranscriptRecord::Compact { .. }
        | TranscriptRecord::Summary { .. }
        | TranscriptRecord::Rollback { .. }
        | TranscriptRecord::InboxObserved { .. } => return,
    };
    turns
        .entry(turn_id)
        .or_default()
        .push(UiTurnItemView::UserMessage {
            parts: vec![StoredPart::Text { text }],
        });
}

pub(crate) fn collect_rolled_back_indices(records: &[TranscriptRecord]) -> HashSet<usize> {
    let mut hidden_indices = HashSet::new();
    let mut min_rollback: Option<TurnId> = None;

    for (idx, rec) in records.iter().enumerate().rev() {
        if let TranscriptRecord::Rollback {
            through_turn_id, ..
        } = rec
        {
            hidden_indices.insert(idx);
            min_rollback =
                Some(min_rollback.map_or(*through_turn_id, |prev| prev.min(*through_turn_id)));
        } else if let Some(cut) = min_rollback
            && rec.covered_through().is_some_and(|end| end >= cut)
        {
            hidden_indices.insert(idx);
        }
    }
    hidden_indices
}
