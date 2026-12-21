//! 二级摘要压缩执行器与转录文本渲染辅助（按时间序插入摘要，避免倒置与多余克隆）。

use llm::{CompletionRequest, ContentPart, ModelClient, ModelMessage};
use session::{TranscriptRecord, TurnId};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    error::ContextError,
    host::{CompactionHost, CompactionTrigger, PersistOutcome, SummaryOutcome},
    project::project_records_slice,
    tokens::{estimate_records_tokens, estimate_system_tokens},
    window::{CompactionCommit, CompactionRecord, ContextBudget, ContextWindow, KEEP_RECENT_TURNS},
};

const COMPACTION_SYSTEM_PROMPT: &str = "You are summarizing earlier conversation turns into a concise, accurate memory for continuing the coding session. Keep key decisions, file paths, constraints, errors, and open items.";

impl ContextWindow {
    pub(super) async fn run_summary(
        &mut self,
        model: &dyn ModelClient,
        budget: &ContextBudget,
        trigger: CompactionTrigger,
        host: &mut impl CompactionHost,
        cancel: &CancellationToken,
    ) -> Result<(bool, i128), ContextError> {
        if cancel.is_cancelled() {
            return Err(ContextError::Cancelled);
        }
        if trigger == CompactionTrigger::Auto && !self.exceeds_summary_threshold(budget) {
            return Ok((false, 0));
        }
        let Some(latest) = self.max_turn_id() else {
            return Ok((false, 0));
        };
        let end_turn_raw = latest.get().saturating_sub(KEEP_RECENT_TURNS);
        let Ok(end_limit) = TurnId::parse(end_turn_raw) else {
            return Ok((false, 0));
        };
        let mut min_turn: Option<TurnId> = None;
        let mut max_turn: Option<TurnId> = None;
        let mut refs: Vec<&TranscriptRecord> = Vec::new();

        for rec in &self.records {
            if let Some(tid) = rec.turn_id()
                && tid <= end_limit
            {
                min_turn = Some(min_turn.map_or(tid, |m| m.min(tid)));
                max_turn = Some(max_turn.map_or(tid, |m| m.max(tid)));
                refs.push(rec);
            }
        }

        let (Some(start_turn_id), Some(end_turn_id)) = (min_turn, max_turn) else {
            return Ok((false, 0));
        };

        let replaces = self.summary_replaces(start_turn_id, end_turn_id);
        let removed = self
            .records
            .iter()
            .enumerate()
            .filter_map(|(idx, rec)| replaces(idx, rec).then_some(rec));
        let before_tokens = estimate_records_tokens(removed, &self.compacted);
        let req = summary_request(&project_records_slice(refs, &self.compacted, None), budget);

        host.compaction_started(trigger).await;
        let result = self
            .request_summary(model, req, start_turn_id, end_turn_id, host, cancel)
            .await;
        let outcome = match &result {
            Ok(Some(_)) => SummaryOutcome::Committed,
            Ok(None) => SummaryOutcome::Skipped,
            Err(ContextError::Cancelled) => SummaryOutcome::Cancelled,
            Err(ContextError::Llm(_) | ContextError::Persist(_) | ContextError::Asset(_)) => {
                SummaryOutcome::Failed
            }
        };
        let extra = host.compaction_finished(trigger, outcome).await;
        let Some(summary_tokens) = result? else {
            return Ok((false, 0));
        };
        let mut delta = i128::from(before_tokens) - i128::from(summary_tokens);
        if let Some(text) = extra {
            let extra_tokens = estimate_system_tokens(&text);
            let commit = CompactionCommit(CompactionRecord::AdditionalContext {
                turn_id: latest,
                text,
            });
            if host.persist_record(self, commit).await? == PersistOutcome::Committed {
                delta -= i128::from(extra_tokens);
            }
        }
        Ok((true, delta))
    }

    async fn request_summary(
        &mut self,
        model: &dyn ModelClient,
        req: CompletionRequest,
        start_turn_id: TurnId,
        end_turn_id: TurnId,
        host: &mut impl CompactionHost,
        cancel: &CancellationToken,
    ) -> Result<Option<u64>, ContextError> {
        if cancel.is_cancelled() {
            return Err(ContextError::Cancelled);
        }
        let resp = match model.stream_completion(&req, &mut |_| {}, cancel).await {
            Ok(resp) => resp,
            Err(llm::LlmError::Cancelled) => return Err(ContextError::Cancelled),
            Err(err) => return Err(ContextError::Llm(err)),
        };

        let summary_text = resp.text.trim().to_owned();
        if summary_text.is_empty() {
            return Ok(None);
        }
        let summary_tokens = estimate_system_tokens(&summary_text);

        let commit = CompactionCommit(CompactionRecord::Summary {
            uuid: Uuid::new_v4().to_string(),
            start_turn_id,
            end_turn_id,
            summary_text,
        });
        match host.persist_record(self, commit).await? {
            PersistOutcome::Committed => Ok(Some(summary_tokens)),
            PersistOutcome::SkippedStale => Ok(None),
        }
    }

    fn summary_replaces(
        &self,
        start_turn_id: TurnId,
        end_turn_id: TurnId,
    ) -> impl Fn(usize, &TranscriptRecord) -> bool + use<> {
        let covered = move |rec: &TranscriptRecord| {
            rec.turn_id()
                .is_some_and(|tid| tid >= start_turn_id && tid <= end_turn_id)
        };
        // 覆盖区间内的旧模式只保留最后一次，后续可见回合里的变化仍留在原位置。
        let last_covered = self.records.iter().rposition(covered);
        let last_mode = last_covered.and_then(|end| {
            self.records
                .iter()
                .take(end + 1)
                .rposition(|rec| matches!(rec, TranscriptRecord::SessionMeta(_)))
        });
        move |idx, rec| {
            covered(rec)
                || (matches!(rec, TranscriptRecord::SessionMeta(_))
                    && last_mode.is_some_and(|last| idx < last))
        }
    }

    pub(crate) fn apply_summary_in_memory(
        &mut self,
        uuid: String,
        start_turn_id: TurnId,
        end_turn_id: TurnId,
        summary_record: TranscriptRecord,
    ) {
        if !self.seen_uuids.insert(uuid) {
            return;
        }
        let replaces = self.summary_replaces(start_turn_id, end_turn_id);
        let mut index = 0;
        self.records.retain(|rec| {
            let removed = replaces(index, rec);
            index += 1;
            !removed
        });
        // 新摘要插在已有头部摘要之后，确保多轮摘要与 JSONL 重载保持严格时间先后顺序
        let insert_pos = self
            .records
            .iter()
            .take_while(|rec| matches!(rec, TranscriptRecord::Summary { .. }))
            .count();
        self.records.insert(insert_pos, summary_record);
    }
}

fn summary_request(messages: &[ModelMessage], budget: &ContextBudget) -> CompletionRequest {
    let model = budget
        .compaction_model_id
        .as_deref()
        .filter(|m| !m.trim().is_empty())
        .unwrap_or(&budget.model_id);
    let mut out = String::from("Summarize the following earlier conversation turns concisely:\n\n");
    render_transcript_for_summary(messages, &mut out);
    CompletionRequest {
        model_id: model.to_owned(),
        system: COMPACTION_SYSTEM_PROMPT.to_owned(),
        messages: vec![ModelMessage::User {
            parts: vec![ContentPart::Text(out)],
        }],
        tools: Vec::new(),
    }
}

fn render_transcript_for_summary(messages: &[ModelMessage], out: &mut String) {
    for msg in messages {
        match msg {
            ModelMessage::System { name, text } => {
                match name.as_deref() {
                    Some(tag) if !tag.is_empty() => {
                        out.push_str("[system:");
                        out.push_str(tag);
                        out.push_str("]\n");
                    }
                    _ => out.push_str("[system]\n"),
                }
                out.push_str(text);
                out.push_str("\n\n");
            }
            ModelMessage::User { parts } => {
                out.push_str("[user]\n");
                for p in parts {
                    match p {
                        ContentPart::Text(t) => out.push_str(t),
                        ContentPart::Media { mime_type, .. } => {
                            out.push_str("[media:");
                            out.push_str(mime_type);
                            out.push(']');
                        }
                    }
                    out.push('\n');
                }
                out.push('\n');
            }
            ModelMessage::Assistant {
                text,
                reasoning: _,
                tool_calls,
            } => {
                out.push_str("[assistant]\n");
                if !text.is_empty() {
                    out.push_str(text);
                    out.push('\n');
                }
                for tc in tool_calls {
                    out.push_str("[tool_call:");
                    out.push_str(&tc.name);
                    if !tc.id.is_empty() {
                        out.push_str(" id=");
                        out.push_str(&tc.id);
                    }
                    out.push_str("] ");
                    out.push_str(&tc.arguments_json);
                    out.push('\n');
                }
                out.push('\n');
            }
            ModelMessage::Tool {
                call_id,
                name,
                output,
            } => {
                out.push_str("[tool:");
                out.push_str(name);
                if !call_id.is_empty() {
                    out.push_str(" id=");
                    out.push_str(call_id);
                }
                out.push_str("]\n");
                out.push_str(output);
                out.push_str("\n\n");
            }
        }
    }
}
