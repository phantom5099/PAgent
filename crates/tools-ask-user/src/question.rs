//! 结构化提问与答复。单次提问持有原题和唯一一次答复权。

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// 决定展示方式以及答复中允许的值和数量。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QuestionKind {
    /// 单选题（必须包含至少一个候选项）。
    Single {
        /// 候选项列表。
        options: Vec<String>,
    },
    /// 多选题（必须包含至少一个候选项）。
    Multiple {
        /// 候选项列表。
        options: Vec<String>,
    },
    /// 自由文本输入（禁止携带候选项）。
    Text,
}

/// 单条向用户发出的结构化问题。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskQuestion {
    /// 本次提问内唯一的标识，与答复中的 `id` 对应。
    pub id: String,
    /// 问题正文提示。
    pub prompt: String,
    /// 题型与候选项定义。
    pub kind: QuestionKind,
}

/// 单条问题的用户答复。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskAnswer {
    /// 对应的问题 ID。
    pub id: String,
    /// 选中的选项列表或单条自由文本。
    pub values: Vec<String>,
}

/// 展示端可提交的整组答案或取消请求。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AskUserReply {
    /// 用户完成答复。
    Answered(Vec<AskAnswer>),
    /// 用户显式取消本次提问。
    Cancelled,
}

/// 工具等待一次提问的结果，显示端无法提交内部的不可用状态。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AskUserOutcome {
    /// 用户完成答复。
    Answered(Vec<AskAnswer>),
    /// 回合取消或用户中止。
    Cancelled,
    /// 没有在线的交互式订阅者。
    Unavailable,
}

/// 供展示与校验的只读提问请求载荷。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskUserRequest {
    /// 交互唯一 ID。
    pub id: String,
    /// 关联工具调用 ID。
    pub call_id: String,
    /// 问题列表。
    pub questions: Vec<AskQuestion>,
}

/// [`PendingQuestion::try_commit`] 返回的交付状态。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AskCommitOutcome {
    /// 校验通过且唯一结果已送达等待中的工具调用。
    Committed,
    /// 答复与原问题的 ID、题型或候选项不匹配（挂起项未被消费，可直接重新提交）。
    InvalidAnswer(String),
    /// 发送端已被取走，或等待端已关闭。
    NotFound,
}

/// 单次提问。题面可共享，发送端只在有效答复或终止时移出一次。
pub struct PendingQuestion {
    request: Arc<AskUserRequest>,
    reply: Option<oneshot::Sender<AskUserOutcome>>,
}

impl PendingQuestion {
    pub(crate) fn new(
        call_id: &str,
        questions: Vec<AskQuestion>,
        cancel: &CancellationToken,
    ) -> (Self, impl Future<Output = Option<AskUserOutcome>>) {
        let request = Arc::new(AskUserRequest {
            id: Uuid::new_v4().to_string(),
            call_id: call_id.to_owned(),
            questions,
        });
        let (reply, mut wait) = oneshot::channel();
        (
            Self {
                request,
                reply: Some(reply),
            },
            async move {
                tokio::select! {
                    biased;
                    answer = &mut wait => Some(answer.unwrap_or(AskUserOutcome::Unavailable)),
                    () = cancel.cancelled() => {
                        // 关闭后再取出并发交付的结果，让交付成功和撤回互斥。
                        wait.close();
                        wait.try_recv().ok()
                    }
                }
            },
        )
    }

    /// 借出原题，供通知和重连快照共享。
    #[must_use]
    pub const fn request(&self) -> &Arc<AskUserRequest> {
        &self.request
    }

    /// 等待者已退出时，迟到的转发不应再展示给用户。
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.reply.as_ref().is_none_or(oneshot::Sender::is_closed)
    }

    /// 按问题 ID 核对整组答案，每题恰好回答一次。也可直接提交取消。
    ///
    /// [`AskCommitOutcome::InvalidAnswer`] 保留提交机会。成功交付后请移除挂起项。
    #[must_use]
    pub fn try_commit(&mut self, reply: AskUserReply) -> AskCommitOutcome {
        let outcome = match reply {
            AskUserReply::Cancelled => AskUserOutcome::Cancelled,
            AskUserReply::Answered(answers) => {
                if let Err(reason) = validate_ask_answers(&self.request.questions, &answers) {
                    return AskCommitOutcome::InvalidAnswer(reason.to_owned());
                }
                AskUserOutcome::Answered(answers)
            }
        };
        if self.reply.take().is_some_and(|tx| tx.send(outcome).is_ok()) {
            AskCommitOutcome::Committed
        } else {
            AskCommitOutcome::NotFound
        }
    }

    /// 消费待答对象。若等待端仍在，尝试交付 [`AskUserOutcome::Cancelled`]。
    pub fn cancel(self) {
        if let Some(reply) = self.reply {
            drop(reply.send(AskUserOutcome::Cancelled));
        }
    }
}

fn validate_ask_answers(
    questions: &[AskQuestion],
    answers: &[AskAnswer],
) -> Result<(), &'static str> {
    let mut remaining: HashMap<_, _> = questions.iter().map(|q| (q.id.as_str(), &q.kind)).collect();
    for ans in answers {
        let kind = remaining
            .remove(ans.id.as_str())
            .ok_or("unknown or duplicate question id")?;
        validate_single_question_answer(kind, &ans.values)?;
    }

    if !remaining.is_empty() {
        return Err("missing answer for question");
    }
    Ok(())
}

fn validate_single_question_answer(
    kind: &QuestionKind,
    values: &[String],
) -> Result<(), &'static str> {
    match kind {
        QuestionKind::Single { options } => {
            let [selected] = values else {
                return Err("single-choice question requires exactly one selected option");
            };
            if !options.iter().any(|opt| opt == selected) {
                return Err("answer is not a valid option");
            }
            Ok(())
        }
        QuestionKind::Multiple { options } => {
            if values.is_empty() {
                return Err("multiple-choice question requires at least one selected option");
            }
            let mut chosen: HashSet<&str> = HashSet::with_capacity(values.len());
            for val in values {
                if !options.iter().any(|opt| opt == val) {
                    return Err("answer is not a valid option");
                }
                if !chosen.insert(val.as_str()) {
                    return Err("duplicate option in answer");
                }
            }
            Ok(())
        }
        QuestionKind::Text => {
            let [text] = values else {
                return Err("text question requires exactly one text value");
            };
            if text.trim().is_empty() {
                return Err("text question answer must be non-empty");
            }
            Ok(())
        }
    }
}
