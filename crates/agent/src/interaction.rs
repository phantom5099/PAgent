//! 审批、工具交互和收件箱唤醒。只有外部工具的展示对象和答复在此擦除类型。

use std::{any::Any, fmt, sync::Arc};

use approval::ApprovalOutcome;
use session::{SessionId, StoredToolCall, TurnId};
use tokio::sync::oneshot;

use crate::error::AgentError;

/// 只读展示对象。事件可共享它，不会延长答复权的寿命。
#[derive(Clone)]
pub struct ExternalDisplay(Arc<dyn Any + Send + Sync>);

impl ExternalDisplay {
    /// 共享工具已有的题面。
    #[must_use]
    pub fn new<T: Any + Send + Sync>(value: Arc<T>) -> Self {
        Self(value)
    }

    /// 由认识具体工具的适配器借回原题。
    #[must_use]
    pub fn downcast_ref<T: Any>(display: &Self) -> Option<&T> {
        display.0.downcast_ref()
    }
}

impl fmt::Debug for ExternalDisplay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ExternalDisplay([REDACTED])")
    }
}

impl PartialEq for ExternalDisplay {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for ExternalDisplay {}

/// 一次性移动到挂起对象的外部答复。
pub struct ExternalReply(Box<dyn Any + Send>);

impl ExternalReply {
    /// 接管适配器提交的具体答复。
    pub fn new<T: Any + Send>(reply: T) -> Self {
        Self(Box::new(reply))
    }

    /// 仅由具体交互适配器恢复答复类型。
    #[must_use]
    pub fn into_value<T: Any>(self) -> Option<T> {
        self.0.downcast::<T>().ok().map(|boxed| *boxed)
    }
}

/// 外部工具向会话移交单次交互的裁决权。
pub trait ExternalInteraction: Send {
    /// 生成与原题共享数据的只读展示对象。
    fn display(&self) -> ExternalDisplay;
    /// 等待端已退出时不再发布迟到的转发。
    fn is_closed(&self) -> bool;
    /// 同步校验并交付一次答复，非法输入允许重试。
    fn try_commit(&mut self, reply: ExternalReply) -> ExternalResolveResult;
    /// 所属回合已结束。
    fn cancel(self: Box<Self>);
    /// 当前没有交互式订阅者。
    fn unavailable(self: Box<Self>);
}

/// 交互答复由持有挂起项的会话串行处理。
pub enum InteractionReply {
    /// 执行审批的决定。
    Approval(ApprovalOutcome),
    /// 交给具体工具校验的答复。
    External(ExternalReply),
}

/// 内核自持的单次人工审批请求（经独立 `oneshot::Sender<ApprovalOutcome>` 应答，零不可能分支）。
#[derive(Clone, PartialEq, Eq)]
pub struct ApprovalRequest {
    /// 本次交互请求唯一 ID。
    pub id: String,
    /// 触发本次审批的工具调用，保留原始参数文本。
    pub call: StoredToolCall,
}

impl fmt::Debug for ApprovalRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApprovalRequest")
            .field("id", &self.id)
            .field("call_id", &self.call.id)
            .field("tool_name", &self.call.name)
            .finish_non_exhaustive()
    }
}

/// 会话当前挂起的人机交互通知载荷（审批由内核自持，外部交互仅共享只读展示对象）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingInteractionNotice {
    /// 内核自持的单次审批请求。
    Approval(ApprovalRequest),
    /// 会话只转发展示信息，具体题型和答复校验归工具。
    External {
        /// 交互唯一 ID。
        id: String,
        /// 关联的工具调用 ID。
        call_id: String,
        /// 随挂起槽及全部已发布帧存活的只读题面。
        display: ExternalDisplay,
    },
}

impl PendingInteractionNotice {
    /// 返回本次交互唯一 ID。
    #[must_use]
    pub fn id(&self) -> &str {
        match self {
            Self::Approval(req) => &req.id,
            Self::External { id, .. } => id,
        }
    }
}

/// 活跃挂起项校验并提交答复后的结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExternalResolveResult {
    /// 校验通过且唯一结果已送达等待中的工具调用；actor 原子移除槽位并广播 `InteractionResolved`。
    Committed,
    /// 答复内容不合法；保留挂起槽与等待中的工具调用以便重新提交。
    InvalidInput(String),
    /// 目标工具调用已在并发取消路径中退出；actor 清理残余槽位并返回 `InteractionNotFound`。
    NotFound,
}

/// 挂起交互的归属方分类（根端单点持有来源会话 ID，子会话中止或结束时一次整批清理，无需双端同步列表）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum InteractionOwner {
    /// 本会话当前回合自身发起。
    SelfTurn,
    /// 由指定后代子会话转发到根会话展示与裁决。
    Forwarded {
        from_session_id: SessionId,
        turn_id: TurnId,
    },
}

/// 审批持有决议通道，外部工具持有自己的答复行为。
pub(crate) enum PendingInteractionSlot {
    Approval {
        request: ApprovalRequest,
        reply: oneshot::Sender<ApprovalOutcome>,
    },
    External {
        id: String,
        call_id: String,
        interaction: Box<dyn ExternalInteraction>,
    },
}

/// 题面只供展示，槽位随根会话串行地移交、撤回或消费。
#[derive(Default)]
pub(crate) struct PendingInteractions(Vec<PendingInteraction>);

struct PendingInteraction {
    slot: PendingInteractionSlot,
    owner: InteractionOwner,
}

impl PendingInteractions {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn register(
        &mut self,
        owner: InteractionOwner,
        slot: PendingInteractionSlot,
    ) -> PendingInteractionNotice {
        let notice = slot.notice();
        self.0.push(PendingInteraction { slot, owner });
        notice
    }

    pub(crate) fn notices(&self) -> impl Iterator<Item = PendingInteractionNotice> + '_ {
        self.0.iter().map(|pending| pending.slot.notice())
    }

    pub(crate) fn resolve(
        &mut self,
        id: &str,
        answer: InteractionReply,
    ) -> Result<bool, AgentError> {
        let Some(idx) = self.0.iter().position(|p| p.slot.id() == id) else {
            return Err(AgentError::InteractionNotFound {
                interaction_id: id.to_owned(),
            });
        };
        // 无效答复原位归还，重连时仍按最初的发布顺序展示。
        let PendingInteraction { slot, owner } = self.0.remove(idx);
        let retry = |slot, reason| {
            self.0.insert(idx, PendingInteraction { slot, owner });
            Err(AgentError::InvalidInput {
                field: "answer",
                reason,
            })
        };
        match (slot, answer) {
            (
                PendingInteractionSlot::Approval { request, reply },
                InteractionReply::Approval(outcome),
            ) => {
                if let Err(reason) = validate_approval_outcome(outcome) {
                    return retry(
                        PendingInteractionSlot::Approval { request, reply },
                        reason.to_owned(),
                    );
                }
                Ok(reply.send(outcome).is_ok())
            }
            (
                PendingInteractionSlot::External {
                    id,
                    call_id,
                    mut interaction,
                },
                InteractionReply::External(reply),
            ) => match interaction.try_commit(reply) {
                ExternalResolveResult::Committed => Ok(true),
                ExternalResolveResult::NotFound => Ok(false),
                ExternalResolveResult::InvalidInput(reason) => retry(
                    PendingInteractionSlot::External {
                        id,
                        call_id,
                        interaction,
                    },
                    reason,
                ),
            },
            (slot @ PendingInteractionSlot::Approval { .. }, InteractionReply::External(_))
            | (slot @ PendingInteractionSlot::External { .. }, InteractionReply::Approval(_)) => {
                retry(
                    slot,
                    "interaction answer kind does not match pending request".to_owned(),
                )
            }
        }
    }

    pub(crate) fn cancel_owner(&mut self, owner: &InteractionOwner) -> Vec<String> {
        self.0
            .extract_if(.., |p| &p.owner == owner)
            .map(PendingInteraction::cancel)
            .collect()
    }

    pub(crate) fn cancel(&mut self, id: &str) -> Option<String> {
        let idx = self.0.iter().position(|p| p.slot.id() == id)?;
        Some(self.0.remove(idx).cancel())
    }

    pub(crate) fn cancel_all(&mut self) -> Vec<String> {
        self.0.drain(..).map(PendingInteraction::cancel).collect()
    }

    pub(crate) fn unavailable(&mut self) -> Vec<String> {
        self.0
            .drain(..)
            .map(|p| {
                let id = p.slot.id().to_owned();
                p.slot.close_unavailable();
                id
            })
            .collect()
    }
}

impl PendingInteraction {
    fn cancel(self) -> String {
        let id = self.slot.id().to_owned();
        self.slot.close_cancelled();
        id
    }
}

impl PendingInteractionSlot {
    fn id(&self) -> &str {
        match self {
            Self::Approval { request, .. } => &request.id,
            Self::External { id, .. } => id,
        }
    }

    fn notice(&self) -> PendingInteractionNotice {
        match self {
            Self::Approval { request, .. } => PendingInteractionNotice::Approval(request.clone()),
            Self::External {
                id,
                call_id,
                interaction,
            } => PendingInteractionNotice::External {
                id: id.clone(),
                call_id: call_id.clone(),
                display: interaction.display(),
            },
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Self::Approval { reply, .. } => reply.is_closed(),
            Self::External { interaction, .. } => interaction.is_closed(),
        }
    }

    pub(crate) fn close_cancelled(self) {
        match self {
            Self::Approval { reply, .. } => {
                let _sent = reply.send(ApprovalOutcome::Cancelled);
            }
            Self::External { interaction, .. } => interaction.cancel(),
        }
    }

    pub(crate) fn close_unavailable(self) {
        match self {
            Self::Approval { reply, .. } => {
                let _sent = reply.send(ApprovalOutcome::Unavailable);
            }
            Self::External { interaction, .. } => interaction.unavailable(),
        }
    }
}

/// `wait_for_input` 等待调用方自身收件箱事件的闭合结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    /// 收件箱收到新成员消息或子智能体结算通知。
    Input,
    /// 收到用户中途 steer 输入。
    Steered,
    /// 在超时窗口内无新输入到达。
    TimedOut,
    /// 等待前或等待期间回合被取消、中止或会话已退出运行态。
    Cancelled,
}

/// 校验外部提交的审批决议（`Unavailable` 仅限宿主 Fail-Closed 使用）。
pub(crate) fn validate_approval_outcome(outcome: ApprovalOutcome) -> Result<(), &'static str> {
    match outcome {
        ApprovalOutcome::AllowedOnce | ApprovalOutcome::Rejected | ApprovalOutcome::Cancelled => {
            Ok(())
        }
        ApprovalOutcome::Unavailable => {
            Err("approval outcome 'unavailable' is reserved for fail-closed host")
        }
    }
}
