//! Actor 入站命令枚举与意图级输入输出类型。

use std::{future::Future, pin::Pin};

use context::CompactionOutcome;
use session::{
    AgentPath, IncomingMedia, PermissionMode, SessionId, SessionMetaRecord, SettlementKind,
    TranscriptRecord, TurnId,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{
    error::AgentError,
    frame::ChildSessionStatus,
    interaction::{InteractionReply, PendingInteractionSlot, WaitOutcome},
    subscribers::{SubscriberKind, Subscription},
};

/// 用户发消息时的单个内容块输入。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IncomingPart {
    /// 纯文本内容。
    Text(String),
    /// 待物化的原始媒体二进制载荷。
    Media(IncomingMedia),
}

/// 向目标会话发送一条消息的完整输入。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendMessageInput {
    /// 内容块列表（至少包含一个非空文本或媒体块）。
    pub parts: Vec<IncomingPart>,
    /// 关联排队结果和后续通知。省略时由会话分配，不提供重复提交保护。
    pub input_id: Option<String>,
    /// 选择当前回合或后续独立回合接收这条消息。
    pub delivery: MessageDelivery,
}

/// 用户消息的投递意图，最终由目标会话按提交时的状态决定能否接受。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageDelivery {
    /// 空闲时启动，运行时追加到当前回合。
    Auto {
        /// 仅启动新回合时附带订阅。传 `None` 时调用方自行观察进度。
        subscribe: Option<SubscriberKind>,
    },
    /// 只向指定的运行中回合追加。即使在准入期间换了回合，也不会改投。
    Steer {
        /// 调用方正在观察的回合号。
        expected_turn_id: TurnId,
    },
    /// 空闲时直接启动，否则等前序任务成功后另起一轮。需要跨轮观察时单独订阅。
    FollowUp,
}

/// 发消息命令的执行结果（闭合枚举）。
#[derive(Debug)]
pub enum SendMessageOutcome {
    /// 首条输入已写入，回合已启动。最终结果需要从事件流获取。
    Started {
        /// 会话 ID。
        session_id: SessionId,
        /// 新回合编号。
        turn_id: TurnId,
        /// 仅自动投递且请求订阅时返回事件流。丢弃订阅不会中止回合。
        subscription: Option<Subscription>,
    },
    /// 输入已排入当前回合，尚未写入。若吸收前回合已停止，订阅者会收到 `InputDiscarded`。
    Queued {
        /// 会话 ID。
        session_id: SessionId,
        /// 当前活跃回合编号。
        turn_id: TurnId,
        /// 关联本轮的 `UserInput` 或 `InputDiscarded`。
        input_id: String,
    },
    /// 后续任务已在内存中排队，尚未分配回合号。前序失败、中止或运行时退出会放弃它。
    Scheduled {
        /// 会话 ID。
        session_id: SessionId,
        /// 关联后续的 `Start` 或 `InputDiscarded`。
        input_id: String,
    },
}

/// 手动压缩命令的执行结果（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactResult {
    /// 空闲时发起的压缩已完成，是否发生实际压缩见返回的统计。
    Completed(CompactionOutcome),
    /// 回合进行中，已登记在下一步边界执行强制压缩（不中断当前回合）。
    ScheduledForNextStep {
        /// 当前活跃回合编号。
        turn_id: TurnId,
    },
}

/// 分叉会话结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkResult {
    /// 新分叉出的会话元数据。
    pub meta: SessionMetaRecord,
    /// 分叉后上下文估算 token 数。
    pub prompt_estimate: u64,
}

/// 回滚上下文结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollbackResult {
    /// 回滚后上下文估算 token 数。
    pub prompt_estimate: u64,
}

/// 写锁释放后再应答，避免调用者拿到失败结果却无法重试。
pub(crate) enum BeforePersistOutcome {
    Proceed(Box<dyn FnOnce(Result<RollbackResult, AgentError>) + Send>),
    Aborted(Box<dyn FnOnce() + Send>),
}

/// 单一应答通道拥有的回滚操作抽象（消除双通道、bool 哨兵与错误兜底分支）。
pub(crate) trait RollbackOp: Send {
    fn is_cancelled(&self) -> bool;
    fn fail_before_run(self: Box<Self>, err: AgentError);
    fn run_before_persist(
        self: Box<Self>,
    ) -> Pin<Box<dyn Future<Output = BeforePersistOutcome> + Send>>;
}

/// 派生子智能体的意图级输入。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnSubagentInput {
    /// 可选同级唯一短名（省略时自动选取第一个空闲的 `agent-N`）。
    pub name: Option<String>,
    /// 任务简述（持久化于子会话头供 `list_agents` 展示）。
    pub description: String,
    /// 委派给子智能体的首轮任务正文。
    pub prompt: String,
    /// 可选指定模型 ID（未知模型直接报错，省略时继承父级当前模型）。
    pub model: Option<String>,
}

/// 派生子智能体成功后的返回值。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnedSubagent {
    /// 新子会话唯一标识。
    pub session_id: SessionId,
    /// 从根算起的完整名称路径。
    pub full_path: AgentPath,
    /// 子会话实际生效的模型 ID。
    pub model: String,
}

/// 跨智能体投递消息后的目标处理结果（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentDeliveryKind {
    /// 目标当前运行中，消息已入队将在下一步边界吸收。
    Queued,
    /// 目标原本空闲，消息已自动拉起新回合处理。
    Woken {
        /// 新启动的回合编号。
        turn_id: TurnId,
    },
}

/// `send_agent_message` 投递结果视图。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentMessageDelivery {
    /// 接收方完整名称路径。
    pub target_path: AgentPath,
    /// 接收方会话 ID。
    pub target_session_id: SessionId,
    /// 入队或唤醒状态。
    pub delivery: AgentDeliveryKind,
}

/// `list_agents` 节点当前运行状态（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TreeAgentStatus {
    /// 当前存在运行或收尾中的回合。
    Running,
    /// 当前空闲（持久化保留，可被 `send_message` 再次唤醒）。
    Idle,
}

/// `list_agents` 返回的单个树节点视图。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeAgentView {
    /// 会话 ID。
    pub session_id: SessionId,
    /// 从根算起的完整路径（根为 `lead`）。
    pub full_path: AgentPath,
    /// 是否为调用方自身。
    pub is_self: bool,
    /// 实时运行状态。
    pub status: TreeAgentStatus,
    /// 任务描述（根节点为其标题）。
    pub description: String,
    /// 上一回合结算终态类型（运行中或从未结算过则为 `None`）。
    pub last_outcome: Option<SettlementKind>,
}

/// 待写入目标会话收件箱的跨智能体结构化条目（首轮 `NewTask` 由派生创建者原子持锁启动，永不走收件队列）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PendingInboxItem {
    AgentMessage {
        from_path: AgentPath,
        to_path: AgentPath,
        content: String,
    },
    AgentSettlement {
        from_path: AgentPath,
        outcome: SettlementKind,
        closing_text: Option<String>,
    },
}

impl PendingInboxItem {
    pub(crate) fn into_record(self, turn_id: TurnId, queued_in_turn: bool) -> TranscriptRecord {
        match self {
            Self::AgentMessage {
                from_path,
                to_path,
                content,
            } => TranscriptRecord::AgentMessage {
                turn_id,
                from_path,
                to_path,
                content,
                queued_in_turn,
            },
            Self::AgentSettlement {
                from_path,
                outcome,
                closing_text,
            } => TranscriptRecord::AgentSettlement {
                turn_id,
                from_path,
                outcome,
                closing_text,
                queued_in_turn,
            },
        }
    }
}

/// 在停止、独立压缩或后续任务准入期间，连同答复权保留来信。
pub(crate) struct DeferredDelivery {
    pub(crate) item: PendingInboxItem,
    pub(crate) reply: oneshot::Sender<Result<AgentDeliveryKind, AgentError>>,
}

/// 随即时投递穿过准入脚本，防止定向补充在脚本返回后变为自动投递。
#[derive(Clone, Copy)]
pub(crate) enum UserTarget {
    Auto(Option<SubscriberKind>),
    Steer(TurnId),
}

/// 已经通过用户准入的消息，以及只能唤醒全新无人值守会话的调度任务。
pub(crate) enum Submission {
    User {
        parts: Vec<IncomingPart>,
        input_id: Option<String>,
        target: UserTarget,
        additional_context: Option<String>,
        cancel: CancellationToken,
    },
    Automation(String),
}

#[derive(Clone, Copy)]
pub(crate) enum AbortSource {
    User,
    Ancestor,
}

/// 发送给 `SessionActor` 的全部串行命令闭合枚举。
pub(crate) enum Command {
    PromptAdmission {
        target: UserTarget,
        reply: oneshot::Sender<Result<(PermissionMode, CancellationToken), AgentError>>,
    },
    FollowUp {
        parts: Vec<IncomingPart>,
        input_id: Option<String>,
        reply: oneshot::Sender<Result<SendMessageOutcome, AgentError>>,
    },
    SendMessage {
        submission: Submission,
        reply: oneshot::Sender<Result<SendMessageOutcome, AgentError>>,
    },
    DeliverInbox(DeferredDelivery),
    Subscribe {
        kind: SubscriberKind,
        reply: oneshot::Sender<Result<Subscription, AgentError>>,
    },
    Abort {
        source: AbortSource,
        reply: oneshot::Sender<Result<(), AgentError>>,
    },
    SetPermissionMode {
        permission_mode: PermissionMode,
        reply: oneshot::Sender<Result<PermissionMode, AgentError>>,
    },
    PersistPermissionMode,
    SetModel {
        model: String,
        reply: oneshot::Sender<Result<String, AgentError>>,
    },
    Rename {
        title: String,
        reply: oneshot::Sender<Result<String, AgentError>>,
    },
    Fork {
        at_turn_id: Option<TurnId>,
        reply: oneshot::Sender<Result<ForkResult, AgentError>>,
    },
    Compact {
        reply: oneshot::Sender<Result<CompactResult, AgentError>>,
    },
    RollbackContext {
        through_turn_id: TurnId,
        reason: String,
        op: Box<dyn RollbackOp>,
    },
    RegisterInteraction(PendingInteractionSlot),
    ResolveInteraction {
        interaction_id: String,
        answer: InteractionReply,
        reply: oneshot::Sender<Result<(), AgentError>>,
    },
    CancelInteraction {
        interaction_id: String,
    },
    WaitForInput {
        reply: oneshot::Sender<WaitOutcome>,
    },
    CancelWait,
    RecordDirectParentMessage {
        call_id: String,
        reply: oneshot::Sender<()>,
    },
    ForwardInteraction {
        from_session_id: SessionId,
        turn_id: TurnId,
        cancel: CancellationToken,
        slot: PendingInteractionSlot,
    },
    CancelForwardedInteractionsFrom {
        from_session_id: SessionId,
        turn_id: TurnId,
    },
    EmitChildSession {
        session_id: SessionId,
        full_path: AgentPath,
        parent_session_id: SessionId,
        status: ChildSessionStatus,
    },
    GetMeta {
        reply: oneshot::Sender<Result<SessionMetaRecord, AgentError>>,
    },
    /// 阻止后续命令越过删除提交点。释放写锁后应答，未被删除的成员会收到恢复信号。
    Quiesce {
        reply: oneshot::Sender<Result<(), AgentError>>,
        resume: CancellationToken,
    },
    /// 仅当顶层会话仍处于初始空闲状态、无任何挂起队列且磁盘只含原初始 `SessionMeta` 时原子回收。
    ReclaimIfUntouched {
        expected_meta: SessionMetaRecord,
        reply: oneshot::Sender<Result<bool, AgentError>>,
    },
}
