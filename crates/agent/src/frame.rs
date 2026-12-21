//! 会话事件与订阅快照。面向客户端的 SSE 映射由 `app-server` 持有。

use session::{
    AgentPath, PermissionMode, SessionId, SettlementKind, StoredPart, StoredTokenUsage,
    StoredToolCall, TurnId,
};
use turn_loop::TurnEvent;

use crate::interaction::PendingInteractionNotice;

/// 会话当前运行态只读快照（用于 `GET /events` 首帧同步）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionRuntimeState {
    /// 没有活跃回合。独立压缩或后续任务准入期间仍可能拒绝开局。
    Idle,
    /// 回合正在运行。
    Running {
        /// 当前活跃回合编号。
        turn_id: TurnId,
    },
    /// 回合正在中止结算中。
    Stopping {
        /// 正在停止的回合编号。
        turn_id: TurnId,
    },
}

/// 回合结束终态分类（闭合枚举）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EndOutcome {
    /// 正常完成。
    Completed,
    /// 被显式中止或取消。
    Interrupted,
    /// 因错误终止。
    Error(String),
}

/// 子会话生命周期变更状态（投射至根会话事件流，便于 UI 实时展示整棵子会话树）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChildSessionStatus {
    /// 子会话已创建并启动首回合。
    Spawned,
    /// 已存在的空闲子会话被消息唤醒重新运行。
    Running,
    /// 子会话本回合已结算回归空闲。
    Idle {
        /// 本回合结算终态类型。
        outcome: SettlementKind,
    },
}

/// 回合内流式增量、工具调用与相位帧载荷（在 `agent` 端口边界由 `TurnEvent` 转换，屏蔽 `turn-loop` 内部类型）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnFrame {
    /// 处于正常执行相位（含可选最新步 token 用量）。
    Executing {
        /// 可选最近一次模型调用的 token 统计。
        usage: Option<StoredTokenUsage>,
    },
    /// 进入二级上下文摘要压缩相位。
    Compress,
    /// 模型思考链流式增量。
    ReasoningDelta(String),
    /// 模型助手正文流式增量。
    TextDelta(String),
    /// 模型发起一次工具调用（供前端展示并用于审批/提问 `call_id` 关联）。
    ToolCall {
        /// 工具调用详情。
        call: StoredToolCall,
    },
    /// 单次工具调用执行完毕。
    ToolResult {
        /// 对应调用 ID。
        call_id: String,
        /// 工具名。
        name: String,
        /// 原始输出文本。
        output: String,
    },
}

impl From<TurnEvent> for TurnFrame {
    fn from(event: TurnEvent) -> Self {
        match event {
            TurnEvent::Executing { usage } => Self::Executing { usage },
            TurnEvent::Compress => Self::Compress,
            TurnEvent::ReasoningDelta(text) => Self::ReasoningDelta(text),
            TurnEvent::TextDelta(text) => Self::TextDelta(text),
            TurnEvent::ToolCall { call } => Self::ToolCall { call },
            TurnEvent::ToolResult {
                call_id,
                name,
                output,
            } => Self::ToolResult {
                call_id,
                name,
                output,
            },
        }
    }
}

/// `SessionActor` 统一排序并扇出给订阅者的闭合帧枚举（严禁派生对外 wire `Serialize`）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// 新建观察流连接时的首帧状态快照（含当前挂起的审批或外部工具交互）。
    Snapshot {
        /// 订阅建立时生效的权限模式。
        permission_mode: PermissionMode,
        /// 当前运行态。
        state: SessionRuntimeState,
        /// 若当前回合正等待人工审批或外部工具答复，附带该挂起交互快照。
        pending_interaction: Option<PendingInteractionNotice>,
        /// 尚未启动的后续任务标识，按执行顺序排列。
        scheduled_ids: Vec<String>,
    },
    /// 会话接收了一项后续任务，尚未为其分配回合号。
    InputScheduled {
        /// 用于关联启动或丢弃通知的输入标识。
        id: String,
    },
    /// 首条输入已提交，新回合开始执行。
    Start {
        /// 新回合编号。
        turn_id: TurnId,
        /// 本次开局的输入标识。排队任务沿用此前公布的标识。
        input_id: Option<String>,
    },
    /// 回合内增量或相位事件。
    Turn(TurnFrame),
    /// 回合中工具发起的人机交互请求（审批或外部工具交互）。
    InteractionRequested(PendingInteractionNotice),
    /// 挂起交互已由用户答复、取消或因无在线交互订阅者收敛关闭。
    InteractionResolved {
        /// 已关闭的交互 ID。
        id: String,
    },
    /// 回合中吸收的 steer 用户输入（此时已写入转录）。
    UserInput {
        /// 将此通知与排队输入关联的标识。
        id: String,
        /// 所属回合编号。
        turn_id: TurnId,
        /// 落盘后的内容块。
        content: Vec<StoredPart>,
    },
    /// 放弃尚未吸收的本轮输入或尚未启动的后续任务。
    InputDiscarded {
        /// 被丢弃的输入 ID 列表。
        ids: Vec<String>,
    },
    /// 回合中热更新权限后的通知帧。
    PermissionChanged {
        /// 生效中的最新权限模式。
        permission_mode: PermissionMode,
    },
    /// 子会话创建、唤醒或结算回归空闲的状态帧（广播到根会话订阅流）。
    ChildSession {
        /// 子会话 ID。
        session_id: SessionId,
        /// 子会话从根算起的完整路径。
        full_path: AgentPath,
        /// 直接父会话 ID。
        parent_session_id: SessionId,
        /// 最新状态。
        status: ChildSessionStatus,
    },
    /// 回合结算结束帧。
    End {
        /// 结束的回合编号。
        turn_id: TurnId,
        /// 终态原因。
        outcome: EndOutcome,
    },
}
