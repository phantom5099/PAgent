//! 会话 JSONL 转录记录闭合枚举与权限元数据持久化定义（仅用于磁盘格式，不对外作为 wire DTO）。

use serde::{Deserialize, Serialize};

use crate::ids::{AgentPath, AssetId, SessionId, TurnId, WorkspacePath};

/// 会话权限模式，按操作权限从小到大排列，子会话只能继承或收紧。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    /// 修改文件和访问网络前需要批准。
    ReadOnly,
    /// 工作区内可写，越界操作需要批准。
    #[default]
    Workspace,
    /// 放开工作区和网络限制。
    FullAccess,
}

/// 会话的交互资格。观察事件流不会改变无人值守任务的授权条件。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionInteraction {
    /// 在线交互订阅者可以答复审批和提问。
    Interactive,
    /// 只允许观察，不向用户请求审批或提问。
    Unattended,
}

/// 落盘媒体块元数据。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredMediaPart {
    /// 内容寻址资产标识。
    pub asset: AssetId,
    /// 经魔数校验的 MIME 类型。
    pub mime_type: String,
    /// 原始字节长度。
    pub bytes: u64,
    /// 可选原始文件名。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
}

/// 落盘用户输入内容块。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StoredPart {
    /// 纯文本片段。
    Text {
        /// 文本内容。
        text: String,
    },
    /// 媒体资产引用片段。
    Media(StoredMediaPart),
}

/// 用户记录来源分类。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserSource {
    /// 真实用户输入或外部唤醒输入。
    User,
}

/// 落盘模型思考链数据。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredReasoning {
    /// 面向展示与回放的推理文本。
    pub text: String,
}

/// 落盘工具调用声明。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredToolCall {
    /// 工具调用唯一标识。
    pub id: String,
    /// 工具名称。
    pub name: String,
    /// JSON 编码的原始参数文本。
    pub arguments_json: String,
}

/// 落盘模型 token 用量统计。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredTokenUsage {
    /// 输入 token 数。
    pub input_tokens: u64,
    /// 输出 token 数。
    pub output_tokens: u64,
    /// 缓存命中 token 数。
    pub cached_input_tokens: u64,
}

/// 子会话在会话树中的持久谱系元数据（仅子会话携带，顶层根会话为 `None`）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentLineage {
    /// 所属整棵树的顶层根会话 ID。
    pub root_session_id: SessionId,
    /// 直接派发父会话 ID。
    pub parent_session_id: SessionId,
    /// 从根算起的唯一层级名称路径（如 `reviewer`、`reviewer/checker`）。
    pub full_path: AgentPath,
    /// 派发时赋予的任务简述（供 `list_agents` 跨回合保留展示）。
    pub description: String,
}

/// 子智能体回合结算终态类型（闭合枚举）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum SettlementKind {
    /// 正常完成回合。
    Completed,
    /// 被取消或被祖先显式中止。
    Interrupted,
    /// 发生错误退出。
    Failed {
        /// 脱敏失败摘要。
        reason: String,
    },
}

impl SettlementKind {
    /// 返回稳定短标签。
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Failed { .. } => "failed",
        }
    }
}

/// 会话元数据记录（追加式更新，最后一条生效）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMetaRecord {
    /// 会话唯一标识。
    pub session_id: SessionId,
    /// 新会话从继承的有效历史之后分配首个本地回合，回滚不改变这个起点。
    pub(crate) first_local_turn_id: TurnId,
    /// 所属工作区路径。
    pub cwd: WorkspacePath,
    /// 会话展示标题。
    pub title: String,
    /// 当前配置的模型 ID。
    pub model: String,
    /// 当前会话级权限模式。
    pub permission_mode: PermissionMode,
    /// 当前会话及子会话的交互资格。
    pub interaction: SessionInteraction,
    /// 可选子会话谱系元数据（顶层根会话固定为 `None`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<SubagentLineage>,
    /// 创建时间戳（Unix 毫秒）。
    pub created_at_ms: u64,
    /// 最后更新时间戳（Unix 毫秒）。
    pub updated_at_ms: u64,
}

impl SessionMetaRecord {
    /// 判断该回合是否为本会话首次运行，不把分叉继承的回合计作本地执行。
    #[must_use]
    pub fn is_first_local_turn(&self, turn_id: TurnId) -> bool {
        turn_id == self.first_local_turn_id
    }
}

/// JSONL 会话转录文件中的单条事实记录（闭合枚举）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TranscriptRecord {
    /// 会话元数据头或更新记录。
    SessionMeta(SessionMetaRecord),
    /// 跟随回合保存的附加上下文，不属于用户输入或助手回复。
    AdditionalContext {
        /// 所属回合号。
        turn_id: TurnId,
        /// 模型可见的补充信息。
        text: String,
    },
    /// 用户消息。
    User {
        /// 所属回合号。
        turn_id: TurnId,
        /// 内容块列表。
        content: Vec<StoredPart>,
        /// 来源分类。
        source: UserSource,
    },
    /// 助手回复与工具调用请求。
    Assistant {
        /// 所属回合号。
        turn_id: TurnId,
        /// 回复文本。
        content: String,
        /// 可选思考链。
        #[serde(skip_serializing_if = "Option::is_none")]
        reasoning: Option<StoredReasoning>,
        /// 工具调用列表。
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tool_calls: Vec<StoredToolCall>,
        /// 可选 token 用量。
        #[serde(skip_serializing_if = "Option::is_none")]
        usage: Option<StoredTokenUsage>,
    },
    /// 单次工具执行结果。
    ToolResult {
        /// 所属回合号。
        turn_id: TurnId,
        /// 对应的工具调用 ID。
        tool_call_id: String,
        /// 工具名。
        tool_name: String,
        /// 文本结果输出。
        output: String,
    },
    /// 一级微压缩标记（仅影响上下文投影，不删除原始记录）。
    Compact {
        /// 幂等去重 UUID。
        uuid: String,
        /// 起始回合（含）。
        start_turn_id: TurnId,
        /// 结束回合（含）。
        end_turn_id: TurnId,
    },
    /// 二级摘要压缩记录。
    Summary {
        /// 幂等去重 UUID。
        uuid: String,
        /// 起始回合（含）。
        start_turn_id: TurnId,
        /// 结束回合（含）。
        end_turn_id: TurnId,
        /// 模型生成的摘要正文。
        summary_text: String,
    },
    /// 上下文回滚标记（隐藏出现在其之前的 `turn_id >= through_turn_id` 历史记录）。
    Rollback {
        /// 回滚起点（含该回合及之后全部历史回合均被隐藏）。
        through_turn_id: TurnId,
        /// 回滚原因说明。
        reason: String,
    },
    /// 子智能体出生时的结构化新任务记录（注入自身/派发者/根名称，不改 `system` 以保提示词缓存）。
    NewTask {
        /// 所属回合号。
        turn_id: TurnId,
        /// 自身完整路径。
        self_path: AgentPath,
        /// 派发者路径。
        delegator_path: AgentPath,
        /// 根会话路径（`lead`）。
        root_path: AgentPath,
        /// 任务简述。
        description: String,
        /// 任务正文提示词。
        prompt: String,
    },
    /// 同树成员间经 `send_message` 投递的结构化消息记录。
    AgentMessage {
        /// 所属回合号。
        turn_id: TurnId,
        /// 发送方路径。
        from_path: AgentPath,
        /// 接收方路径。
        to_path: AgentPath,
        /// 消息正文。
        content: String,
        /// 是否在目标回合已处于运行中时追加到收件队列（`false` 表示直接从空闲唤醒开场，无需等待 [`Self::InboxObserved`] 边界）。
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        queued_in_turn: bool,
    },
    /// 子会话回合结束自动投递给直接父级的结构化结算记录（只含最后一步非空收尾文本）。
    AgentSettlement {
        /// 所属回合号。
        turn_id: TurnId,
        /// 子会话完整路径。
        from_path: AgentPath,
        /// 结算终态分类。
        outcome: SettlementKind,
        /// 最后一步助手非空收尾文本（空正文、中止或失败时为 `None`）。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        closing_text: Option<String>,
        /// 是否在父回合运行中追加到收件队列（配合 [`Self::InboxObserved`] 按 FIFO 还原实际吸收边界）。
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        queued_in_turn: bool,
    },
    /// 标记指定回合在当前步边界将此前已落盘的运行中收件批次按 FIFO 整批交付模型。
    InboxObserved {
        /// 所属回合号。
        turn_id: TurnId,
    },
}

impl TranscriptRecord {
    /// 若本记录属于某个具体回合，返回其 [`TurnId`]。
    #[must_use]
    pub const fn turn_id(&self) -> Option<TurnId> {
        match self {
            Self::AdditionalContext { turn_id, .. }
            | Self::User { turn_id, .. }
            | Self::Assistant { turn_id, .. }
            | Self::ToolResult { turn_id, .. }
            | Self::NewTask { turn_id, .. }
            | Self::AgentMessage { turn_id, .. }
            | Self::AgentSettlement { turn_id, .. }
            | Self::InboxObserved { turn_id } => Some(*turn_id),
            Self::SessionMeta(_)
            | Self::Compact { .. }
            | Self::Summary { .. }
            | Self::Rollback { .. } => None,
        }
    }

    /// 回滚、分叉和回合号分配都以记录所覆盖的末回合为准。
    pub(crate) const fn covered_through(&self) -> Option<TurnId> {
        match self {
            Self::Summary { end_turn_id, .. } | Self::Compact { end_turn_id, .. } => {
                Some(*end_turn_id)
            }
            Self::SessionMeta(_)
            | Self::Rollback { .. }
            | Self::AdditionalContext { .. }
            | Self::User { .. }
            | Self::Assistant { .. }
            | Self::ToolResult { .. }
            | Self::NewTask { .. }
            | Self::AgentMessage { .. }
            | Self::AgentSettlement { .. }
            | Self::InboxObserved { .. } => self.turn_id(),
        }
    }

    /// 是否为回合运行中排队入站的收件记录。
    #[must_use]
    pub const fn is_queued_in_turn(&self) -> bool {
        match self {
            Self::AgentMessage { queued_in_turn, .. }
            | Self::AgentSettlement { queued_in_turn, .. } => *queued_in_turn,
            Self::SessionMeta(_)
            | Self::AdditionalContext { .. }
            | Self::User { .. }
            | Self::Assistant { .. }
            | Self::ToolResult { .. }
            | Self::Compact { .. }
            | Self::Summary { .. }
            | Self::Rollback { .. }
            | Self::NewTask { .. }
            | Self::InboxObserved { .. } => false,
        }
    }
}
