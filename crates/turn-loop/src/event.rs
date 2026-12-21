//! 回合内产生的增量、工具调用与相位事件（不可序列化，统一由 `agent` 包装成 `Frame` 排序扇出）。

use session::{StoredTokenUsage, StoredToolCall};

/// 单回合推理过程中发往 `SessionActor` 的闭合事件枚举。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnEvent {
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
