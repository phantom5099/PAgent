//! 供应商中立的模型消息、工具定义与流式响应数据结构（不派生对外 wire `Serialize`）。

/// 多模态输入内容块。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContentPart {
    /// 纯文本内容。
    Text(String),
    /// 已加载为 Base64 的媒体内容块（图像或音频）。
    Media {
        /// 经魔数确认的 MIME 类型。
        mime_type: String,
        /// 标准 Base64 编码字节。
        data_base64: String,
        /// 可选文件名。
        filename: Option<String>,
    },
}

/// 助手思考链块。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReasoningBlock {
    /// 推理正文。
    pub text: String,
}

/// 模型发起的工具调用请求。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolCallRequest {
    /// 调用唯一 ID。
    pub id: String,
    /// 工具名称。
    pub name: String,
    /// JSON 文本格式参数。
    pub arguments_json: String,
}

/// 发送给模型的工具描述。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolDefinition {
    /// 工具名称。
    pub name: String,
    /// 工具说明。
    pub description: String,
    /// 参数 JSON Schema 文本。
    pub parameters_schema_json: String,
}

/// 供应商中立的对话消息（闭合枚举）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelMessage {
    /// 系统或压缩摘要上下文消息。
    System {
        /// 可选角色名称（如 `compacted_history`）。
        name: Option<String>,
        /// 文本正文。
        text: String,
    },
    /// 用户消息（支持文本与多模态媒体块）。
    User {
        /// 内容块列表。
        parts: Vec<ContentPart>,
    },
    /// 助手回复消息。
    Assistant {
        /// 文本正文。
        text: String,
        /// 可选思考链。
        reasoning: Option<ReasoningBlock>,
        /// 工具调用列表。
        tool_calls: Vec<ToolCallRequest>,
    },
    /// 工具结果消息。
    Tool {
        /// 对应的工具调用 ID。
        call_id: String,
        /// 工具名称。
        name: String,
        /// 文本输出。
        output: String,
    },
}

/// 单次模型调用的 token 统计。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TokenUsage {
    /// 输入 token 数。
    pub input_tokens: u64,
    /// 输出 token 数。
    pub output_tokens: u64,
    /// 缓存命中输入 token 数。
    pub cached_input_tokens: u64,
}

/// 流式推理增量事件。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamDelta {
    /// 思考链增量文本。
    Reasoning(String),
    /// 助手正文增量文本。
    Text(String),
}

/// 单次模型流式补全请求。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionRequest {
    /// 目录中的完整模型 ID（`供应商/上游模型 ID`）。
    pub model_id: String,
    /// 系统提示词（每回合冻结）。
    pub system: String,
    /// 中立消息历史。
    pub messages: Vec<ModelMessage>,
    /// 本回合冻结的工具定义列表。
    pub tools: Vec<ToolDefinition>,
}

/// 单次模型补全完整响应。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionResponse {
    /// 完整助手文本输出。
    pub text: String,
    /// 可选完整思考链。
    pub reasoning: Option<ReasoningBlock>,
    /// 工具调用列表。
    pub tool_calls: Vec<ToolCallRequest>,
    /// 可选 token 用量。
    pub usage: Option<TokenUsage>,
}
