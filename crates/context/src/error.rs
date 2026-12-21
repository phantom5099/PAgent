//! 上下文投影与压缩错误类型。

use std::error::Error;

use thiserror::Error;

/// `CompactionHost::persist_record` 落盘失败原因（必须携带底层 `#[source]` 错误链）。
#[derive(Debug, Error)]
#[error("failed to persist compaction record: {message}")]
pub struct PersistError {
    message: String,
    #[source]
    source: Box<dyn Error + Send + Sync>,
}

impl PersistError {
    /// 从底层错误构造持久化错误。
    #[must_use]
    pub fn new(message: impl Into<String>, source: Box<dyn Error + Send + Sync>) -> Self {
        Self {
            message: message.into(),
            source,
        }
    }
}

/// 上下文构建与压缩错误。
#[derive(Debug, Error)]
pub enum ContextError {
    /// 压缩或历史准备期间取消令牌已触发。
    #[error("context preparation cancelled")]
    Cancelled,
    /// 宿主未能确认此次提交。先前步骤已提交的记录仍然生效。
    #[error(transparent)]
    Persist(#[from] PersistError),
    /// 二级摘要压缩调用模型失败。
    #[error("compaction LLM call failed: {0}")]
    Llm(#[from] llm::LlmError),
    /// 加载媒体资产内容失败。
    #[error("failed to resolve media asset: {0}")]
    Asset(#[from] session::SessionError),
}
