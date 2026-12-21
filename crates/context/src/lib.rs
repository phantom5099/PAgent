//! 从会话转录恢复模型可见的历史，并按上下文预算压缩旧回合。
//!
//! [`ContextWindow::history`] 为下一次推理准备消息，[`project_assistant_response`]
//! 将回复分成待保存的助手记录和待执行的调用。压缩引起的写入由 [`CompactionHost`] 确认。

mod error;
mod host;
mod project;
mod tokens;
mod window;

#[cfg(test)]
mod tests;

pub use error::{ContextError, PersistError};
pub use host::{CompactionHost, CompactionTrigger, PersistOutcome, SummaryOutcome};
pub use project::project_assistant_response;
pub use window::{
    CompactionCommit, CompactionOutcome, ContextBudget, ContextWindow, HistoryRequest,
};
