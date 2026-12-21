//! 在一个会话回合内反复请求模型、执行工具，并与会话确认是否结束。
//!
//! 活跃回合用 [`run_turn`]，输入和持久化由 [`TurnPort`] 协调。
//! 空闲时用 [`compact_idle`] 单独压缩历史。两种任务都会随结果归还上下文窗口。

mod compaction;
mod error;
mod event;
mod port;
mod prompt;
mod tools;
mod turn;

#[cfg(test)]
mod tests;

pub use compaction::{IdleCompactionOutput, compact_idle};
pub use error::{PortError, TurnFailureClass, TurnLoopError};
pub use event::TurnEvent;
pub use port::{
    FinishDecision, TurnDeps, TurnDepsInit, TurnInput, TurnInputs, TurnOutcome, TurnPort,
    validate_model, validate_model_and_media,
};
pub use prompt::PromptContributor;
pub use turn::run_turn;
