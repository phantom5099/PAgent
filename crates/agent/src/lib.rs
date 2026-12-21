//! 用 [`SessionHub`] 管理会话、追加输入、安排后续回合或派生协作成员。
//!
//! 每个会话按顺序处理命令，推理期间仍能接收输入。发送成功时检查 [`SendMessageOutcome`]
//! 以区分已启动、本轮待吸收和后续待启动。回合结果通过 [`Frame::End`] 交付，丢弃 [`Subscription`] 只会退订。

mod actor;
mod command;
mod error;
mod frame;
mod hub;
mod interaction;
mod io;
mod lifecycle;
mod port;
mod state;
mod subscribers;

#[cfg(test)]
mod tests;

pub use command::{
    AgentDeliveryKind, AgentMessageDelivery, CompactResult, ForkResult, IncomingPart,
    MessageDelivery, RollbackResult, SendMessageInput, SendMessageOutcome, SpawnSubagentInput,
    SpawnedSubagent, TreeAgentStatus, TreeAgentView,
};
pub use context::CompactionOutcome;
pub use error::AgentError;
pub use frame::{ChildSessionStatus, EndOutcome, Frame, SessionRuntimeState, TurnFrame};
pub use hub::{
    SessionHub, WeakSessionHub, reclaim_untouched_session, request_external_interaction,
    resolve_interaction, rollback_context_with, send_agent_message_from_tool, start_automation,
    wait_for_input,
};
pub use interaction::{
    ApprovalRequest, ExternalDisplay, ExternalInteraction, ExternalReply, ExternalResolveResult,
    InteractionReply, PendingInteractionNotice, WaitOutcome,
};
pub use lifecycle::{LifecycleError, RollbackWithError, SessionLifecycleHook, TurnEndFuture};
pub use subscribers::{SubscriberKind, Subscription};
pub use turn_loop::{PromptContributor, TurnDeps, TurnDepsInit};
