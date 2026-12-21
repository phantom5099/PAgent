//! 从数据目录加载生命周期脚本，按触发事件时的会话权限依次执行。
//!
//! [`HookRunner`] 只接受各事件允许的脚本输出。消息和工具准入失败时拦截，
//! 观察事件不接受授权决定，结束事件返回的续跑建议由调用方决定是否采纳。

mod config;
mod decision;
mod error;
mod event;
mod process;
mod runner;

#[cfg(test)]
mod tests;

pub use decision::{PromptDecision, StopDecision, ToolDecision};
pub use error::HookError;
pub use event::{CompactOutcome, CompactTrigger, HookContext, TurnStatus};
pub use runner::HookRunner;
