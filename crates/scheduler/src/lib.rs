//! 按五段 UTC Cron 管理定时任务，每次触发向新建的无人值守会话投递一条任务消息。
//!
//! [`SchedulerManager`] 持久化计划和投递结果。回合执行由会话管理者负责，
//! 宿主决定何时启动、停止和等待后台巡检。

mod cron;
mod error;
mod manager;
mod store;

#[cfg(test)]
mod tests;

pub use cron::CronExpr;
pub use error::SchedulerError;
pub use manager::{
    AutomationEntry, AutomationId, CreateAutomationInput, SchedulerManager,
    TriggerAutomationResult, UpdateAutomationInput,
};
