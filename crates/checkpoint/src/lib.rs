//! 用独立 Git 仓库保存每个会话发生变更的回合起点。
//!
//! 先用 [`CheckpointStore::begin_turn`] 暂存起点，回合结束后由 [`TurnBaseline::finish`]
//! 决定是否创建标签。[`CheckpointStore::restore_checkpoint`] 只恢复工作区，
//! 调用方负责协调同一会话的并发写入和会话历史。

mod error;
mod store;

#[cfg(test)]
mod tests;

pub use error::CheckpointError;
pub use store::{CheckpointDiff, CheckpointEntry, CheckpointStore, RestoreSummary, TurnBaseline};
