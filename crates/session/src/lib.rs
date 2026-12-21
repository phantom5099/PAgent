//! 按工作区保存会话的 JSONL 转录和媒体资产。
//!
//! 展示历史用 [`SessionReader::read_ui_turns`]，重建有效上下文用 [`resolve_effective_records`]。
//! 开始新回合时用 [`SessionStore::open_turn_writer`] 在写锁内读取完整记录，
//! 以免回滚后重复分配已使用的回合号。文件操作均为同步调用。

mod assets;
mod error;
mod ids;
mod paths;
mod reader;
mod record;
mod store;
mod view;
mod writer;

#[cfg(test)]
mod tests;

pub use assets::{AssetData, IncomingMedia};
pub use error::SessionError;
pub use ids::{AgentName, AgentPath, AssetId, SessionId, TurnId, WorkspacePath};
pub use paths::SessionLocator;
pub use reader::{FileFingerprint, SessionReader, SessionSummaryView};
pub use record::{
    PermissionMode, SessionInteraction, SessionMetaRecord, SettlementKind, StoredMediaPart,
    StoredPart, StoredReasoning, StoredTokenUsage, StoredToolCall, SubagentLineage,
    TranscriptRecord, UserSource,
};
pub use store::{
    CreateSessionInput, CreateSubagentSessionInput, DeletionOutcome, ForkedSession, LoadedSession,
    OpenedTurnWriter, SessionStore, normalize_title,
};
pub use view::{UiTurnItemView, UiTurnView, resolve_effective_records};
pub use writer::SessionWriter;
