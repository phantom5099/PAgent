//! 在 Rust 进程内运行会话，查询历史，管理工作区检查点。
//!
//! 用 [`load_app_config`] 选择数据目录，再调用 [`assemble_runtime`]。
//! [`AssembledRuntime::hub`] 接受修改会话的命令，[`AssembledRuntime::sessions`]
//! 只提供已保存的历史和媒体。两者可使用同一份 [`sessions::SessionLocator`]。
//!
//! # 创建会话并读取历史
//!
//! 示例使用独立的临时数据目录和工作区。创建会话只写入元数据，无需推理凭据。
//!
//! ```
//! use pagent::{
//!     assemble_runtime, load_app_config,
//!     sessions::{CreateSessionInput, PermissionMode, SessionLocator, WorkspacePath},
//! };
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let data = tempfile::tempdir()?;
//! let workspace = tempfile::tempdir()?;
//! let config = load_app_config(Some(data.path()))?;
//! let rt = assemble_runtime(&config)?;
//! let meta = rt.hub().create_session(CreateSessionInput {
//!     cwd: WorkspacePath::parse(workspace.path().to_str().ok_or("工作区路径不是 UTF-8")?)?,
//!     title: "审查工作区".to_owned(),
//!     model: rt.default_model().to_owned(),
//!     permission_mode: PermissionMode::ReadOnly,
//! })?;
//! let locator = SessionLocator::root(meta.cwd, meta.session_id);
//! let reader = rt.sessions();
//! assert!(reader.list(locator.cwd())?.iter().any(|s| &s.session_id == locator.session_id()));
//! assert!(reader.read_ui_turns(&locator)?.is_empty());
//! # Ok(())
//! # }
//! ```

mod config;
mod runtime;
mod telemetry;
mod tools;

#[cfg(test)]
mod tests;

pub use config::{AppConfig, ConfigError, DataDir, LogFilterConfig, load_app_config};
pub use runtime::{AssembledRuntime, RuntimeAssemblyError, assemble_runtime};
pub use telemetry::{TelemetryError, init_stderr_telemetry};

/// 会话生命周期、回合流式驱动、实时订阅帧与只读历史/媒体资产能力所需的领域类型。
pub mod sessions {
    pub use ::agent::{
        AgentDeliveryKind, AgentError, AgentMessageDelivery, ApprovalRequest, ChildSessionStatus,
        CompactResult, CompactionOutcome, EndOutcome, ForkResult, Frame, IncomingPart,
        MessageDelivery, PendingInteractionNotice, RollbackResult, SendMessageInput,
        SendMessageOutcome, SessionHub, SessionRuntimeState, SpawnSubagentInput, SpawnedSubagent,
        SubscriberKind, Subscription, TreeAgentStatus, TreeAgentView, TurnFrame,
    };
    pub use ::session::{
        AgentName, AgentPath, AssetData, AssetId, CreateSessionInput, IncomingMedia,
        PermissionMode, SessionError, SessionId, SessionInteraction, SessionLocator,
        SessionMetaRecord, SessionReader, SessionSummaryView, SettlementKind, StoredMediaPart,
        StoredPart, StoredTokenUsage, StoredToolCall, SubagentLineage, TurnId, UiTurnItemView,
        UiTurnView, WorkspacePath,
    };
}

/// 只读模型目录查询与模型调用错误领域类型。
pub mod models {
    pub use ::llm::{LlmError, ModelCapabilities, ModelCatalog, ModelEntry};
}

/// Shadow Git 工作区代码快照查询、差异预览与恢复能力所需的领域类型。
pub mod checkpoints;

/// 单次人工审批与 `ask_user` 结构化提问答复能力所需的领域类型。
pub mod interactions {
    pub use ::approval::ApprovalOutcome;
    pub use ::tools_ask_user::{
        AskAnswer, AskQuestion, AskUserReply, AskUserRequest, QuestionKind,
    };

    pub use crate::tools::ask_user::{InteractionAnswer, InteractionView, resolve, view};
}

/// `SKILL.md` 全局与工作区技能发现能力所需的领域类型。
pub mod skills {
    pub use ::skill::{
        SkillError, SkillName, SkillRegistry, SkillScope, SkillSource, SkillSummary,
    };
}

/// MCP 服务器配置与懒连接池管理能力所需的领域类型。
pub mod mcp {
    pub use ::mcp::{
        McpConnectionState, McpError, McpManager, McpScope, McpServerConfig, McpServerConfigInit,
        McpServerEntry, McpServerName, McpSource, McpTransport, McpUrl,
    };
}

/// 标准 5 段 UTC Cron 定时自动化任务管理与触发能力所需的领域类型。
pub mod automations {
    pub use ::scheduler::{
        AutomationEntry, AutomationId, CreateAutomationInput, CronExpr, SchedulerError,
        SchedulerManager, TriggerAutomationResult, UpdateAutomationInput,
    };
}

/// 音频魔数/体积校验与多供应商语音转写能力所需的领域类型。
pub mod transcription {
    pub use ::transcription::{
        TranscriptionError, TranscriptionRequest, TranscriptionResult, TranscriptionService,
        ValidatedAudio,
    };
}
