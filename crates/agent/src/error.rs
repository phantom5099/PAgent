//! 会话 Actor 与调度中心领域错误类型（屏蔽 `turn-loop` 内部错误，同时保留 `#[source]` 错误链）。

use std::error::Error;

use session::TurnId;
use thiserror::Error;
use turn_loop::{TurnFailureClass, TurnLoopError};

/// `SessionHub` 与 `SessionActor` 命令执行失败原因。
#[derive(Debug, Error)]
pub enum AgentError {
    /// 输入参数不合法（如空消息、空标题或非法模型）。
    #[error("invalid agent input ({field}): {reason}")]
    InvalidInput {
        /// 违规字段名。
        field: &'static str,
        /// 具体说明。
        reason: String,
    },
    /// 目标会话不存在。
    #[error("session '{session_id}' not found")]
    SessionNotFound {
        /// 目标会话 ID。
        session_id: String,
    },
    /// 目标会话已被删除，拒绝后续一切写入或续跑命令。
    #[error("session '{session_id}' has been deleted")]
    SessionDeleted {
        /// 会话 ID。
        session_id: String,
    },
    /// 目标回合已不在运行，追加输入未提交。
    #[error("turn {expected_turn_id} is not the active turn")]
    TurnMismatch {
        /// 本次追加指定的目标回合。
        expected_turn_id: TurnId,
    },
    /// 已排队的任务正在准入，新的输入不能抢先启动。
    #[error("a scheduled input is awaiting admission")]
    AdmissionPending,
    /// 当前回合正处于中止结算阶段，拒绝并发命令。
    #[error("session '{session_id}' is currently stopping an active turn")]
    TurnStopping {
        /// 会话 ID。
        session_id: String,
    },
    /// 目标会话文件正被另一个离线进程持有排他写锁。
    #[error("session '{session_id}' is locked by another active writer")]
    SessionLocked {
        /// 会话 ID。
        session_id: String,
    },
    /// 目标挂起交互（审批或提问）不存在或已结束。
    #[error("pending interaction '{interaction_id}' not found")]
    InteractionNotFound {
        /// 交互标识。
        interaction_id: String,
    },
    /// 当前调用方无权执行目标会话操作（如非祖先中止或跨树操作）。
    #[error("operation forbidden: {reason}")]
    Forbidden {
        /// 拒绝原因说明。
        reason: String,
    },
    /// 直接父会话的运行中子会话数量已达到上限。
    #[error("parent '{parent_path}' already has {limit} running direct subagents")]
    SubagentCapacityExceeded {
        /// 父会话名称路径。
        parent_path: String,
        /// 并发上限值。
        limit: usize,
    },
    /// 当前模型不支持所提交的媒体类型。
    #[error("{message}")]
    UnsupportedMedia {
        /// 错误描述。
        message: String,
        /// 底层原因链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// 推理或压缩操作被取消。
    #[error("operation cancelled")]
    Cancelled,
    /// 上游模型调用或凭据错误。
    #[error("{message}")]
    Upstream {
        /// 错误描述。
        message: String,
        /// 底层原因链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// 内部推理端口、上下文或任务故障。
    #[error("{message}")]
    Internal {
        /// 错误描述。
        message: String,
        /// 底层原因链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// 底层会话存储错误。
    #[error("session storage error: {0}")]
    Session(#[from] session::SessionError),
}

impl From<TurnLoopError> for AgentError {
    fn from(err: TurnLoopError) -> Self {
        let message = err.to_string();
        match err.classify() {
            TurnFailureClass::InvalidModelInput => Self::InvalidInput {
                field: "model",
                reason: message,
            },
            TurnFailureClass::UnsupportedMedia => Self::UnsupportedMedia {
                message,
                source: Box::new(err),
            },
            TurnFailureClass::Cancelled => Self::Cancelled,
            TurnFailureClass::Upstream => Self::Upstream {
                message,
                source: Box::new(err),
            },
            TurnFailureClass::Internal => Self::Internal {
                message,
                source: Box::new(err),
            },
        }
    }
}

impl AgentError {
    pub(crate) fn from_session(err: session::SessionError) -> Self {
        match err {
            session::SessionError::NotFound { session_id } => Self::SessionNotFound { session_id },
            session::SessionError::WriterLocked { session_id } => {
                Self::SessionLocked { session_id }
            }
            other @ (session::SessionError::InvalidInput { .. }
            | session::SessionError::AssetNotFound { .. }
            | session::SessionError::UnsupportedMedia { .. }
            | session::SessionError::Io { .. }
            | session::SessionError::Codec { .. }) => Self::Session(other),
        }
    }
}
