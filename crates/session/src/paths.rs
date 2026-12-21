//! 工作区编码与会话 / 媒体资产的磁盘目录布局及旁路锁路径。

use std::{
    borrow::Cow,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

use crate::{
    error::SessionError,
    ids::{AssetId, SessionId, WorkspacePath},
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum LocatorScope {
    Root,
    Subagent { root_session_id: SessionId },
}

/// 唯一标识磁盘上一个顶层会话或扁平子会话文件的定位器。
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionLocator {
    cwd: WorkspacePath,
    session_id: SessionId,
    scope: LocatorScope,
}

impl SessionLocator {
    /// 解析工作区和两个会话标识，按所属根会话定位当前会话。
    pub fn parse(
        cwd: &Path,
        root_session_id: &str,
        session_id: &str,
    ) -> Result<Self, SessionError> {
        let cwd = cwd.to_str().ok_or_else(|| SessionError::InvalidInput {
            field: "cwd",
            reason: "workspace path must be UTF-8".to_owned(),
        })?;
        Ok(Self::for_session(
            WorkspacePath::parse(cwd)?,
            SessionId::parse(root_session_id)?,
            SessionId::parse(session_id)?,
        ))
    }

    /// 构造顶层根会话定位器。
    #[must_use]
    pub const fn root(cwd: WorkspacePath, session_id: SessionId) -> Self {
        Self {
            cwd,
            session_id,
            scope: LocatorScope::Root,
        }
    }

    /// 构造归属指定根会话的扁平子会话定位器（拒绝 `session_id == root_session_id` 以防路径与锁碰撞）。
    pub fn subagent(
        cwd: WorkspacePath,
        root_session_id: SessionId,
        session_id: SessionId,
    ) -> Result<Self, SessionError> {
        if root_session_id == session_id {
            return Err(SessionError::InvalidInput {
                field: "session_id",
                reason: "subagent session_id must differ from root_session_id".to_owned(),
            });
        }
        Ok(Self {
            cwd,
            session_id,
            scope: LocatorScope::Subagent { root_session_id },
        })
    }

    /// 按 `session_id` 与 `root_session_id` 是否相等安全构造根或子会话定位器（不可违背同 ID 不变量）。
    #[must_use]
    pub fn for_session(
        cwd: WorkspacePath,
        root_session_id: SessionId,
        session_id: SessionId,
    ) -> Self {
        if root_session_id == session_id {
            Self::root(cwd, session_id)
        } else {
            Self {
                cwd,
                session_id,
                scope: LocatorScope::Subagent { root_session_id },
            }
        }
    }

    /// 返回所属工作区路径。
    #[must_use]
    pub const fn cwd(&self) -> &WorkspacePath {
        &self.cwd
    }

    /// 返回当前会话标识。
    #[must_use]
    pub const fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    /// 返回整棵会话树的根会话标识（顶层会话返回自身，子会话返回归属根会话 ID）。
    #[must_use]
    pub const fn root_session_id(&self) -> &SessionId {
        match &self.scope {
            LocatorScope::Root => &self.session_id,
            LocatorScope::Subagent { root_session_id } => root_session_id,
        }
    }

    /// 返回整棵会话树的根会话定位器（顶层会话返回自身克隆，子会话返回归属根会话定位器）。
    #[must_use]
    pub fn root_locator(&self) -> Self {
        Self::root(self.cwd.clone(), self.root_session_id().clone())
    }

    /// 是否为子会话定位器。
    #[must_use]
    pub const fn is_subagent(&self) -> bool {
        matches!(self.scope, LocatorScope::Subagent { .. })
    }
}

/// 将工作区路径编码为跨平台安全的短目录键（可读前缀 + 16 位 SHA-256 防碰撞）。
pub(crate) fn encode_workspace_key(cwd: &WorkspacePath) -> String {
    encode_workspace_key_str(cwd.as_str(), cfg!(windows))
}

pub(crate) fn encode_workspace_key_str(raw: &str, case_fold_ascii: bool) -> String {
    let canonical: Cow<'_, str> = if case_fold_ascii {
        Cow::Owned(raw.to_ascii_lowercase())
    } else {
        Cow::Borrowed(raw)
    };

    let digest = Sha256::digest(canonical.as_bytes());
    let suffix = encode_lower_hex(digest.get(..8).unwrap_or(&[]));

    let tail = raw.rsplit('/').find(|seg| !seg.is_empty()).unwrap_or("ws");
    let mut prefix: String = tail
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .take(24)
        .collect();
    if prefix.is_empty() {
        prefix.push_str("ws");
    }
    format!("{prefix}-{suffix}")
}

pub(crate) fn encode_lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(nibble_to_hex(byte >> 4));
        out.push(nibble_to_hex(byte & 0x0F));
    }
    out
}

const fn nibble_to_hex(nibble: u8) -> char {
    match nibble {
        0 => '0',
        1 => '1',
        2 => '2',
        3 => '3',
        4 => '4',
        5 => '5',
        6 => '6',
        7 => '7',
        8 => '8',
        9 => '9',
        10 => 'a',
        11 => 'b',
        12 => 'c',
        13 => 'd',
        14 => 'e',
        _ => 'f',
    }
}

pub(crate) fn project_root_dir(data_dir: &Path, cwd: &WorkspacePath) -> PathBuf {
    data_dir.join("projects").join(encode_workspace_key(cwd))
}

pub(crate) fn sessions_dir(data_dir: &Path, cwd: &WorkspacePath) -> PathBuf {
    project_root_dir(data_dir, cwd).join("sessions")
}

pub(crate) fn session_file_path(data_dir: &Path, locator: &SessionLocator) -> PathBuf {
    match &locator.scope {
        LocatorScope::Root => {
            sessions_dir(data_dir, &locator.cwd).join(format!("{}.jsonl", locator.session_id))
        }
        LocatorScope::Subagent { root_session_id } => {
            subagents_dir(data_dir, &locator.cwd, root_session_id)
                .join(format!("{}.jsonl", locator.session_id))
        }
    }
}

pub(crate) fn session_lock_path(data_dir: &Path, locator: &SessionLocator) -> PathBuf {
    match &locator.scope {
        LocatorScope::Root => {
            sessions_dir(data_dir, &locator.cwd).join(format!("{}.lock", locator.session_id))
        }
        LocatorScope::Subagent { root_session_id } => {
            subagents_dir(data_dir, &locator.cwd, root_session_id)
                .join(format!("{}.lock", locator.session_id))
        }
    }
}

pub(crate) fn session_subdir_path(
    data_dir: &Path,
    cwd: &WorkspacePath,
    root_id: &SessionId,
) -> PathBuf {
    sessions_dir(data_dir, cwd).join(root_id.as_str())
}

pub(crate) fn subagents_dir(data_dir: &Path, cwd: &WorkspacePath, root_id: &SessionId) -> PathBuf {
    session_subdir_path(data_dir, cwd, root_id).join("subagents")
}

pub(crate) fn assets_dir(data_dir: &Path, cwd: &WorkspacePath) -> PathBuf {
    project_root_dir(data_dir, cwd).join("assets")
}

pub(crate) fn asset_file_path(
    data_dir: &Path,
    cwd: &WorkspacePath,
    asset_id: &AssetId,
    ext: &str,
) -> PathBuf {
    assets_dir(data_dir, cwd).join(format!("{}.{ext}", asset_id.as_str()))
}
