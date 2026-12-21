//! 会话只读视图、媒体查询及转录文件读取。

use std::{
    cmp::Reverse,
    fs::{self, File},
    io::{BufRead, BufReader, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
    time::UNIX_EPOCH,
};

use crate::{
    assets::{AssetData, load_asset},
    error::SessionError,
    ids::{AssetId, SessionId, WorkspacePath},
    paths::{SessionLocator, session_file_path, sessions_dir},
    record::{PermissionMode, SessionMetaRecord, TranscriptRecord},
    view::{UiTurnView, fold_ui_turns},
};

/// 面向会话列表的只读摘要视图。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionSummaryView {
    /// 会话标识。
    pub session_id: SessionId,
    /// 所属工作区路径。
    pub cwd: WorkspacePath,
    /// 展示标题。
    pub title: String,
    /// 当前模型 ID。
    pub model: String,
    /// 当前权限模式。
    pub permission_mode: PermissionMode,
    /// 创建时间戳（Unix 毫秒）。
    pub created_at_ms: u64,
    /// 更新时间戳（Unix 毫秒）。
    pub updated_at_ms: u64,
}

/// 会话磁盘文件指纹（用于检测 `Idle` 期间是否被离线进程追加写入）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileFingerprint {
    /// 文件字节数。
    pub byte_len: u64,
    /// 最近修改时间（Unix 毫秒）。
    pub modified_ms: u64,
}

/// 会话只读句柄。克隆仅共享不可变数据目录，不持有打开的文件。
#[derive(Clone, Debug)]
pub struct SessionReader {
    pub(crate) data_dir: Arc<Path>,
}

impl SessionReader {
    /// 列出工作区顶层会话，按各会话最后一条元数据的 `updated_at_ms` 降序排列。
    /// 单独追加对话不会更新这个时间。
    pub fn list(&self, cwd: &WorkspacePath) -> Result<Vec<SessionSummaryView>, SessionError> {
        let mut summaries: Vec<_> = list_metas(sessions_dir(&self.data_dir, cwd))?
            .into_iter()
            .map(|meta| SessionSummaryView {
                session_id: meta.session_id,
                cwd: meta.cwd,
                title: meta.title,
                model: meta.model,
                permission_mode: meta.permission_mode,
                created_at_ms: meta.created_at_ms,
                updated_at_ms: meta.updated_at_ms,
            })
            .collect();
        summaries.sort_by_key(|item| Reverse(item.updated_at_ms));
        Ok(summaries)
    }

    /// 按回合号读取仍可见的历史。隐藏已回滚的内容，保留原始工具输出并单列摘要。
    ///
    /// 此查询只读磁盘，不等待活动回合结束。排队但尚未写入的输入不会出现在结果里。
    pub fn read_ui_turns(&self, locator: &SessionLocator) -> Result<Vec<UiTurnView>, SessionError> {
        let path = session_file_path(&self.data_dir, locator);
        let (records, _) = read_records_and_fingerprint(&path, locator.session_id())?;
        Ok(fold_ui_turns(records))
    }

    /// 按工作区与资产 ID 读取已落盘媒体二进制内容。
    pub fn read_asset(
        &self,
        cwd: &WorkspacePath,
        asset_id: &AssetId,
    ) -> Result<AssetData, SessionError> {
        load_asset(&self.data_dir, cwd, asset_id)
    }
}

pub(crate) fn list_metas(dir: PathBuf) -> Result<Vec<SessionMetaRecord>, SessionError> {
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => return Err(SessionError::Io { path: dir, source }),
    };

    let mut metas = Vec::new();
    for entry_res in entries {
        let entry = match entry_res {
            Ok(entry) => entry,
            Err(source) => return Err(SessionError::Io { path: dir, source }),
        };
        let path = entry.path();
        if !path.is_file() || path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Ok(session_id) = SessionId::parse(stem) else {
            continue;
        };
        match read_latest_meta(&path, &session_id) {
            Ok(Some(meta)) => metas.push(meta),
            Ok(None) | Err(SessionError::NotFound { .. }) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(metas)
}

pub(crate) fn read_latest_meta(
    path: &Path,
    session_id: &SessionId,
) -> Result<Option<SessionMetaRecord>, SessionError> {
    let mut latest = None;
    scan_records(path, session_id, |record| {
        if session_meta(&record).is_some() {
            latest = Some(record);
        }
    })?;
    Ok(latest.as_ref().and_then(session_meta).cloned())
}

pub(crate) fn read_records_and_fingerprint(
    path: &Path,
    session_id: &SessionId,
) -> Result<(Vec<TranscriptRecord>, FileFingerprint), SessionError> {
    let mut records = Vec::new();
    let fingerprint = scan_records(path, session_id, |record| records.push(record))?;
    Ok((records, fingerprint))
}

fn scan_records(
    path: &Path,
    session_id: &SessionId,
    mut visit: impl FnMut(TranscriptRecord),
) -> Result<FileFingerprint, SessionError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Err(SessionError::NotFound {
                session_id: session_id.as_str().to_owned(),
            });
        }
        Err(source) => {
            return Err(SessionError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };

    let metadata = file.metadata().map_err(|source| SessionError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let fingerprint = fingerprint_from_metadata(&metadata);

    let reader = BufReader::new(file);
    for line_res in reader.lines() {
        let line = line_res.map_err(|source| SessionError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: TranscriptRecord =
            serde_json::from_str(trimmed).map_err(|err| SessionError::Codec {
                path: path.to_path_buf(),
                source: Box::new(err),
            })?;
        visit(rec);
    }
    Ok(fingerprint)
}

pub(crate) fn latest_meta(records: &[TranscriptRecord]) -> Option<&SessionMetaRecord> {
    records.iter().rev().find_map(session_meta)
}

fn session_meta(record: &TranscriptRecord) -> Option<&SessionMetaRecord> {
    match record {
        TranscriptRecord::SessionMeta(meta) => Some(meta),
        TranscriptRecord::AdditionalContext { .. }
        | TranscriptRecord::User { .. }
        | TranscriptRecord::Assistant { .. }
        | TranscriptRecord::ToolResult { .. }
        | TranscriptRecord::Compact { .. }
        | TranscriptRecord::Summary { .. }
        | TranscriptRecord::Rollback { .. }
        | TranscriptRecord::NewTask { .. }
        | TranscriptRecord::AgentMessage { .. }
        | TranscriptRecord::AgentSettlement { .. }
        | TranscriptRecord::InboxObserved { .. } => None,
    }
}

pub(crate) fn fingerprint_from_metadata(meta: &fs::Metadata) -> FileFingerprint {
    let modified_ms = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0);
    FileFingerprint {
        byte_len: meta.len(),
        modified_ms,
    }
}
