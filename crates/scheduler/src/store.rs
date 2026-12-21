//! `automations.json` 软链越界防护与零克隆借用序列化原子落盘读写。

use std::{
    fs,
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::{error::SchedulerError, manager::AutomationEntry};

const AUTOMATIONS_FILE: &str = "automations.json";

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AutomationsDocumentOwned {
    #[serde(default)]
    automations: Vec<AutomationEntry>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AutomationsDocumentRef<'a> {
    automations: &'a [AutomationEntry],
}

pub(crate) fn load_automations_file(
    data_dir: &Path,
) -> Result<Vec<AutomationEntry>, SchedulerError> {
    if !data_dir.exists() {
        return Ok(Vec::new());
    }
    let path = checked_automations_path(data_dir)?;
    let raw = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => return Err(SchedulerError::Io { path, source }),
    };
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    let doc: AutomationsDocumentOwned =
        serde_json::from_str(&raw).map_err(|err| SchedulerError::Codec {
            path,
            source: Box::new(err),
        })?;
    Ok(doc.automations)
}

pub(crate) fn save_automations_file(
    data_dir: &Path,
    entries: &[AutomationEntry],
) -> Result<(), SchedulerError> {
    // 写盘前先校验 data_dir 非软链并确保目录存在，防止目录尚不存在时绕过锚点软链校验
    if let Ok(meta) = fs::symlink_metadata(data_dir)
        && meta.file_type().is_symlink()
    {
        return Err(SchedulerError::Io {
            path: data_dir.to_path_buf(),
            source: io::Error::new(
                ErrorKind::PermissionDenied,
                "data_dir must not be a symlink",
            ),
        });
    }
    fs::create_dir_all(data_dir).map_err(|source| SchedulerError::Io {
        path: data_dir.to_path_buf(),
        source,
    })?;
    let path = checked_automations_path(data_dir)?;
    let parent = path.parent().unwrap_or(data_dir);

    let json = serde_json::to_string_pretty(&AutomationsDocumentRef {
        automations: entries,
    })
    .map_err(|err| SchedulerError::Codec {
        path: path.clone(),
        source: Box::new(err),
    })?;

    let mut temp = NamedTempFile::new_in(parent).map_err(|source| SchedulerError::Io {
        path: parent.to_path_buf(),
        source,
    })?;
    temp.write_all(json.as_bytes())
        .map_err(|source| SchedulerError::Io {
            path: path.clone(),
            source,
        })?;
    temp.as_file()
        .sync_all()
        .map_err(|source| SchedulerError::Io {
            path: path.clone(),
            source,
        })?;
    temp.persist(&path).map_err(|err| SchedulerError::Io {
        path,
        source: err.error,
    })?;
    Ok(())
}

/// 校验 `automations.json` 路径绝不通过软链逃出规范化的 `data_dir` 锚点。
fn checked_automations_path(data_dir: &Path) -> Result<PathBuf, SchedulerError> {
    let anchor = fs::canonicalize(data_dir).map_err(|source| SchedulerError::Io {
        path: data_dir.to_path_buf(),
        source,
    })?;
    let target = anchor.join(AUTOMATIONS_FILE);
    match fs::symlink_metadata(&target) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(SchedulerError::Io {
                    path: target,
                    source: io::Error::new(
                        ErrorKind::PermissionDenied,
                        "automations.json must not be a symlink",
                    ),
                });
            }
            let canon = fs::canonicalize(&target).map_err(|source| SchedulerError::Io {
                path: target.clone(),
                source,
            })?;
            if !canon.starts_with(&anchor) {
                return Err(SchedulerError::Io {
                    path: target,
                    source: io::Error::new(
                        ErrorKind::PermissionDenied,
                        "automations.json escapes data_dir anchor",
                    ),
                });
            }
            Ok(canon)
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(target),
        Err(source) => Err(SchedulerError::Io {
            path: target,
            source,
        }),
    }
}
