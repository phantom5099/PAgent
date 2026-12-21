//! 数据目录的自动发现与 SDK 显式路径解析。

use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
    sync::Arc,
};

use super::ConfigError;

const DEFAULT_DIR_NAME: &str = ".pagent";

/// 已解析的全局数据根目录（内部采用 `Arc<Path>`，仅可经校验边界构造）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataDir(Arc<Path>);

impl DataDir {
    /// 返回只读根目录路径引用。
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.0
    }

    pub(super) fn config_yaml_path(&self) -> PathBuf {
        self.0.join("config.yaml")
    }

    pub(super) fn discover(pagent_home: Option<&OsStr>) -> Result<Self, ConfigError> {
        if let Some(path) = pagent_home.and_then(non_empty_path) {
            return Ok(Self(Arc::from(path)));
        }

        let home = std::env::home_dir()
            .filter(|home| !home.as_os_str().is_empty())
            .ok_or(ConfigError::HomeUnavailable)?;
        Ok(Self(Arc::from(home.join(DEFAULT_DIR_NAME))))
    }

    pub(super) fn explicit(path: &Path) -> Result<Self, ConfigError> {
        // SDK 传入的是实际路径，首尾空白可能属于目录名。
        non_empty_path(path.as_os_str()).ok_or(ConfigError::HomeUnavailable)?;
        Ok(Self(Arc::from(path)))
    }
}

fn non_empty_path(raw: &OsStr) -> Option<&Path> {
    let path = raw.to_str().map_or(raw, |text| OsStr::new(text.trim()));
    (!path.is_empty()).then(|| Path::new(path))
}
