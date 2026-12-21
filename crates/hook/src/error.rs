//! 钩子配置解析、文件装载与规则校验错误类型（擦除底层 YAML 解析器类型并保留 `#[source]` 链）。

use std::{error::Error, io, path::PathBuf};

use thiserror::Error;

/// 钩子配置加载或规则校验失败原因。
#[derive(Debug, Error)]
pub enum HookError {
    /// 钩子命令为空。
    #[error("hook command must be non-empty")]
    EmptyCommand,
    /// 读取 `hooks.yaml` 发生 I/O 故障（文件不存在不视为错误）。
    #[error("failed to read hooks configuration '{}': {source}", path.display())]
    ReadFailed {
        /// 目标配置文件路径。
        path: PathBuf,
        /// 底层文件系统错误。
        #[source]
        source: io::Error,
    },
    /// `hooks.yaml` 语法错误或字段类型不合法。
    #[error("invalid YAML in hooks configuration '{}': {source}", path.display())]
    InvalidYaml {
        /// 目标配置文件路径。
        path: PathBuf,
        /// 擦除具体解析器类型的底层错误链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}
