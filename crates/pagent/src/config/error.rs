//! 宿主启动配置解析与装载错误类型（保留底层错误链，不向公开 API 泄漏第三方库错误类型）。

use std::{error::Error, io, path::PathBuf};

use thiserror::Error;

/// 运行时配置装载失败原因。
#[derive(Debug, Error)]
pub enum ConfigError {
    /// 无有效 `PAGENT_HOME` 且系统无法提供主目录，或 SDK 指定了空白路径。
    #[error("unable to determine the PAgent data directory")]
    HomeUnavailable,
    /// 读取 `config.yaml` 发生 I/O 错误（文件不存在不视为错误）。
    #[error("failed to read configuration file '{}': {source}", path.display())]
    ReadFailed {
        /// 目标配置文件路径。
        path: PathBuf,
        /// 底层文件系统错误。
        #[source]
        source: io::Error,
    },
    /// `config.yaml` 语法错误或字段类型不合法。
    #[error("invalid YAML in configuration file '{}': {source}", path.display())]
    InvalidYaml {
        /// 目标配置文件路径。
        path: PathBuf,
        /// 擦除具体解析器类型的底层错误链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}
