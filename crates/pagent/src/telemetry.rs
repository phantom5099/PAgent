//! 严格写向 `stderr` 的 JSON 结构化 `tracing` 订阅器初始化（不读取 `std::env`，由 `config` 注入配置）。

use std::{error::Error, io};

use thiserror::Error;
use tracing_subscriber::EnvFilter;

use crate::config::LogFilterConfig;

const DEFAULT_FILTER: &str = "info";

/// 全局日志订阅器初始化失败原因（保留底层错误链，不泄漏第三方错误类型）。
#[derive(Debug, Error)]
pub enum TelemetryError {
    /// 初始化全局 `tracing` 订阅器失败（常见原因：全局订阅器已初始化）。
    #[error("failed to initialize global tracing subscriber: {source}")]
    InitFailed {
        /// 擦除具体订阅器类型的底层错误链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FilterFallback {
    InvalidDirective(String),
    InvalidEnvUtf8,
}

/// 按 [`LogFilterConfig`] 初始化严格写向 `stderr` 的 JSON 结构化 `tracing` 订阅器。
pub fn init_stderr_telemetry(log_filter: &LogFilterConfig) -> Result<(), TelemetryError> {
    let (filter, fallback) = resolve_env_filter(log_filter);

    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_env_filter(filter)
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .try_init()
        .map_err(|source| TelemetryError::InitFailed { source })?;

    if let Some(reason) = fallback {
        match reason {
            FilterFallback::InvalidDirective(detail) => {
                tracing::warn!(
                    module = "pagent",
                    error = %detail,
                    fallback = DEFAULT_FILTER,
                    "invalid log filter directive; fell back to default"
                );
            }
            FilterFallback::InvalidEnvUtf8 => {
                tracing::warn!(
                    module = "pagent",
                    fallback = DEFAULT_FILTER,
                    "log filter environment variable contains non-UTF-8 bytes; fell back to default"
                );
            }
        }
    }

    Ok(())
}

pub(crate) fn resolve_env_filter(
    log_filter: &LogFilterConfig,
) -> (EnvFilter, Option<FilterFallback>) {
    match log_filter {
        LogFilterConfig::Default => (EnvFilter::new(DEFAULT_FILTER), None),
        LogFilterConfig::Configured(raw) => match EnvFilter::try_new(raw) {
            Ok(parsed) => (parsed, None),
            Err(err) => (
                EnvFilter::new(DEFAULT_FILTER),
                Some(FilterFallback::InvalidDirective(err.to_string())),
            ),
        },
        LogFilterConfig::InvalidEnvUtf8 => (
            EnvFilter::new(DEFAULT_FILTER),
            Some(FilterFallback::InvalidEnvUtf8),
        ),
    }
}
