//! 顶层宿主环境与 `<data_dir>/config.yaml` 启动配置边界（全仓唯一读取 `std::env::var*` 的模块）。

mod data_dir;
mod error;

#[cfg(test)]
mod tests;

use std::{env, ffi::OsStr, fs, io, path::Path};

pub use data_dir::DataDir;
pub use error::ConfigError;
use serde::Deserialize;
use tools_web::WebConfig;
use transcription::TranscriptionConfig;

const PAGENT_HOME_ENV: &str = "PAGENT_HOME";
const PAGENT_LOG_ENV: &str = "PAGENT_LOG";

/// 日志过滤配置来源（闭合枚举，避免调用方直接读取 `std::env`）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogFilterConfig {
    /// 未显式配置，使用默认级别。
    Default,
    /// 来自环境变量或 `config.yaml` 的有效 UTF-8 过滤串。
    Configured(String),
    /// 日志过滤环境变量含非法非 UTF-8 字节，需告警并降级默认级别。
    InvalidEnvUtf8,
}

/// 已完成进程环境变量与 `config.yaml` 合并解析的应用配置快照。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppConfig {
    data_dir: DataDir,
    log_filter: LogFilterConfig,
    default_model: Option<String>,
    compaction_model: Option<String>,
    max_stop_continuations: usize,
    transcription: TranscriptionConfig,
    web: WebConfig,
}

impl AppConfig {
    /// 返回全局数据目录。
    #[must_use]
    pub const fn data_dir(&self) -> &DataDir {
        &self.data_dir
    }

    /// 返回日志过滤配置。
    #[must_use]
    pub const fn log_filter(&self) -> &LogFilterConfig {
        &self.log_filter
    }

    /// 返回可选的默认模型 ID（来自 `config.yaml`）。
    #[must_use]
    pub fn default_model(&self) -> Option<&str> {
        self.default_model.as_deref()
    }

    /// 返回可选的专用压缩模型 ID（来自 `config.yaml`）。
    #[must_use]
    pub fn compaction_model(&self) -> Option<&str> {
        self.compaction_model.as_deref()
    }

    /// 每个回合允许采纳的停止钩子续跑次数。
    pub(crate) const fn max_stop_continuations(&self) -> usize {
        self.max_stop_continuations
    }

    /// 借用已由转写模块解析的服务配置。
    pub(crate) const fn transcription(&self) -> &TranscriptionConfig {
        &self.transcription
    }

    /// 借用网络工具已解析的搜索配置。
    pub(crate) const fn web(&self) -> &WebConfig {
        &self.web
    }
}

#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct RawConfigFile {
    log_level: Option<String>,
    default_model: Option<String>,
    compaction_model: Option<String>,
    max_stop_continuations: usize,
    transcription: TranscriptionConfig,
    web: WebConfig,
}

impl Default for RawConfigFile {
    fn default() -> Self {
        Self {
            log_level: None,
            default_model: None,
            compaction_model: None,
            max_stop_continuations: 2,
            transcription: TranscriptionConfig::default(),
            web: WebConfig::default(),
        }
    }
}

/// 从数据目录中的 `config.yaml` 加载配置。
///
/// 传 `None` 时优先使用 `PAGENT_HOME`，缺省时使用系统主目录下的 `.pagent`。
/// 非空 `PAGENT_LOG` 优先于配置文件中的 `logLevel`。
///
/// 传 `Some(path)` 时按原路径读取，跳过上述两个变量。空路径或纯空白路径返回
/// [`ConfigError::HomeUnavailable`]。两种方式都允许配置文件缺失，此时使用默认值。
/// 此选择不影响推理或转写请求按需读取凭据。
#[expect(
    clippy::disallowed_methods,
    reason = "crates/pagent/src/config.rs 是全仓唯一允许读取进程环境变量的宿主配置边界"
)]
pub fn load_app_config(data_dir: Option<&Path>) -> Result<AppConfig, ConfigError> {
    if let Some(path) = data_dir {
        return load_config(DataDir::explicit(path)?, None);
    }
    let dir = DataDir::discover(env::var_os(PAGENT_HOME_ENV).as_deref())?;
    load_config(dir, env::var_os(PAGENT_LOG_ENV).as_deref())
}

/// 按单个环境变量名读取非空有效 UTF-8 值（未设置、非 Unicode 或仅含空白均返回 `None`；仅限包内组合根向各能力模块提供单名凭据查询）。
#[expect(
    clippy::disallowed_methods,
    reason = "crates/pagent/src/config.rs 是全仓唯一允许读取进程环境变量的宿主配置边界"
)]
#[must_use]
pub(crate) fn read_env_value(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .and_then(|raw| normalize_optional_string(Some(raw)))
}

fn load_config(data_dir: DataDir, pagent_log: Option<&OsStr>) -> Result<AppConfig, ConfigError> {
    let file_cfg = read_optional_config_file(&data_dir.config_yaml_path())?;
    let log_filter = resolve_log_filter(pagent_log, file_cfg.log_level);

    Ok(AppConfig {
        data_dir,
        log_filter,
        default_model: normalize_optional_string(file_cfg.default_model),
        compaction_model: normalize_optional_string(file_cfg.compaction_model),
        max_stop_continuations: file_cfg.max_stop_continuations,
        transcription: file_cfg.transcription,
        web: file_cfg.web,
    })
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    let text = value?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        None
    } else if trimmed.len() == text.len() {
        Some(text)
    } else {
        Some(trimmed.to_owned())
    }
}

fn read_optional_config_file(path: &Path) -> Result<RawConfigFile, ConfigError> {
    let raw = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(RawConfigFile::default()),
        Err(source) => {
            return Err(ConfigError::ReadFailed {
                path: path.to_path_buf(),
                source,
            });
        }
    };

    if raw.trim().is_empty() {
        return Ok(RawConfigFile::default());
    }

    yaml_serde::from_str::<Option<RawConfigFile>>(&raw)
        .map(Option::unwrap_or_default)
        .map_err(|source| ConfigError::InvalidYaml {
            path: path.to_path_buf(),
            source: Box::new(source),
        })
}

fn resolve_log_filter(env_raw: Option<&OsStr>, file_level: Option<String>) -> LogFilterConfig {
    if let Some(raw) = env_raw {
        return match raw.to_str() {
            Some(text) => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    from_file_level(file_level)
                } else {
                    LogFilterConfig::Configured(trimmed.to_owned())
                }
            }
            None => LogFilterConfig::InvalidEnvUtf8,
        };
    }

    from_file_level(file_level)
}

fn from_file_level(file_level: Option<String>) -> LogFilterConfig {
    match normalize_optional_string(file_level) {
        Some(text) => LogFilterConfig::Configured(text),
        None => LogFilterConfig::Default,
    }
}
