//! `<data_dir>/mcp.json` 与 `<cwd>/.pagent/mcp.json` 零克隆序列化原子持久化与作用域合并读写。

use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use sandbox::canonicalize_for_write;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::{
    error::McpError,
    types::{
        McpScope, McpServerConfig, McpServerConfigInit, McpServerName, McpSource, McpTransport,
        McpUrl,
    },
};

const PROJECT_DIR_NAME: &str = ".pagent";
const MCP_CONFIG_FILE: &str = "mcp.json";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawMcpFile {
    #[serde(default)]
    servers: Vec<RawMcpServer>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawMcpServer {
    name: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    concurrency: Option<usize>,
    #[serde(default = "default_true")]
    auto_reconnect: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RawMcpFileRef<'a> {
    servers: Vec<RawMcpServerRef<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RawMcpServerRef<'a> {
    name: &'a str,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<&'a str>,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    args: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    env: Option<&'a BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<&'a BTreeMap<String, String>>,
    concurrency: usize,
    auto_reconnect: bool,
}

const fn default_true() -> bool {
    true
}

impl TryFrom<RawMcpServer> for McpServerConfig {
    type Error = McpError;

    fn try_from(raw: RawMcpServer) -> Result<Self, Self::Error> {
        let name = McpServerName::parse(&raw.name)?;
        let transport = match (raw.command, raw.url) {
            (Some(command), None) => McpTransport::Stdio {
                command,
                args: raw.args,
                env: raw.env,
            },
            (None, Some(url)) => McpTransport::Http {
                url: McpUrl::parse(&url)?,
                headers: raw.headers,
            },
            (Some(_), Some(_)) => {
                return Err(McpError::InvalidConfig {
                    reason: format!(
                        "MCP server '{name}' must specify either command or url, not both"
                    ),
                });
            }
            (None, None) => {
                return Err(McpError::InvalidConfig {
                    reason: format!("MCP server '{name}' must specify command or url"),
                });
            }
        };
        Self::new(McpServerConfigInit {
            name,
            enabled: raw.enabled,
            transport,
            concurrency: raw.concurrency,
            auto_reconnect: raw.auto_reconnect,
        })
    }
}

pub(crate) struct ResolvedServerRow {
    pub(crate) config: McpServerConfig,
    pub(crate) source: McpSource,
    pub(crate) has_project_override: bool,
}

/// 专注全局与项目级 `mcp.json` 同步读写的存储组件（并发互斥与连接槽位提交统一由调用方 `McpManager` 协调）。
#[derive(Clone)]
pub(crate) struct McpConfigStore {
    data_dir: Arc<Path>,
}

impl McpConfigStore {
    pub(crate) fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: Arc::from(data_dir.into()),
        }
    }

    pub(crate) fn resolve_effective_servers(
        &self,
        scope: &McpScope,
    ) -> Result<Vec<ResolvedServerRow>, McpError> {
        let global = self.load_global()?;
        let mut merged: BTreeMap<McpServerName, ResolvedServerRow> = BTreeMap::new();
        for cfg in global {
            merged.insert(
                cfg.name().clone(),
                ResolvedServerRow {
                    config: cfg,
                    source: McpSource::Global,
                    has_project_override: false,
                },
            );
        }
        match scope {
            McpScope::Global => {}
            McpScope::Workspace(cwd) => {
                let project = self.load_project(cwd)?;
                for cfg in project {
                    let had_global = merged.contains_key(cfg.name());
                    merged.insert(
                        cfg.name().clone(),
                        ResolvedServerRow {
                            config: cfg,
                            source: McpSource::Project,
                            has_project_override: had_global,
                        },
                    );
                }
            }
        }
        Ok(merged.into_values().collect())
    }

    pub(crate) fn resolve_workspace_server(
        &self,
        cwd: &Path,
        name: &McpServerName,
    ) -> Result<(McpServerConfig, McpSource), McpError> {
        let project = self.load_project(cwd)?;
        if let Some(cfg) = project.into_iter().find(|c| c.name() == name) {
            return Ok((cfg, McpSource::Project));
        }
        let global = self.load_global()?;
        global
            .into_iter()
            .find(|c| c.name() == name)
            .map(|cfg| (cfg, McpSource::Global))
            .ok_or_else(|| McpError::NotFound {
                name: name.as_str().to_owned(),
            })
    }

    pub(crate) fn create_server(
        &self,
        scope: &McpScope,
        server: McpServerConfig,
    ) -> Result<(), McpError> {
        self.edit_scope(scope, |list| {
            if list.iter().any(|s| s.name() == server.name()) {
                return Err(McpError::AlreadyExists {
                    name: server.name().as_str().to_owned(),
                });
            }
            list.push(server);
            Ok(())
        })
    }

    pub(crate) fn update_server(
        &self,
        scope: &McpScope,
        target: &McpServerName,
        server: McpServerConfig,
    ) -> Result<(), McpError> {
        self.edit_scope(scope, |list| {
            let name_conflict =
                server.name() != target && list.iter().any(|s| s.name() == server.name());
            let Some(slot) = list.iter_mut().find(|s| s.name() == target) else {
                return Err(McpError::NotFound {
                    name: target.as_str().to_owned(),
                });
            };
            if name_conflict {
                return Err(McpError::AlreadyExists {
                    name: server.name().as_str().to_owned(),
                });
            }
            *slot = server;
            Ok(())
        })
    }

    pub(crate) fn delete_server(
        &self,
        scope: &McpScope,
        target: &McpServerName,
    ) -> Result<(), McpError> {
        self.edit_scope(scope, |list| {
            let prev_len = list.len();
            list.retain(|s| s.name() != target);
            if list.len() == prev_len {
                return Err(McpError::NotFound {
                    name: target.as_str().to_owned(),
                });
            }
            Ok(())
        })
    }

    /// 持久化启停状态并返回是否需要淘汰该作用域下的既有连接槽（禁用或由全局升级为项目级覆盖时返回 `true`）。
    pub(crate) fn set_server_enabled(
        &self,
        scope: &McpScope,
        target: &McpServerName,
        enabled: bool,
    ) -> Result<bool, McpError> {
        self.edit_scope(scope, |list| {
            if let Some(existing) = list.iter_mut().find(|s| s.name() == target) {
                existing.set_enabled(enabled);
                return Ok(!enabled);
            }
            if matches!(scope, McpScope::Workspace(_)) {
                let global = self.load_global()?;
                if let Some(mut inherited) = global.into_iter().find(|c| c.name() == target) {
                    inherited.set_enabled(enabled);
                    list.push(inherited);
                    return Ok(true);
                }
            }
            Err(McpError::NotFound {
                name: target.as_str().to_owned(),
            })
        })
    }

    fn load_global(&self) -> Result<Vec<McpServerConfig>, McpError> {
        load_scope_configs(&self.data_dir.join(MCP_CONFIG_FILE))
    }

    fn load_project(&self, cwd: &Path) -> Result<Vec<McpServerConfig>, McpError> {
        match self.project_file(cwd)? {
            Some(path) => load_scope_configs(&path),
            None => Ok(Vec::new()),
        }
    }

    fn edit_scope<T>(
        &self,
        scope: &McpScope,
        edit: impl FnOnce(&mut Vec<McpServerConfig>) -> Result<T, McpError>,
    ) -> Result<T, McpError> {
        let path = match scope {
            McpScope::Global => self.data_dir.join(MCP_CONFIG_FILE),
            McpScope::Workspace(cwd) => {
                self.project_file(cwd)?
                    .ok_or_else(|| McpError::InvalidConfig {
                        reason: "project MCP configuration overlaps the global configuration"
                            .to_owned(),
                    })?
            }
        };
        let mut configs = load_scope_configs(&path)?;
        let result = edit(&mut configs)?;
        save_scope_configs(&path, &configs)?;
        Ok(result)
    }

    // 与全局配置重合时没有独立的项目层，读取仍可继承全局，写入不能回落到全局。
    fn project_file(&self, cwd: &Path) -> Result<Option<PathBuf>, McpError> {
        let directory = cwd.join(PROJECT_DIR_NAME);
        let project = config_target(&directory)?;
        let global = config_target(&self.data_dir)?;
        let same = if cfg!(windows) {
            project.as_os_str().eq_ignore_ascii_case(global.as_os_str())
        } else {
            project == global
        };
        Ok((!same).then(|| directory.join(MCP_CONFIG_FILE)))
    }
}

fn config_target(directory: &Path) -> Result<PathBuf, McpError> {
    let resolve = |path: &Path| {
        canonicalize_for_write(path).map_err(|source| McpError::Io {
            context: "resolve mcp.json location",
            source: std::io::Error::other(source),
        })
    };
    // 先解析目录，保证 mcp.json 未创建时也能识别已有的 Windows 目录联接。
    // 文件本身是符号链接时才额外比较链接目标。
    let file = resolve(directory)?.join(MCP_CONFIG_FILE);
    if file.is_symlink() {
        resolve(&file)
    } else {
        Ok(file)
    }
}

fn load_scope_configs(path: &Path) -> Result<Vec<McpServerConfig>, McpError> {
    let raw = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(McpError::Io {
                context: "read mcp.json",
                source,
            });
        }
    };
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    // 反序列化错误可能带入请求头或环境变量的值，只报告文件位置。
    let parsed: RawMcpFile = serde_json::from_str(&raw).map_err(|err| McpError::InvalidConfig {
        reason: format!(
            "invalid mcp.json at line {}, column {}",
            err.line(),
            err.column()
        ),
    })?;
    let configs = parsed
        .servers
        .into_iter()
        .map(McpServerConfig::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    // 只借用本层解析后的名称判重，保留文件顺序和跨层覆盖。
    let mut names = HashSet::with_capacity(configs.len());
    for name in configs.iter().map(McpServerConfig::name) {
        if !names.insert(name) {
            return Err(McpError::InvalidConfig {
                reason: format!("duplicate MCP server name '{name}' in mcp.json"),
            });
        }
    }
    Ok(configs)
}

fn save_scope_configs(path: &Path, configs: &[McpServerConfig]) -> Result<(), McpError> {
    let raw = RawMcpFileRef {
        servers: configs.iter().map(to_raw_ref).collect(),
    };
    let bytes = serde_json::to_vec_pretty(&raw).map_err(|err| McpError::InvalidConfig {
        reason: format!("failed to serialize mcp.json: {err}"),
    })?;
    atomic_write_bytes(path, &bytes)
}

fn to_raw_ref(cfg: &McpServerConfig) -> RawMcpServerRef<'_> {
    match cfg.transport() {
        McpTransport::Stdio { command, args, env } => RawMcpServerRef {
            name: cfg.name().as_str(),
            enabled: cfg.enabled(),
            command: Some(command.as_str()),
            args: args.as_slice(),
            env: (!env.is_empty()).then_some(env),
            url: None,
            headers: None,
            concurrency: cfg.concurrency(),
            auto_reconnect: cfg.auto_reconnect(),
        },
        McpTransport::Http { url, headers } => RawMcpServerRef {
            name: cfg.name().as_str(),
            enabled: cfg.enabled(),
            command: None,
            args: &[],
            env: None,
            url: Some(url.as_str()),
            headers: (!headers.is_empty()).then_some(headers),
            concurrency: cfg.concurrency(),
            auto_reconnect: cfg.auto_reconnect(),
        },
    }
}

fn atomic_write_bytes(path: &Path, data: &[u8]) -> Result<(), McpError> {
    let parent = path.parent().ok_or_else(|| McpError::InvalidConfig {
        reason: format!("target path '{}' has no parent directory", path.display()),
    })?;
    fs::create_dir_all(parent).map_err(|source| McpError::Io {
        context: "create mcp config directory",
        source,
    })?;
    let mut tmp = NamedTempFile::new_in(parent).map_err(|source| McpError::Io {
        context: "create temp mcp.json",
        source,
    })?;
    tmp.write_all(data).map_err(|source| McpError::Io {
        context: "write temp mcp.json",
        source,
    })?;
    tmp.as_file().sync_all().map_err(|source| McpError::Io {
        context: "sync temp mcp.json",
        source,
    })?;
    tmp.persist(path).map_err(|err| McpError::Io {
        context: "persist mcp.json",
        source: err.error,
    })?;
    Ok(())
}
