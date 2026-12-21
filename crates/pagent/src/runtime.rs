//! 装配业务服务，让嵌入方按用途借用会话中心、只读历史与其他服务。

use std::sync::Arc;

use agent::{PromptContributor, SessionHub, TurnDeps, TurnDepsInit};
use checkpoint::CheckpointStore;
use hook::{HookError, HookRunner};
use llm::{HttpModelClient, LlmError, ModelCatalog, ModelClient, ModelSelectionError};
use mcp::McpManager;
use scheduler::{SchedulerError, SchedulerManager};
use session::{SessionLocator, SessionReader, SessionStore};
use skill::SkillRegistry;
use thiserror::Error;
use transcription::TranscriptionService;

use crate::{
    checkpoints::{CheckpointLifecycleHook, Checkpoints},
    config::{AppConfig, DataDir, read_env_value},
    tools::assemble_tools,
};

/// 运行时装配失败原因，区分宿主配置错误与内置模型目录错误。
#[derive(Debug, Error)]
pub enum RuntimeAssemblyError {
    /// 内置模型清单解析失败。
    #[error("failed to load builtin model catalog: {source}")]
    Catalog {
        /// 底层目录解析错误。
        #[source]
        source: LlmError,
    },
    /// `hooks.yaml` 配置文件加载或校验失败。
    #[error("failed to load hooks configuration: {source}")]
    Hooks {
        /// 底层配置或规则校验错误。
        #[source]
        source: HookError,
    },
    /// `automations.json` 定时任务加载失败。
    #[error("failed to load scheduler automations: {source}")]
    Scheduler {
        /// 底层调度器加载错误。
        #[source]
        source: SchedulerError,
    },
    /// 未配置任何默认模型。
    #[error("no default model configured in catalog or config.yaml")]
    MissingDefaultModel,
    /// `config.yaml` 中配置的默认模型或压缩模型不在内置目录中。
    #[error("invalid configured {field} in config.yaml: {source}")]
    InvalidConfiguredModel {
        /// `config.yaml` 配置字段名（`defaultModel` 或 `compactionModel`）。
        field: &'static str,
        /// 配置中的模型在目录中查找失败。
        #[source]
        source: LlmError,
    },
}

impl RuntimeAssemblyError {
    /// 返回进程退出码，配置错误为 `78`，内置模型目录错误为 `1`。
    #[must_use]
    pub const fn exit_code(&self) -> u8 {
        match self {
            Self::Hooks { .. }
            | Self::Scheduler { .. }
            | Self::MissingDefaultModel
            | Self::InvalidConfiguredModel { .. } => 78,
            Self::Catalog { .. } => 1,
        }
    }
}

/// 持有一组可复用的服务。克隆句柄会共享会话中心、工具和连接池。
///
/// 在关闭共享服务前，先停止其他调用方提交新任务。等待 `hub().shutdown_all()`
/// 释放会话资源，再等待 `mcp().shutdown_all()` 关闭 MCP 连接。
#[derive(Clone)]
pub struct AssembledRuntime {
    data_dir: DataDir,
    sessions: SessionReader,
    hub: SessionHub,
    checkpoints: CheckpointStore,
    catalog: Arc<ModelCatalog>,
    skills: Arc<SkillRegistry>,
    mcp: Arc<McpManager>,
    scheduler: Arc<SchedulerManager>,
    transcription: TranscriptionService,
    default_model: String,
}

impl AssembledRuntime {
    /// 返回装配本运行时所绑定的全局数据目录。
    #[must_use]
    pub const fn data_dir(&self) -> &DataDir {
        &self.data_dir
    }

    /// 创建或修改会话、提交消息和订阅事件。只查询历史时可用 [`Self::sessions`]。
    #[must_use]
    pub const fn hub(&self) -> &SessionHub {
        &self.hub
    }

    /// 返回只读内置模型目录。
    #[must_use]
    pub fn catalog(&self) -> &ModelCatalog {
        &self.catalog
    }

    /// 返回技能包发现与读取注册表。
    #[must_use]
    pub fn skills(&self) -> &SkillRegistry {
        &self.skills
    }

    /// 返回 MCP 单飞连接池与配置管理器。
    #[must_use]
    pub fn mcp(&self) -> &McpManager {
        &self.mcp
    }

    /// 返回 5 段 Cron 定时任务调度管理器。
    #[must_use]
    pub fn scheduler(&self) -> &SchedulerManager {
        &self.scheduler
    }

    /// 返回多供应商语音转写服务。
    #[must_use]
    pub const fn transcription(&self) -> &TranscriptionService {
        &self.transcription
    }

    /// 返回当前生效的默认模型 ID。
    #[must_use]
    pub fn default_model(&self) -> &str {
        &self.default_model
    }

    /// 读取工作区会话列表、回滚后仍然可见的历史和媒体。
    ///
    /// 查询会同步读取磁盘。异步调用方可单独克隆读句柄并将其交给阻塞线程。
    #[must_use]
    pub const fn sessions(&self) -> &SessionReader {
        &self.sessions
    }

    /// 将快照查询和恢复绑定到目标会话。取得句柄时不会读写文件。
    #[must_use]
    pub fn checkpoints<'a>(&'a self, locator: &'a SessionLocator) -> Checkpoints<'a> {
        Checkpoints::new(&self.checkpoints, &self.hub, locator)
    }
}

/// 校验配置中的模型并装配运行时，同步读取钩子和自动化任务。
///
/// 装配失败时可通过 [`RuntimeAssemblyError`] 区分模型目录和各项配置错误。
/// 推理和语音转写在请求时获取各自的凭据。此函数不会开启 HTTP 监听或定时巡检。
pub fn assemble_runtime(app_config: &AppConfig) -> Result<AssembledRuntime, RuntimeAssemblyError> {
    let catalog = load_model_catalog()?;
    let model_client = Arc::new(HttpModelClient::new(Arc::clone(&catalog), read_env_value));
    assemble_runtime_inner(app_config, catalog, model_client)
}

#[cfg(test)]
pub(crate) fn assemble_runtime_with_model(
    app_config: &AppConfig,
    model_client: Arc<dyn ModelClient>,
) -> Result<AssembledRuntime, RuntimeAssemblyError> {
    assemble_runtime_inner(app_config, load_model_catalog()?, model_client)
}

fn load_model_catalog() -> Result<Arc<ModelCatalog>, RuntimeAssemblyError> {
    ModelCatalog::load_builtin()
        .map(Arc::new)
        .map_err(|source| RuntimeAssemblyError::Catalog { source })
}

fn assemble_runtime_inner(
    app_config: &AppConfig,
    catalog: Arc<ModelCatalog>,
    model_client: Arc<dyn ModelClient>,
) -> Result<AssembledRuntime, RuntimeAssemblyError> {
    let data_dir = app_config.data_dir().root();
    let hooks = HookRunner::load_from_data_dir(data_dir)
        .map_err(|source| RuntimeAssemblyError::Hooks { source })?;
    let store = SessionStore::new(data_dir);
    let checkpoints = CheckpointStore::new(store.clone());
    let skills = Arc::new(SkillRegistry::new(data_dir));
    let mcp = Arc::new(McpManager::new(data_dir));

    let prompt_skills = Arc::clone(&skills);
    let prompt_mcp = Arc::clone(&mcp);
    let prompt_contributors: Vec<PromptContributor> = vec![
        Box::new(move |cwd| prompt_skills.format_prompt_catalog(cwd)),
        Box::new(move |cwd| prompt_mcp.format_prompt_summary(cwd)),
    ];
    let selection = select_configured_models(&catalog, app_config)?;
    let sessions = store.reader().clone();
    let lifecycle = Arc::new(CheckpointLifecycleHook(checkpoints.clone()));
    let hub = SessionHub::new_cyclic(store.clone(), Some(lifecycle), |weak_hub| {
        let tools = assemble_tools(
            data_dir,
            app_config.web(),
            weak_hub,
            sessions.clone(),
            Arc::clone(&skills),
            Arc::clone(&mcp),
        );
        TurnDeps::new(TurnDepsInit {
            model_client,
            catalog: Arc::clone(&catalog),
            store,
            compaction_model: selection.compaction_model,
            tools,
            hooks,
            max_stop_continuations: app_config.max_stop_continuations(),
            prompt_contributors,
        })
    });

    let scheduler = Arc::new(
        SchedulerManager::new(data_dir, hub.clone(), selection.default_model.clone())
            .map_err(|source| RuntimeAssemblyError::Scheduler { source })?,
    );

    Ok(AssembledRuntime {
        data_dir: app_config.data_dir().clone(),
        sessions,
        hub,
        checkpoints,
        catalog,
        skills,
        mcp,
        scheduler,
        transcription: TranscriptionService::new(
            app_config.transcription().clone(),
            read_env_value,
        ),
        default_model: selection.default_model,
    })
}

fn select_configured_models(
    catalog: &ModelCatalog,
    app_config: &AppConfig,
) -> Result<llm::ModelSelection, RuntimeAssemblyError> {
    catalog
        .select_models(app_config.default_model(), app_config.compaction_model())
        .map_err(|err| match err {
            ModelSelectionError::EmptyCatalog => RuntimeAssemblyError::MissingDefaultModel,
            ModelSelectionError::DefaultModel(source) => {
                RuntimeAssemblyError::InvalidConfiguredModel {
                    field: "defaultModel",
                    source,
                }
            }
            ModelSelectionError::CompactionModel(source) => {
                RuntimeAssemblyError::InvalidConfiguredModel {
                    field: "compactionModel",
                    source,
                }
            }
        })
}
