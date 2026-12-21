//! 约定会话如何向回合交付输入、确认写入、处理审批和决定何时收尾。

use std::{future::Future, sync::Arc};

use approval::{ApprovalOutcome, ExecutionGrant};
use context::{CompactionTrigger, ContextWindow};
use hook::{HookRunner, StopDecision};
use llm::{ModelCatalog, ModelClient};
use session::{SessionLocator, SessionStore, StoredPart, StoredToolCall, TranscriptRecord, TurnId};
use tool::ToolRegistry;

use crate::{
    error::{PortError, TurnLoopError, map_llm_error},
    event::TurnEvent,
    prompt::PromptContributor,
};

/// 单步开始前由 `SessionActor` 落盘后交付给回合子任务的输入批次。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TurnInputs {
    /// 已保存的追加输入、来信或脚本反馈。按交付顺序并入窗口一次，避免重复投影。
    pub absorbed_records: Vec<TranscriptRecord>,
    /// 本步是否收到用户手动压缩命令。
    pub force_compact: bool,
    /// 本步若模型直接返回空响应且无工具调用，是否视为合法收尾（如上一步已通过跨会话通道向父级汇报）。
    pub allow_empty_reply: bool,
}

impl TurnInputs {
    pub(crate) fn apply(self, window: &mut ContextWindow) -> CompactionTrigger {
        for record in self.absorbed_records {
            window.absorb(record);
        }
        if self.force_compact {
            CompactionTrigger::Forced
        } else {
            CompactionTrigger::Auto
        }
    }
}

/// 会话所有者对本次回合收尾请求的原子裁决。
#[derive(Debug, PartialEq, Eq)]
pub enum FinishDecision {
    /// 已落盘的新输入或续跑反馈，吸收后继续下一推理步。
    Continue(TurnInputs),
    /// 压缩后交回同一次脚本检查的结果，重新核对待处理输入。
    CompactOnly(StopDecision),
    /// 续跑次数已用完，拒绝本次脚本反馈并关闭回合入口。
    StopLimitExceeded,
    /// 队列为空，允许立即结束回合。
    Finish,
}

/// 会话向单回合任务提供的读写和控制接口。写入确认与结束裁决由会话串行处理，
/// 同一批工具则可以并发请求审批。
pub trait TurnPort: Send + Sync {
    /// 请求顺序落盘，并交回本次提交前已写入的权限变更。
    fn append(
        &mut self,
        record: TranscriptRecord,
    ) -> impl Future<Output = Result<Vec<TranscriptRecord>, PortError>> + Send;

    /// 按真实提交顺序同步回合窗口，避免推理或执行期间切换的权限在重载时换位。
    fn commit(
        &mut self,
        window: &mut ContextWindow,
        record: TranscriptRecord,
    ) -> impl Future<Output = Result<(), PortError>> + Send {
        async move {
            for prior in self.append(record.clone()).await? {
                window.absorb(prior);
            }
            window.absorb(record);
            Ok(())
        }
    }

    /// 取出投影完成前已落盘但尚未交给回合的权限变化。
    fn take_permission_changes(
        &mut self,
    ) -> impl Future<Output = Result<Vec<TranscriptRecord>, PortError>> + Send;

    /// 向 actor 发送回合内增量或相位事件，由 actor 统一排序扇出。
    fn emit(&mut self, event: TurnEvent) -> impl Future<Output = ()> + Send;

    /// 在步首或收尾前取走已确认的输入和手动压缩标记。无法保存收件边界时返回 [`PortError`]。
    fn take_inputs(&mut self) -> impl Future<Output = Result<TurnInputs, PortError>> + Send;

    /// 由会话所有者原子裁决收尾。检查期间到达的真实输入优先于脚本的续跑反馈。
    fn request_finish(
        &mut self,
        decision: StopDecision,
    ) -> impl Future<Output = Result<FinishDecision, PortError>> + Send;

    /// 为当前工具阶段申请一次批准。没有在线交互订阅者时返回 [`ApprovalOutcome::Unavailable`]。
    fn request_approval(
        &self,
        call: &StoredToolCall,
    ) -> impl Future<Output = ApprovalOutcome> + Send;

    /// 为下一波工具或钩子读取同一份执行授权快照。
    fn execution_policy(&self, cwd: &std::path::Path) -> ExecutionGrant;
}

/// 启动单个回合所需的快照参数（模型与规则在回合开场冻结）。
#[derive(Clone, Debug)]
pub struct TurnInput {
    /// 当前会话磁盘定位器（携带工作区路径与会话 ID）。
    pub locator: SessionLocator,
    /// 本回合编号。
    pub turn_id: TurnId,
    /// 回合开局快照的模型 ID（回合中改模型不影响本回合）。
    pub model_id: String,
}

/// 单回合执行终态（所有路径均把 `ContextWindow` 按值归还给 `SessionActor`）。
#[derive(Debug)]
pub enum TurnOutcome {
    /// 正常完成回合。
    Completed {
        /// 归还的上下文窗口。
        window: ContextWindow,
        /// 仅最后一步的助手收尾文本（不拼接前序步骤，供子会话结算通知使用）。
        final_text: String,
    },
    /// 收到取消令牌中止。
    Interrupted {
        /// 归还的上下文窗口。
        window: ContextWindow,
    },
    /// 发生不可恢复错误。
    Failed {
        /// 归还的上下文窗口。
        window: ContextWindow,
        /// 失败原因。
        error: TurnLoopError,
    },
}

/// 构造 [`TurnDeps`] 的聚合入参（由顶层组合根 `pagent` 装配）。
pub struct TurnDepsInit {
    /// 模型推理客户端。
    pub model_client: Arc<dyn ModelClient>,
    /// 模型清单目录。
    pub catalog: Arc<ModelCatalog>,
    /// 会话持久化存储句柄。
    pub store: SessionStore,
    /// 可选二级摘要压缩专用模型 ID。
    pub compaction_model: Option<String>,
    /// 所有会话共用的工具注册表。
    pub tools: ToolRegistry,
    /// 生命周期钩子运行器。
    pub hooks: HookRunner,
    /// 每回合允许采纳的停止钩子续跑次数。
    pub max_stop_continuations: usize,
    /// 回合开局随项目规则一同冻结的附加提示词段落来源。
    pub prompt_contributors: Vec<PromptContributor>,
}

/// 由组合根 `pagent` 装配回合依赖，共享工具注册表与钩子运行器。
#[derive(Clone)]
pub struct TurnDeps {
    model_client: Arc<dyn ModelClient>,
    catalog: Arc<ModelCatalog>,
    store: SessionStore,
    compaction_model: Option<String>,
    tools: ToolRegistry,
    hooks: HookRunner,
    max_stop_continuations: usize,
    prompt_contributors: Arc<[PromptContributor]>,
}

impl TurnDeps {
    /// 构造不透明回合依赖集合。
    #[must_use]
    pub fn new(init: TurnDepsInit) -> Self {
        Self {
            model_client: init.model_client,
            catalog: init.catalog,
            store: init.store,
            compaction_model: init.compaction_model,
            tools: init.tools,
            hooks: init.hooks,
            max_stop_continuations: init.max_stop_continuations,
            prompt_contributors: Arc::from(init.prompt_contributors),
        }
    }

    /// 在该会话的回合任务退出后回收工具资源。清理可能阻塞，应从阻塞线程调用。
    pub fn close_session(&self, session_id: &str) {
        self.tools.close_session(session_id);
    }

    pub(crate) const fn tools(&self) -> &ToolRegistry {
        &self.tools
    }

    pub(crate) fn model_client(&self) -> &dyn ModelClient {
        self.model_client.as_ref()
    }

    pub(crate) fn catalog(&self) -> &ModelCatalog {
        self.catalog.as_ref()
    }

    pub(crate) fn store(&self) -> &SessionStore {
        &self.store
    }

    pub(crate) fn compaction_model(&self) -> Option<&str> {
        self.compaction_model.as_deref()
    }

    /// 会话与回合使用同一份启动时加载的钩子规则。
    #[must_use]
    pub const fn hooks(&self) -> &HookRunner {
        &self.hooks
    }

    /// 会话所有者在每回合开始时独立分配停止钩子的续跑次数。
    #[must_use]
    pub const fn max_stop_continuations(&self) -> usize {
        self.max_stop_continuations
    }

    pub(crate) fn prompt_contributors_arc(&self) -> Arc<[PromptContributor]> {
        Arc::clone(&self.prompt_contributors)
    }
}

/// 校验目录中存在该模型，并检查所有媒体类型。只使用已保存的媒体信息，不读取媒体文件。
pub fn validate_model_and_media(
    deps: &TurnDeps,
    model_id: &str,
    parts: &[StoredPart],
) -> Result<(), TurnLoopError> {
    let model = deps
        .catalog
        .resolve_model(model_id)
        .map_err(map_llm_error)?;
    for part in parts {
        match part {
            StoredPart::Text { .. } => {}
            StoredPart::Media(media) => {
                model
                    .assert_media_allowed(&media.mime_type)
                    .map_err(map_llm_error)?;
            }
        }
    }
    Ok(())
}

/// 按完整模型 ID 校验目录条目。此操作不会查询凭据或发起推理请求。
pub fn validate_model(deps: &TurnDeps, model_id: &str) -> Result<(), TurnLoopError> {
    let _model = deps
        .catalog
        .resolve_model(model_id)
        .map_err(map_llm_error)?;
    Ok(())
}
