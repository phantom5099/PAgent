//! 维护模型可见的历史，处理增量记录、预算判断以及压缩提交后的窗口更新。

mod compact;

use std::{
    collections::{HashMap, HashSet},
    future::Future,
};

use llm::{ModelClient, ModelMessage};
use session::{
    AssetId, PermissionMode, SessionError, SessionReader, TranscriptRecord, TurnId, WorkspacePath,
    resolve_effective_records,
};
use tokio::task;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    error::ContextError,
    host::{CompactionHost, CompactionTrigger, PersistOutcome},
    project::{
        LoadedMediaEntry, MICRO_COMPACT_MIN_CHARS, TurnRanges, collect_needed_assets,
        permission_message, project_records_slice,
    },
    tokens::{estimate_records_tokens, record_max_turn},
};

const MICRO_COMPACT_THRESHOLD_NUM: u64 = 25;
const SUMMARY_COMPACT_THRESHOLD_NUM: u64 = 85;
const THRESHOLD_DENOM: u64 = 100;
pub(super) const KEEP_RECENT_TURNS: u64 = 1;

/// 当前回合或压缩调用的上下文预算参数。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextBudget {
    /// 当前会话主模型 ID。
    pub model_id: String,
    /// 可选专用压缩模型 ID（为空时使用 `model_id`）。
    pub compaction_model_id: Option<String>,
    /// 当前模型的上下文窗口 token 上限。
    pub context_window: u64,
}

/// `ContextWindow::history` 的单步上下文投影请求参数。
pub struct HistoryRequest<'a> {
    /// 用于二级摘要压缩的模型客户端。
    pub model: &'a dyn ModelClient,
    /// 用于加载媒体字节的只读句柄。
    pub assets: &'a SessionReader,
    /// 当前会话工作区路径。
    pub cwd: &'a WorkspacePath,
    /// 上下文窗口与压缩模型预算。
    pub budget: &'a ContextBudget,
    /// 自动阈值触发或显式强制压缩。
    pub trigger: CompactionTrigger,
    /// 当前回合取消令牌。
    pub cancel: &'a CancellationToken,
}

/// 手动或自动压缩执行结果摘要。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionOutcome {
    /// 本次是否实际执行了微压缩或二级摘要压缩。
    pub did_compress: bool,
    /// 估算释放的 token 数量。
    pub released_tokens: u64,
    /// 压缩后的上下文 token 估算值。
    pub prompt_estimate: u64,
}

/// 上下文压缩产出的持久化记录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CompactionRecord {
    MicroCompact {
        uuid: String,
        start_turn_id: TurnId,
        end_turn_id: TurnId,
    },
    Summary {
        uuid: String,
        start_turn_id: TurnId,
        end_turn_id: TurnId,
        summary_text: String,
    },
    AdditionalContext {
        turn_id: TurnId,
        text: String,
    },
}

impl CompactionRecord {
    fn applies_to(&self, source: &ContextWindow, live: &ContextWindow) -> bool {
        match self {
            Self::MicroCompact {
                start_turn_id,
                end_turn_id,
                ..
            }
            | Self::Summary {
                start_turn_id,
                end_turn_id,
                ..
            } => {
                live.max_turn_id().is_some_and(|latest| {
                    latest.get().saturating_sub(KEEP_RECENT_TURNS) >= end_turn_id.get()
                }) && source
                    .records_in(*start_turn_id, *end_turn_id)
                    .eq(live.records_in(*start_turn_id, *end_turn_id))
            }
            // 附加信息针对摘要完成时的整个现场，追加新回合或回滚后均不可重放。
            Self::AdditionalContext { turn_id, .. } => {
                live.max_turn_id() == Some(*turn_id) && source.records == live.records
            }
        }
    }

    fn into_record(self) -> TranscriptRecord {
        match self {
            Self::MicroCompact {
                uuid,
                start_turn_id,
                end_turn_id,
            } => TranscriptRecord::Compact {
                uuid,
                start_turn_id,
                end_turn_id,
            },
            Self::Summary {
                uuid,
                start_turn_id,
                end_turn_id,
                summary_text,
            } => TranscriptRecord::Summary {
                uuid,
                start_turn_id,
                end_turn_id,
                summary_text,
            },
            Self::AdditionalContext { turn_id, text } => {
                TranscriptRecord::AdditionalContext { turn_id, text }
            }
        }
    }
}

/// 等待宿主确认写入的压缩记录。活跃回合直接提交，空闲压缩先核对最新转录。
#[derive(Debug)]
pub struct CompactionCommit(pub(crate) CompactionRecord);

/// 一份会话当前可见的上下文。窗口会应用已提交的摘要，不能用来替代完整转录。
#[derive(Debug, Default)]
pub struct ContextWindow {
    pub(super) records: Vec<TranscriptRecord>,
    pub(super) compacted: TurnRanges,
    pub(super) seen_uuids: HashSet<String>,
}

impl ContextWindow {
    /// 接管完整转录，按回滚、收件和压缩记录重建窗口。此方法不访问磁盘。
    #[must_use]
    pub fn from_records(records: Vec<TranscriptRecord>) -> Self {
        let mut window = Self::default();
        for record in resolve_effective_records(records) {
            window.absorb(record);
        }
        window
    }

    fn permission_mode(&self) -> Option<PermissionMode> {
        self.records.iter().rev().find_map(|record| {
            if let TranscriptRecord::SessionMeta(meta) = record {
                Some(meta.permission_mode)
            } else {
                None
            }
        })
    }

    /// 投影期间也可能切换权限。把新记录同时并入窗口和即将发出的模型请求。
    pub fn extend_permissions(
        &mut self,
        changes: Vec<TranscriptRecord>,
        messages: &mut Vec<ModelMessage>,
    ) {
        for record in changes {
            if let TranscriptRecord::SessionMeta(meta) = &record {
                let previous = self.permission_mode();
                if previous != Some(meta.permission_mode) {
                    messages.push(permission_message(previous, meta.permission_mode));
                    self.records.push(record);
                }
            }
        }
    }

    /// 按实际交付顺序吸收一条已保存的记录。元数据只保留有效的权限变化。
    ///
    /// 单条回滚或收件标记不会在这里重排历史。回滚后请用 [`Self::from_records`] 重建窗口。
    pub fn absorb(&mut self, record: TranscriptRecord) {
        match &record {
            TranscriptRecord::SessionMeta(meta) => {
                if self.permission_mode() != Some(meta.permission_mode) {
                    self.records.push(record);
                }
            }
            TranscriptRecord::Rollback { .. } | TranscriptRecord::InboxObserved { .. } => {}
            TranscriptRecord::Compact {
                start_turn_id,
                end_turn_id,
                ..
            } => {
                self.compacted.insert_range(*start_turn_id, *end_turn_id);
            }
            TranscriptRecord::Summary {
                uuid,
                start_turn_id,
                end_turn_id,
                ..
            } => {
                self.apply_summary_in_memory(uuid.clone(), *start_turn_id, *end_turn_id, record);
            }
            TranscriptRecord::AdditionalContext { .. }
            | TranscriptRecord::User { .. }
            | TranscriptRecord::Assistant { .. }
            | TranscriptRecord::ToolResult { .. }
            | TranscriptRecord::NewTask { .. }
            | TranscriptRecord::AgentMessage { .. }
            | TranscriptRecord::AgentSettlement { .. } => {
                self.records.push(record);
            }
        }
    }

    /// 由已持有会话写锁的调用方提交压缩记录。写入成功后，先吸收 `persist` 返回的在先记录，再吸收压缩记录。
    pub async fn commit_in_locked_turn<E, F, Fut>(
        &mut self,
        commit: CompactionCommit,
        persist: F,
    ) -> Result<PersistOutcome, E>
    where
        F: FnOnce(TranscriptRecord) -> Fut,
        Fut: Future<Output = Result<Vec<TranscriptRecord>, E>>,
    {
        let record = commit.0.into_record();
        for prior in persist(record.clone()).await? {
            self.absorb(prior);
        }
        self.absorb(record);
        Ok(PersistOutcome::Committed)
    }

    /// 在最新历史上核对并提交空闲压缩。调用方须从读取 `disk_records` 到本方法返回持续持有会话写锁。
    ///
    /// 源记录已变化时跳过 `persist`，返回 [`PersistOutcome::SkippedStale`]。
    /// 过期或写入失败时也会返回从磁盘记录重建的窗口，调用方应接收它。
    pub fn commit_reconciled_with_disk<E>(
        &self,
        commit: CompactionCommit,
        disk_records: Vec<TranscriptRecord>,
        persist: impl FnOnce(&TranscriptRecord) -> Result<(), E>,
    ) -> (Self, Result<PersistOutcome, E>) {
        let mut live = Self::from_records(disk_records);
        if !commit.0.applies_to(self, &live) {
            return (live, Ok(PersistOutcome::SkippedStale));
        }
        let record = commit.0.into_record();
        if let Err(err) = persist(&record) {
            return (live, Err(err));
        }
        live.absorb(record);
        (live, Ok(PersistOutcome::Committed))
    }

    fn records_in(
        &self,
        start: TurnId,
        end: TurnId,
    ) -> impl Iterator<Item = (&TranscriptRecord, bool)> {
        self.records.iter().filter_map(move |rec| {
            let tid = rec.turn_id()?;
            (tid >= start && tid <= end).then(|| (rec, self.compacted.contains(tid)))
        })
    }

    /// 返回当前可见窗口内出现过的最大回合号（供微压缩与摘要窗口计算）。
    #[must_use]
    pub fn max_turn_id(&self) -> Option<TurnId> {
        self.records.iter().filter_map(record_max_turn).max()
    }

    /// 估算当前上下文投影后的 token 总数（纯内存零拷贝估算，不读磁盘资产）。
    #[must_use]
    pub fn estimate_tokens(&self) -> u64 {
        estimate_records_tokens(&self.records, &self.compacted)
    }

    /// 为下一步模型调用准备历史。按预算尝试压缩后，再读取所需媒体。
    ///
    /// 媒体缺失时保留文本占位。其他读取错误或取消会中止本次准备，
    /// 已提交的微压缩或摘要仍然生效。
    pub async fn history(
        &mut self,
        req: HistoryRequest<'_>,
        host: &mut impl CompactionHost,
    ) -> Result<Vec<ModelMessage>, ContextError> {
        if req.cancel.is_cancelled() {
            return Err(ContextError::Cancelled);
        }

        let current_turn = self.max_turn_id();
        self.maybe_micro_compact(current_turn, req.budget, req.trigger, host)
            .await?;

        self.run_summary(req.model, req.budget, req.trigger, host, req.cancel)
            .await?;

        let loaded_media = load_media_async(&self.records, req.assets, req.cwd, req.cancel).await?;
        Ok(project_records_slice(
            &self.records,
            &self.compacted,
            Some(&loaded_media),
        ))
    }

    /// 主动尝试两级压缩，不读取媒体字节。保留最新一轮，没有可压缩的旧记录时也可成功返回。
    /// 请用 [`CompactionOutcome::did_compress`] 判断是否实际压缩。
    pub async fn compact_now(
        &mut self,
        model: &dyn ModelClient,
        budget: &ContextBudget,
        host: &mut impl CompactionHost,
        cancel: &CancellationToken,
    ) -> Result<CompactionOutcome, ContextError> {
        if cancel.is_cancelled() {
            return Err(ContextError::Cancelled);
        }

        let current_turn = self.max_turn_id();
        let (did_micro, micro_net_delta) = self
            .maybe_micro_compact(current_turn, budget, CompactionTrigger::Forced, host)
            .await?;

        let (did_summary, summary_net_delta) = self
            .run_summary(model, budget, CompactionTrigger::Forced, host, cancel)
            .await?;

        let net_released = (micro_net_delta + summary_net_delta).max(0);
        let released_tokens = u64::try_from(net_released).unwrap_or(u64::MAX);
        let post_estimate = self.estimate_tokens();
        Ok(CompactionOutcome {
            did_compress: did_micro || did_summary,
            released_tokens,
            prompt_estimate: post_estimate,
        })
    }

    fn exceeds_micro_threshold(&self, budget: &ContextBudget) -> bool {
        let limit = budget
            .context_window
            .saturating_mul(MICRO_COMPACT_THRESHOLD_NUM)
            / THRESHOLD_DENOM;
        self.estimate_tokens() > limit
    }

    pub(super) fn exceeds_summary_threshold(&self, budget: &ContextBudget) -> bool {
        let limit = budget
            .context_window
            .saturating_mul(SUMMARY_COMPACT_THRESHOLD_NUM)
            / THRESHOLD_DENOM;
        self.estimate_tokens() > limit
    }

    async fn maybe_micro_compact(
        &mut self,
        current_turn: Option<TurnId>,
        budget: &ContextBudget,
        trigger: CompactionTrigger,
        host: &mut impl CompactionHost,
    ) -> Result<(bool, i128), ContextError> {
        let Some(latest) = current_turn else {
            return Ok((false, 0));
        };
        if trigger == CompactionTrigger::Auto && !self.exceeds_micro_threshold(budget) {
            return Ok((false, 0));
        }

        let cutoff_raw = latest.get().saturating_sub(KEEP_RECENT_TURNS);
        let Ok(end_limit) = TurnId::parse(cutoff_raw) else {
            return Ok((false, 0));
        };

        let mut min_turn: Option<TurnId> = None;
        let mut max_turn: Option<TurnId> = None;
        for rec in &self.records {
            if let TranscriptRecord::ToolResult {
                turn_id, output, ..
            } = rec
                && *turn_id <= end_limit
                && !self.compacted.contains(*turn_id)
                && output.chars().count() > MICRO_COMPACT_MIN_CHARS
            {
                min_turn = Some(min_turn.map_or(*turn_id, |m| m.min(*turn_id)));
                max_turn = Some(max_turn.map_or(*turn_id, |m| m.max(*turn_id)));
            }
        }

        let (Some(start_turn_id), Some(end_turn_id)) = (min_turn, max_turn) else {
            return Ok((false, 0));
        };

        let before_range = estimate_records_tokens(
            self.records.iter().filter(|rec| {
                rec.turn_id()
                    .is_some_and(|tid| tid >= start_turn_id && tid <= end_turn_id)
            }),
            &self.compacted,
        );
        let commit = CompactionCommit(CompactionRecord::MicroCompact {
            uuid: Uuid::new_v4().to_string(),
            start_turn_id,
            end_turn_id,
        });
        if host.persist_record(self, commit).await? == PersistOutcome::Committed {
            let after_range = estimate_records_tokens(
                self.records.iter().filter(|rec| {
                    rec.turn_id()
                        .is_some_and(|tid| tid >= start_turn_id && tid <= end_turn_id)
                }),
                &self.compacted,
            );
            Ok((true, i128::from(before_range) - i128::from(after_range)))
        } else {
            Ok((false, 0))
        }
    }
}

async fn load_media_async(
    records: &[TranscriptRecord],
    reader: &SessionReader,
    cwd: &WorkspacePath,
    cancel: &CancellationToken,
) -> Result<HashMap<AssetId, Option<LoadedMediaEntry>>, ContextError> {
    if cancel.is_cancelled() {
        return Err(ContextError::Cancelled);
    }
    let asset_ids = collect_needed_assets(records);
    if asset_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let reader = reader.clone();
    let cwd_owned = cwd.clone();
    let cancel_clone = cancel.clone();
    let join_fut = task::spawn_blocking(move || {
        let mut map = HashMap::with_capacity(asset_ids.len());
        for asset_id in asset_ids {
            if cancel_clone.is_cancelled() {
                return Err(ContextError::Cancelled);
            }
            match reader.read_asset(&cwd_owned, &asset_id) {
                Ok(asset) => {
                    let data_base64 = asset.to_base64();
                    map.insert(
                        asset_id,
                        Some(LoadedMediaEntry {
                            mime_type: asset.mime_type,
                            data_base64,
                        }),
                    );
                }
                Err(SessionError::AssetNotFound { .. }) => {
                    map.insert(asset_id, None);
                }
                Err(err) => return Err(ContextError::Asset(err)),
            }
        }
        Ok(map)
    });

    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(ContextError::Cancelled),
        res = join_fut => res.map_err(|err| {
            ContextError::Asset(SessionError::Io {
                path: cwd.as_path().to_path_buf(),
                source: std::io::Error::other(err),
            })
        })?,
    }
}
