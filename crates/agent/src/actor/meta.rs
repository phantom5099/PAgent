//! 单会话元数据在写入成功后生效。空闲期间的外部更新通过文件指纹识别。

use context::ContextWindow;
use session::{
    PermissionMode, SessionMetaRecord, SessionStore, TranscriptRecord, TurnId, normalize_title,
};

use crate::{
    actor::SessionActor,
    command::ForkResult,
    error::AgentError,
    frame::Frame,
    hub::permission_records,
    io::{
        AsyncWriter, append_one_shot_async, file_fingerprint_async, fork_session_async,
        load_session_async,
    },
    state::{ActorState, AfterStop},
};

impl SessionActor {
    pub(super) async fn handle_set_permission_mode(
        &mut self,
        permission_mode: PermissionMode,
    ) -> Result<PermissionMode, AgentError> {
        self.ensure_meta_mutable().await?;
        let hub = self.hub.upgrade().ok_or(AgentError::Cancelled)?;
        let (previous, effective) = hub
            .change_permission_mode(&self.locator.clone(), permission_mode, async |effective| {
                // 等待期间继承的收紧要先于主动变更写入。
                self.observe_permission_mode()?;
                self.store_permission_mode(effective, None).await
            })
            .await?;
        if previous != effective {
            self.broadcast_frame(&Frame::PermissionChanged {
                permission_mode: effective,
            });
        }
        Ok(effective)
    }

    pub(super) async fn handle_set_model(&mut self, model: &str) -> Result<String, AgentError> {
        let trimmed = model.trim();
        if trimmed.is_empty() {
            return Err(AgentError::InvalidInput {
                field: "model",
                reason: "model id must be non-empty".to_owned(),
            });
        }
        turn_loop::validate_model(&self.deps, trimmed)?;
        self.update_metadata(|meta| trimmed.clone_into(&mut meta.model))
            .await?;
        Ok(trimmed.to_owned())
    }

    pub(super) async fn handle_rename(&mut self, title: &str) -> Result<String, AgentError> {
        let clean_title = normalize_title(title).map_err(AgentError::from_session)?;
        self.update_metadata(|meta| clean_title.clone_into(&mut meta.title))
            .await?;
        Ok(clean_title)
    }

    async fn update_metadata(
        &mut self,
        edit: impl Fn(&mut SessionMetaRecord),
    ) -> Result<(), AgentError> {
        self.ensure_meta_mutable().await?;
        self.apply_live_mode(None).await?;
        let updated_at = SessionStore::now_ms();
        let apply = |meta: &mut SessionMetaRecord| {
            edit(meta);
            meta.updated_at_ms = updated_at;
        };
        let mut next = self.meta.clone();
        apply(&mut next);
        self.persist_metadata(vec![TranscriptRecord::SessionMeta(next)])
            .await?;
        apply(&mut self.meta);
        Ok(())
    }

    pub(super) async fn handle_fork(
        &mut self,
        at_turn_id: Option<TurnId>,
    ) -> Result<ForkResult, AgentError> {
        let forked = fork_session_async(
            self.store.clone(),
            self.locator.clone(),
            at_turn_id,
            self.registry_guard.permission_mode(),
        )
        .await?;
        let prompt_estimate = ContextWindow::from_records(forked.records).estimate_tokens();
        Ok(ForkResult {
            meta: forked.meta,
            prompt_estimate,
        })
    }

    pub(super) fn effective_meta(&self) -> SessionMetaRecord {
        let mut meta = self.meta.clone();
        meta.permission_mode = self.registry_guard.permission_mode();
        meta
    }

    pub(super) async fn sync_permission_mode(&mut self) {
        let result = async {
            let current = self.observe_permission_mode()?;
            if self.unsaved_modes.is_empty() && current == self.meta.permission_mode {
                return Ok(());
            }
            // 权限记录包含完整元数据。被动收紧也要保留空闲期间更新的标题和模型。
            self.ensure_meta_mutable().await?;
            self.store_permission_mode(current, None).await
        }
        .await;
        if let Err(err) = result {
            tracing::warn!(
                module = "agent",
                session_id = %self.locator.session_id(),
                error = %err,
                "failed to persist child permission mode"
            );
        }
    }

    pub(super) async fn apply_live_mode(
        &mut self,
        mut opening: Option<(&mut AsyncWriter, &mut ContextWindow)>,
    ) -> Result<PermissionMode, AgentError> {
        loop {
            let current = self.observe_permission_mode()?;
            let active = opening
                .as_mut()
                .map(|(w, window)| (&mut **w, &mut **window));
            self.store_permission_mode(current, active).await?;
            if self.registry_guard.permission_mode() == current {
                return Ok(current);
            }
        }
    }

    // 新订阅与当前生效值共享同一观察时点，失败的写盘重试不能重复通知。
    pub(super) fn observe_permission_mode(&mut self) -> Result<PermissionMode, AgentError> {
        let (changes, current) = self.registry_guard.take_mode_changes()?;
        for permission_mode in changes {
            self.broadcast_frame(&Frame::PermissionChanged { permission_mode });
            self.unsaved_modes.push(permission_mode);
        }
        Ok(current)
    }

    async fn store_permission_mode(
        &mut self,
        target: PermissionMode,
        opening: Option<(&mut AsyncWriter, &mut ContextWindow)>,
    ) -> Result<(), AgentError> {
        let records = permission_records(
            &self.meta,
            self.unsaved_modes.iter().copied().chain([target]),
        );
        let Some(TranscriptRecord::SessionMeta(last)) = records.last() else {
            self.unsaved_modes.clear();
            return Ok(());
        };
        let updated_at = last.updated_at_ms;
        if let Some((writer, window)) = opening {
            for record in writer
                .write(records)
                .await
                .map_err(AgentError::from_session)?
            {
                window.absorb(record);
            }
        } else {
            let records = self.persist_metadata(records).await?;
            // 单次追加会使旧窗口的指纹失效，仅运行中的回合需要追补记录。
            if matches!(self.state, ActorState::Turn(_)) {
                self.pending_permissions.extend(records);
            }
        }
        self.meta.permission_mode = target;
        self.meta.updated_at_ms = updated_at;
        self.unsaved_modes.clear();
        Ok(())
    }

    async fn ensure_meta_mutable(&mut self) -> Result<(), AgentError> {
        if matches!(self.state.after_stop(), Some(AfterStop::Quiesce { .. })) {
            return Err(self.stopping_error());
        }
        match &mut self.state {
            ActorState::Idle { window } | ActorState::Admitting { window, .. } => {
                Self::refresh_if_disk_changed(
                    &self.store,
                    &self.locator,
                    &mut self.meta,
                    &mut self.last_fingerprint,
                    window,
                )
                .await
            }
            ActorState::Turn(_) | ActorState::Compacting(_) => Ok(()),
        }
    }

    pub(super) async fn refresh_if_disk_changed(
        store: &SessionStore,
        locator: &session::SessionLocator,
        meta: &mut SessionMetaRecord,
        fingerprint: &mut Option<session::FileFingerprint>,
        window: &mut ContextWindow,
    ) -> Result<(), AgentError> {
        if let Some(previous) = fingerprint
            && *previous == file_fingerprint_async(store.clone(), locator.clone()).await?
        {
            return Ok(());
        }
        let loaded = load_session_async(store.clone(), locator.clone()).await?;
        *meta = loaded.meta;
        *fingerprint = Some(loaded.fingerprint);
        *window = ContextWindow::from_records(loaded.records);
        Ok(())
    }

    async fn persist_metadata(
        &mut self,
        records: Vec<TranscriptRecord>,
    ) -> Result<Vec<TranscriptRecord>, AgentError> {
        match &mut self.state {
            ActorState::Turn(r) => r
                .writer
                .write(records)
                .await
                .map_err(AgentError::from_session),
            ActorState::Idle { .. } | ActorState::Admitting { .. } | ActorState::Compacting(_) => {
                // 单次追加没有在写锁内重读窗口，无法保证之前没有其他记录写入。
                self.last_fingerprint = None;
                append_one_shot_async(self.store.clone(), self.locator.clone(), records).await
            }
        }
    }
}
