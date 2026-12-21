//! 空闲会话从一条真实输入开始新回合。开局失败统一归还写柄与启动许可。

use context::ContextWindow;
use session::{
    SessionInteraction, SessionLocator, SessionStore, StoredPart, TranscriptRecord, TurnId,
};

use crate::{
    actor::{OpenedTurn, SessionActor},
    command::{IncomingPart, PendingInboxItem},
    error::AgentError,
    frame::Frame,
    io::{AsyncWriter, materialize_parts_async},
    state::ActorState,
    subscribers::{SubscriberKind, Subscription},
};

pub(super) enum FirstInput {
    User {
        parts: Vec<IncomingPart>,
        additional_context: Option<String>,
        input_id: Option<String>,
        subscribe: Option<SubscriberKind>,
    },
    Automation(String),
    Inbox(PendingInboxItem),
}

impl SessionActor {
    pub(super) async fn begin_turn(
        &mut self,
        first: FirstInput,
    ) -> Result<(TurnId, Option<Subscription>), AgentError> {
        let source = match &first {
            FirstInput::Inbox(item) => Some(item),
            FirstInput::User { .. } | FirstInput::Automation(_) => None,
        };
        let ActorState::Idle { window } = &mut self.state else {
            return Err(self.stopping_error());
        };
        let activation = self.registry_guard.activate(source)?;
        let (mut writer, loaded, turn_id) =
            AsyncWriter::open_for_turn(self.store.clone(), self.locator.clone()).await?;
        // 窗口在首条输入提交前仍归会话。写锁保护下的重读决定能否复用旧投影。
        let mut window = if self.last_fingerprint == Some(loaded.fingerprint) {
            std::mem::take(window)
        } else {
            ContextWindow::from_records(loaded.records)
        };
        self.meta = loaded.meta;
        self.last_fingerprint = Some(loaded.fingerprint);

        let (input_id, subscribe) = match self
            .commit_first_input(&mut window, &mut writer, turn_id, first)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                self.last_fingerprint = writer.close().await;
                self.state = ActorState::Idle { window };
                return Err(err);
            }
        };
        let subscription = subscribe.map(|kind| self.subscribers.add(kind, Vec::new()));
        self.state = OpenedTurn {
            turn_id,
            writer,
            activation,
        }
        .launch(
            window,
            &self.registry_guard,
            &self.meta,
            &self.deps,
            self.lifecycle.clone(),
        );
        self.broadcast_frame(&Frame::Start { turn_id, input_id });
        Ok((turn_id, subscription))
    }

    async fn commit_first_input(
        &mut self,
        window: &mut ContextWindow,
        writer: &mut AsyncWriter,
        turn_id: TurnId,
        first: FirstInput,
    ) -> Result<(Option<String>, Option<SubscriberKind>), AgentError> {
        self.apply_live_mode(Some((writer, window))).await?;
        let (records, input_id, subscribe) = match first {
            FirstInput::Inbox(item) => {
                let records = writer
                    .write(vec![item.into_record(turn_id, false)])
                    .await
                    .map_err(AgentError::from_session)?;
                (records, None, None)
            }
            FirstInput::User {
                parts,
                additional_context,
                input_id,
                subscribe,
            } => {
                let records = self
                    .commit_user_input(writer, turn_id, parts, additional_context)
                    .await?;
                (records, input_id, subscribe)
            }
            FirstInput::Automation(prompt) => {
                if self.locator.is_subagent()
                    || self.meta.interaction != SessionInteraction::Unattended
                    || turn_id != TurnId::FIRST
                {
                    return Err(AgentError::Forbidden {
                        reason: "automation requires an empty unattended root session".to_owned(),
                    });
                }
                let records = self
                    .commit_user_input(writer, turn_id, vec![IncomingPart::Text(prompt)], None)
                    .await?;
                (records, None, None)
            }
        };
        for record in records {
            window.absorb(record);
        }
        Ok((input_id, subscribe))
    }

    async fn commit_user_input(
        &mut self,
        writer: &mut AsyncWriter,
        turn_id: TurnId,
        parts: Vec<IncomingPart>,
        additional_context: Option<String>,
    ) -> Result<Vec<TranscriptRecord>, AgentError> {
        let stored = Self::prepare_user_input(
            &self.store,
            &self.locator,
            &self.deps,
            &self.meta.model,
            parts,
        )
        .await?;
        writer
            .append_input(turn_id, stored, additional_context)
            .await
            .map_err(AgentError::from_session)
    }

    pub(super) async fn prepare_user_input(
        store: &SessionStore,
        locator: &SessionLocator,
        deps: &turn_loop::TurnDeps,
        model: &str,
        parts: Vec<IncomingPart>,
    ) -> Result<Vec<StoredPart>, AgentError> {
        let stored = materialize_parts_async(store.clone(), locator.cwd().clone(), parts).await?;
        turn_loop::validate_model_and_media(deps, model, &stored)?;
        Ok(stored)
    }
}
