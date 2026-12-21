//! 回合端口排空后归还窗口和名额，发布结束事件，再移交后置动作和待处理消息。

use context::ContextWindow;
use session::SettlementKind;
use turn_loop::TurnOutcome;

use crate::{
    actor::{SessionActor, settlement_kind},
    frame::{EndOutcome, Frame},
    interaction::{InteractionOwner, WaitOutcome},
    io::load_session_async,
    state::{ActorState, AfterStop, TurnExecution, TurnPhase},
};

impl SessionActor {
    pub(super) async fn settle_turn(
        mut self,
        join_res: Result<TurnOutcome, tokio::task::JoinError>,
    ) -> Self {
        // 异常退出没有经过正常的结束协商，同样撤回这一轮尚未回答的交互。
        if join_res.is_err() {
            self.close_running_turn(AfterStop::StopOnly);
        }
        let ActorState::Turn(TurnExecution {
            turn_id,
            mut writer,
            activation,
            inbox,
            phase: TurnPhase::Stopping(after),
            ..
        }) = self.state
        else {
            return self;
        };
        if let Err(err) = writer.observe_inbox(turn_id, &inbox.received).await {
            tracing::error!(module="agent",session_id=%self.locator.session_id(),error=%err,"failed to persist final inbox boundary");
        }
        self.last_fingerprint = writer.close().await;

        let (window, end, kind, closing_text) = match join_res {
            Ok(outcome) => {
                let kind = settlement_kind(&outcome);
                let (mut window, end, text) = match outcome {
                    TurnOutcome::Completed { window, final_text } => (
                        window,
                        EndOutcome::Completed,
                        (!final_text.trim().is_empty()).then_some(final_text),
                    ),
                    TurnOutcome::Interrupted { window } => (window, EndOutcome::Interrupted, None),
                    TurnOutcome::Failed { window, error } => {
                        (window, EndOutcome::Error(error.to_string()), None)
                    }
                };
                for record in self.pending_permissions.drain(..).chain(inbox.received) {
                    window.absorb(record);
                }
                (window, end, kind, text)
            }
            Err(join_err) => {
                // 异常时重放所有落盘记录，不能再重复吸收未交付的来信。
                self.pending_permissions.clear();
                self.last_fingerprint = None;
                let window = Self::reload_window_after_panic(
                    &self.store,
                    &self.locator,
                    &mut self.last_fingerprint,
                )
                .await;
                let reason = format!("turn task failed: {join_err}");
                (
                    window,
                    EndOutcome::Error(reason.clone()),
                    SettlementKind::Failed { reason },
                    None,
                )
            }
        };
        self.state = ActorState::Idle { window };
        if !inbox.steers.is_empty() {
            let ids = inbox.steers.into_iter().map(|s| s.id).collect();
            self.broadcast_frame(&Frame::InputDiscarded { ids });
        }
        let registered = activation.settle(&kind);
        if !registered
            || !matches!(end, EndOutcome::Completed)
            || !matches!(after, AfterStop::StopOnly)
        {
            self.discard_follow_ups(None);
        }
        self.broadcast_frame(&Frame::End {
            turn_id,
            outcome: end,
        });
        if registered
            && let Some(lineage) = self.meta.lineage.as_ref()
            && let Some(hub) = self.hub.upgrade()
        {
            hub.dispatch_settlement(&self.locator, lineage, kind, closing_text);
        }
        self.resume_inbox(after).await;
        self
    }

    pub(super) fn close_running_turn(&mut self, after: AfterStop) {
        let ActorState::Turn(turn) = &mut self.state else {
            return;
        };
        if matches!(turn.phase, TurnPhase::Stopping(_)) {
            return;
        }
        let turn_id = turn.turn_id;
        turn.phase = TurnPhase::Stopping(after);
        turn.inbox.wake(WaitOutcome::Cancelled);
        self.cancel_owner(&InteractionOwner::SelfTurn);
        if self.locator.is_subagent()
            && let Some(hub) = self.hub.upgrade()
        {
            hub.cancel_forwarded_interactions_from_on_root(
                &self.locator.root_locator(),
                self.locator.session_id().clone(),
                turn_id,
            );
        }
    }

    pub(super) async fn reload_window_after_panic(
        store: &session::SessionStore,
        locator: &session::SessionLocator,
        fingerprint: &mut Option<session::FileFingerprint>,
    ) -> ContextWindow {
        match load_session_async(store.clone(), locator.clone()).await {
            Ok(loaded) => {
                *fingerprint = Some(loaded.fingerprint);
                ContextWindow::from_records(loaded.records)
            }
            Err(err) => {
                tracing::error!(
                    module = "agent",
                    session_id = %locator.session_id(),
                    error = %err,
                    "failed to reload session transcript after task panic"
                );
                ContextWindow::default()
            }
        }
    }
}
