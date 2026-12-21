//! 会话命令只在事件循环中分派，完整用例由相应状态的所有者处理。

use crate::{
    actor::SessionActor,
    command::{AbortSource, Command},
    error::AgentError,
    frame::Frame,
    interaction::InteractionOwner,
    state::{ActorState, AfterStop, ParentDelivery, TurnPhase},
};

impl SessionActor {
    pub(super) async fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::PromptAdmission { target, reply } => {
                drop(reply.send(self.prompt_admission(target)));
            }
            Command::FollowUp {
                parts,
                input_id,
                reply,
            } => self.handle_follow_up(parts, input_id, reply),
            Command::SendMessage { submission, reply } => {
                drop(reply.send(self.handle_send_message(submission).await));
            }
            Command::DeliverInbox(delivery) => self.handle_deliver_inbox(delivery).await,
            Command::Subscribe { kind, reply } => drop(reply.send(self.handle_subscribe(kind))),
            Command::Abort { source, reply } => {
                self.handle_abort(source);
                drop(reply.send(Ok(())));
            }
            Command::SetPermissionMode {
                permission_mode,
                reply,
            } => {
                drop(reply.send(self.handle_set_permission_mode(permission_mode).await));
            }
            Command::PersistPermissionMode => self.sync_permission_mode().await,
            Command::SetModel { model, reply } => {
                drop(reply.send(self.handle_set_model(&model).await));
            }
            Command::Rename { title, reply } => drop(reply.send(self.handle_rename(&title).await)),
            Command::Fork { at_turn_id, reply } => {
                drop(reply.send(self.handle_fork(at_turn_id).await));
            }
            Command::Compact { reply } => self.handle_compact(reply).await,
            Command::RollbackContext {
                through_turn_id,
                reason,
                op,
            } => self.handle_rollback(through_turn_id, reason, op).await,
            Command::RegisterInteraction(slot) => self.handle_interaction(slot),
            Command::ResolveInteraction {
                interaction_id,
                answer,
                reply,
            } => drop(reply.send(self.resolve_interaction(interaction_id, answer))),
            Command::CancelInteraction { interaction_id } => {
                if let Some(id) = self.pending_interactions.cancel(&interaction_id) {
                    self.broadcast_frame(&Frame::InteractionResolved { id });
                }
            }
            Command::WaitForInput { reply } => self.handle_wait_for_input(reply),
            Command::CancelWait => self.handle_cancel_wait(),
            Command::RecordDirectParentMessage { call_id, reply } => {
                if let ActorState::Turn(turn) = &mut self.state
                    && let TurnPhase::Running(running) = &mut turn.phase
                {
                    running.parent_delivery = ParentDelivery::AwaitingToolResult { call_id };
                }
                let _sent = reply.send(());
            }
            Command::ForwardInteraction {
                from_session_id,
                turn_id,
                cancel,
                slot,
            } => {
                self.forward_interaction(from_session_id, turn_id, &cancel, slot);
            }
            Command::CancelForwardedInteractionsFrom {
                from_session_id,
                turn_id,
            } => {
                let owner = InteractionOwner::Forwarded {
                    from_session_id,
                    turn_id,
                };
                self.cancel_owner(&owner);
            }
            Command::EmitChildSession {
                session_id,
                full_path,
                parent_session_id,
                status,
            } => self.broadcast_frame(&Frame::ChildSession {
                session_id,
                full_path,
                parent_session_id,
                status,
            }),
            Command::GetMeta { reply } => drop(reply.send(Ok(self.effective_meta()))),
            Command::Quiesce { reply, resume } => self.handle_quiesce(reply, resume).await,
            Command::ReclaimIfUntouched {
                expected_meta,
                reply,
            } => drop(reply.send(self.handle_reclaim_if_untouched(expected_meta).await)),
        }
    }

    fn forward_interaction(
        &mut self,
        from_session_id: session::SessionId,
        turn_id: session::TurnId,
        cancel: &tokio_util::sync::CancellationToken,
        slot: crate::interaction::PendingInteractionSlot,
    ) {
        // 通道满时转发可能晚于撤回，失效回合的请求不能再挂起。
        if cancel.is_cancelled() {
            slot.close_cancelled();
        } else {
            self.publish_interaction(
                InteractionOwner::Forwarded {
                    from_session_id,
                    turn_id,
                },
                slot,
            );
        }
    }

    pub(super) fn handle_abort(&mut self, source: AbortSource) {
        if !matches!(self.state, ActorState::Admitting { .. }) {
            self.discard_follow_ups(None);
        }
        match &mut self.state {
            ActorState::Turn(turn) => {
                if let TurnPhase::Running(running) = &turn.phase {
                    running.cancel.abort(source);
                    self.close_running_turn(AfterStop::StopOnly);
                }
            }
            ActorState::Admitting { job, .. } => job.cancel.cancel(),
            ActorState::Compacting(job) => job.cancel.abort(source),
            ActorState::Idle { .. } => {}
        }
    }

    async fn handle_reclaim_if_untouched(
        &mut self,
        expected_meta: session::SessionMetaRecord,
    ) -> Result<bool, AgentError> {
        if !matches!(self.state, ActorState::Idle { .. })
            || self.meta != expected_meta
            || !self.pending_interactions.is_empty()
            || !self.inbox.is_empty()
        {
            return Ok(false);
        }
        self.hub
            .upgrade()
            .ok_or(AgentError::Cancelled)?
            .reclaim_idle_root(&self.locator, expected_meta)
            .await
    }

    pub(super) fn stopping_error(&self) -> AgentError {
        AgentError::TurnStopping {
            session_id: self.locator.session_id().as_str().to_owned(),
        }
    }
}
