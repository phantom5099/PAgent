//! 根会话持有答复权。子级只转交请求，广播和撤回仍按根会话的命令顺序执行。

use crate::{
    actor::SessionActor,
    error::AgentError,
    frame::Frame,
    interaction::{InteractionOwner, InteractionReply, PendingInteractionSlot},
    state::{ActorState, TurnPhase},
};

impl SessionActor {
    pub(super) fn handle_subscribe(
        &mut self,
        kind: crate::subscribers::SubscriberKind,
    ) -> Result<crate::subscribers::Subscription, AgentError> {
        let permission_mode = self.observe_permission_mode()?;
        let mut notices = self.pending_interactions.notices();
        let mut initial = vec![Frame::Snapshot {
            permission_mode,
            state: self.state.runtime_state(),
            scheduled_ids: self.inbox.scheduled_ids(&self.state),
            pending_interaction: notices.next(),
        }];
        initial.extend(notices.map(Frame::InteractionRequested));
        Ok(self.subscribers.add(kind, initial))
    }

    pub(super) fn handle_interaction(&mut self, slot: PendingInteractionSlot) {
        let ActorState::Turn(turn) = &self.state else {
            slot.close_cancelled();
            return;
        };
        let TurnPhase::Running(running) = &turn.phase else {
            slot.close_cancelled();
            return;
        };
        if !self.locator.is_subagent() {
            self.publish_interaction(InteractionOwner::SelfTurn, slot);
        } else if let Some(hub) = self.hub.upgrade() {
            hub.forward_interaction_to_root(
                &self.locator.root_locator(),
                self.locator.session_id().clone(),
                turn.turn_id,
                running.cancel.work.clone(),
                slot,
            );
        } else {
            slot.close_unavailable();
        }
    }

    pub(super) fn publish_interaction(
        &mut self,
        owner: InteractionOwner,
        slot: PendingInteractionSlot,
    ) {
        if slot.is_closed() {
            return;
        }
        if !self.can_interact() {
            slot.close_unavailable();
            return;
        }
        let notice = self.pending_interactions.register(owner, slot);
        self.broadcast_frame(&Frame::InteractionRequested(notice));
    }

    pub(super) fn resolve_interaction(
        &mut self,
        id: String,
        answer: InteractionReply,
    ) -> Result<(), AgentError> {
        if self.pending_interactions.resolve(&id, answer)? {
            self.broadcast_frame(&Frame::InteractionResolved { id });
            Ok(())
        } else {
            self.broadcast_frame(&Frame::InteractionResolved { id: id.clone() });
            Err(AgentError::InteractionNotFound { interaction_id: id })
        }
    }

    pub(super) fn cancel_owner(&mut self, owner: &InteractionOwner) {
        for id in self.pending_interactions.cancel_owner(owner) {
            self.broadcast_frame(&Frame::InteractionResolved { id });
        }
    }

    pub(super) fn cancel_all_pending_interactions(&mut self) {
        for id in self.pending_interactions.cancel_all() {
            self.broadcast_frame(&Frame::InteractionResolved { id });
        }
    }

    pub(super) fn handle_unsubscribe(&mut self, id: u64) {
        self.subscribers.remove(id);
        self.close_unavailable();
    }

    pub(super) fn broadcast_frame(&mut self, frame: &Frame) {
        if self.subscribers.broadcast(frame) {
            self.close_unavailable();
        }
    }

    fn close_unavailable(&mut self) {
        if !self.can_interact() {
            for id in self.pending_interactions.unavailable() {
                let _evicted = self
                    .subscribers
                    .broadcast(&Frame::InteractionResolved { id });
            }
        }
    }

    fn can_interact(&self) -> bool {
        self.meta.interaction == session::SessionInteraction::Interactive
            && self.subscribers.interactive_count() != 0
    }
}
