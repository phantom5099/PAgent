//! 会话收件箱先移交等待答复的智能体来信，仍然空闲时才取出一项后续任务。

use std::{collections::VecDeque, mem};

use context::ContextWindow;
use tokio::sync::oneshot;

use crate::{
    actor::{FirstInput, SessionActor},
    command::{AgentDeliveryKind, DeferredDelivery, IncomingPart},
    error::AgentError,
    frame::Frame,
    interaction::WaitOutcome,
    state::{ActorState, AfterStop, TurnExecution, TurnInbox, TurnPhase},
};

#[derive(Default)]
pub(super) struct SessionInbox {
    deferred: VecDeque<DeferredDelivery>,
    follow_ups: VecDeque<PendingFollowUp>,
}

struct PendingFollowUp {
    id: String,
    parts: Vec<IncomingPart>,
}

enum ReadyInput<'a> {
    Delivery(DeferredDelivery),
    FollowUp(&'a mut ContextWindow, PendingFollowUp),
}

impl SessionActor {
    pub(super) async fn resume_inbox(&mut self, after: AfterStop) {
        self.execute_after_stop(after).await;
        // 实例退出时由原投递方按所属代次区分删除和停机。
        if self.registry_guard.lifetime.is_cancelled() {
            return;
        }
        while let Some(input) = self.inbox.next(&mut self.state) {
            match input {
                ReadyInput::Delivery(delivery) => self.handle_deliver_inbox(delivery).await,
                ReadyInput::FollowUp(window, PendingFollowUp { id, parts }) => {
                    if self.registry_guard.check_target().is_ok() {
                        let window = mem::take(window);
                        self.start_admission(window, id, parts, None);
                    } else {
                        self.discard_follow_ups(Some(id));
                    }
                    break;
                }
            }
        }
    }

    pub(super) async fn handle_deliver_inbox(&mut self, delivery: DeferredDelivery) {
        if let Err(error) = self.registry_guard.check_target() {
            drop(delivery.reply.send(Err(error)));
            return;
        }
        let result = match &mut self.state {
            ActorState::Admitting { .. }
            | ActorState::Compacting(_)
            | ActorState::Turn(TurnExecution {
                phase: TurnPhase::Stopping(_),
                ..
            }) => {
                self.inbox.deferred.push_back(delivery);
                return;
            }
            ActorState::Turn(turn) => {
                let record = delivery.item.into_record(turn.turn_id, true);
                turn.writer
                    .write([record])
                    .await
                    .map(|[record]| {
                        turn.inbox.received.push(record);
                        turn.inbox.wake(WaitOutcome::Input);
                        AgentDeliveryKind::Queued
                    })
                    .map_err(AgentError::from_session)
            }
            ActorState::Idle { .. } => self
                .begin_turn(FirstInput::Inbox(delivery.item))
                .await
                .map(|(turn_id, _)| AgentDeliveryKind::Woken { turn_id }),
        };
        drop(delivery.reply.send(result));
    }

    pub(super) fn handle_wait_for_input(&mut self, reply: oneshot::Sender<WaitOutcome>) {
        let ActorState::Turn(TurnExecution {
            phase: TurnPhase::Running(_),
            inbox,
            ..
        }) = &mut self.state
        else {
            let _sent = reply.send(WaitOutcome::Cancelled);
            return;
        };
        if !inbox.steers.is_empty() {
            let _sent = reply.send(WaitOutcome::Steered);
        } else if !inbox.received.is_empty() {
            let _sent = reply.send(WaitOutcome::Input);
        } else if let Some(prev) = inbox.waiter.replace(reply) {
            let _sent = prev.send(WaitOutcome::Cancelled);
        }
    }

    pub(super) fn handle_cancel_wait(&mut self) {
        if let ActorState::Turn(turn) = &mut self.state
            && turn
                .inbox
                .waiter
                .as_ref()
                .is_some_and(oneshot::Sender::is_closed)
        {
            turn.inbox.waiter = None;
        }
    }
}

impl SessionInbox {
    pub(super) fn is_empty(&self) -> bool {
        self.deferred.is_empty() && self.follow_ups.is_empty()
    }

    pub(super) fn schedule(&mut self, id: &str, parts: Vec<IncomingPart>) -> Frame {
        self.follow_ups.push_back(PendingFollowUp {
            id: id.to_owned(),
            parts,
        });
        Frame::InputScheduled { id: id.to_owned() }
    }

    pub(super) fn scheduled_ids(&self, state: &ActorState) -> Vec<String> {
        // 已承诺排队的队首即使正在准入也仍在快照中。直接开局的调用者正在等应答。
        let head = match state {
            ActorState::Admitting { job, .. } if job.reply.is_none() => Some(job.id.clone()),
            ActorState::Idle { .. }
            | ActorState::Admitting { .. }
            | ActorState::Compacting(_)
            | ActorState::Turn(_) => None,
        };
        head.into_iter()
            .chain(self.follow_ups.iter().map(|entry| entry.id.clone()))
            .collect()
    }

    pub(super) fn discard_follow_ups(&mut self, head: Option<String>) -> Option<Frame> {
        let ids: Vec<_> = head
            .into_iter()
            .chain(self.follow_ups.drain(..).map(|item| item.id))
            .collect();
        (!ids.is_empty()).then_some(Frame::InputDiscarded { ids })
    }

    fn next<'a>(&mut self, state: &'a mut ActorState) -> Option<ReadyInput<'a>> {
        if let Some(delivery) = self.deferred.pop_front() {
            return Some(ReadyInput::Delivery(delivery));
        }
        let ActorState::Idle { window } = state else {
            return None;
        };
        self.follow_ups
            .pop_front()
            .map(|task| ReadyInput::FollowUp(window, task))
    }
}

impl TurnInbox {
    pub(super) fn wake(&mut self, outcome: WaitOutcome) {
        if let Some(waiter) = self.waiter.take() {
            let _sent = waiter.send(outcome);
        }
    }
}
