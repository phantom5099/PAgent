//! 即时投递在准入前后按同一意图选取回合。后续任务到达队首才启动准入脚本。

use std::mem;

use session::PermissionMode;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    actor::{FirstInput, SessionActor},
    command::{IncomingPart, SendMessageOutcome, Submission, UserTarget},
    error::AgentError,
    hub::admit_prompt,
    interaction::WaitOutcome,
    state::{
        ActorState, Admission, AdmissionResult, AfterStop, MessageReply, PendingSteer,
        TurnExecution, TurnInbox, TurnPhase,
    },
    subscribers::SubscriberKind,
};

enum Destination<'a> {
    Start(Option<SubscriberKind>),
    Append {
        turn_id: session::TurnId,
        inbox: &'a mut TurnInbox,
        cancel: &'a CancellationToken,
    },
}

impl SessionActor {
    pub(super) fn prompt_admission(
        &mut self,
        target: UserTarget,
    ) -> Result<(PermissionMode, CancellationToken), AgentError> {
        let cancel = match self.destination(target)? {
            Destination::Start(_) => self.registry_guard.lifetime.clone(),
            Destination::Append { cancel, .. } => cancel.clone(),
        };
        Ok((self.registry_guard.permission_mode(), cancel))
    }

    pub(super) async fn handle_send_message(
        &mut self,
        submission: Submission,
    ) -> Result<SendMessageOutcome, AgentError> {
        let first = match submission {
            Submission::User {
                parts,
                input_id,
                target,
                additional_context,
                cancel,
            } => {
                if cancel.is_cancelled() {
                    return Err(AgentError::Cancelled);
                }
                match self.destination(target)? {
                    Destination::Start(subscribe) => FirstInput::User {
                        parts,
                        input_id,
                        additional_context,
                        subscribe,
                    },
                    Destination::Append { turn_id, inbox, .. } => {
                        let id = correlation_id(input_id);
                        inbox.steers.push(PendingSteer {
                            id: id.clone(),
                            parts,
                            additional_context,
                        });
                        inbox.wake(WaitOutcome::Steered);
                        return Ok(SendMessageOutcome::Queued {
                            session_id: self.locator.session_id().clone(),
                            turn_id,
                            input_id: id,
                        });
                    }
                }
            }
            Submission::Automation(prompt) => FirstInput::Automation(prompt),
        };
        self.start_message(first).await
    }

    fn destination(&mut self, target: UserTarget) -> Result<Destination<'_>, AgentError> {
        self.registry_guard.check_target()?;
        match (&mut self.state, target) {
            (
                ActorState::Turn(TurnExecution {
                    turn_id,
                    inbox,
                    phase: TurnPhase::Running(running),
                    ..
                }),
                intent,
            ) => match intent {
                UserTarget::Steer(expected_turn_id) if expected_turn_id != *turn_id => {
                    Err(AgentError::TurnMismatch { expected_turn_id })
                }
                UserTarget::Auto(_) | UserTarget::Steer(_) => Ok(Destination::Append {
                    turn_id: *turn_id,
                    inbox,
                    cancel: &running.cancel.work,
                }),
            },
            (
                ActorState::Idle { .. }
                | ActorState::Admitting { .. }
                | ActorState::Turn(_)
                | ActorState::Compacting(_),
                UserTarget::Steer(expected_turn_id),
            ) => Err(AgentError::TurnMismatch { expected_turn_id }),
            (ActorState::Idle { .. }, UserTarget::Auto(subscribe)) => {
                Ok(Destination::Start(subscribe))
            }
            (ActorState::Admitting { .. }, UserTarget::Auto(_)) => {
                Err(AgentError::AdmissionPending)
            }
            (ActorState::Compacting(_) | ActorState::Turn(_), UserTarget::Auto(_)) => {
                Err(AgentError::TurnStopping {
                    session_id: self.locator.session_id().as_str().to_owned(),
                })
            }
        }
    }

    pub(super) fn handle_follow_up(
        &mut self,
        parts: Vec<IncomingPart>,
        input_id: Option<String>,
        reply: MessageReply,
    ) {
        if let Err(err) = self.registry_guard.check_target() {
            drop(reply.send(Err(err)));
            return;
        }
        let id = correlation_id(input_id);
        match &mut self.state {
            ActorState::Compacting(_)
            | ActorState::Turn(TurnExecution {
                phase: TurnPhase::Stopping(_),
                ..
            }) => drop(reply.send(Err(self.stopping_error()))),
            ActorState::Admitting { job, .. } if job.cancel.is_cancelled() => {
                drop(reply.send(Err(self.stopping_error())));
            }
            ActorState::Idle { window } => {
                let window = mem::take(window);
                self.start_admission(window, id, parts, Some(reply));
            }
            ActorState::Turn(TurnExecution {
                phase: TurnPhase::Running(_),
                ..
            })
            | ActorState::Admitting { .. } => {
                let notice = self.inbox.schedule(&id, parts);
                self.broadcast_frame(&notice);
                drop(reply.send(Ok(SendMessageOutcome::Scheduled {
                    session_id: self.locator.session_id().clone(),
                    input_id: id,
                })));
            }
        }
    }

    pub(super) fn start_admission(
        &mut self,
        window: context::ContextWindow,
        id: String,
        parts: Vec<IncomingPart>,
        reply: Option<MessageReply>,
    ) {
        let deps = self.deps.clone();
        let locator = self.locator.clone();
        let mode = self.registry_guard.permission_mode();
        let cancel = self.registry_guard.lifetime.child_token();
        let work = cancel.clone();
        let join = tokio::spawn(async move {
            let context = admit_prompt(&deps, &locator, mode, &work, &parts).await?;
            Ok((parts, context))
        });
        self.state = ActorState::Admitting {
            window,
            job: Admission {
                id,
                reply,
                cancel,
                join,
                after: AfterStop::StopOnly,
            },
        };
    }

    pub(super) async fn settle_admission(
        &mut self,
        id: String,
        reply: Option<MessageReply>,
        after: AfterStop,
        admitted: AdmissionResult,
    ) {
        let started = match admitted {
            Ok((parts, additional_context)) => {
                self.start_message(FirstInput::User {
                    parts,
                    additional_context,
                    input_id: Some(id.clone()),
                    subscribe: None,
                })
                .await
            }
            Err(err) => Err(err),
        };
        if started.is_err() {
            self.discard_follow_ups(reply.is_none().then_some(id));
        }
        if let Some(reply) = reply {
            drop(reply.send(started));
        }
        self.resume_inbox(after).await;
    }

    async fn start_message(&mut self, first: FirstInput) -> Result<SendMessageOutcome, AgentError> {
        let (turn_id, subscription) = self.begin_turn(first).await?;
        Ok(SendMessageOutcome::Started {
            session_id: self.locator.session_id().clone(),
            turn_id,
            subscription,
        })
    }

    pub(super) fn discard_follow_ups(&mut self, head: Option<String>) {
        if let Some(notice) = self.inbox.discard_follow_ups(head) {
            self.broadcast_frame(&notice);
        }
    }
}

fn correlation_id(input_id: Option<String>) -> String {
    input_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string())
}
