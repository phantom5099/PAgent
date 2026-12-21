//! 回合端口只向会话提交意图。写入与关闭入口的决定都在事件循环里完成。

use std::mem;

use hook::StopDecision;
use session::TranscriptRecord;
use turn_loop::{FinishDecision, PortError, TurnInputs};

use crate::{
    actor::SessionActor,
    frame::Frame,
    interaction::PendingInteractionSlot,
    port::PortRequest,
    state::{ActorState, AfterStop, ParentDelivery, TurnExecution, TurnPhase},
};

impl SessionActor {
    pub(super) async fn handle_port_request(&mut self, req: PortRequest) {
        match req {
            PortRequest::Emit(event) => {
                self.broadcast_frame(&Frame::Turn(event.into()));
            }
            PortRequest::Append { record, ack } => {
                let res = self
                    .append_on_active_writer(record)
                    .await
                    .map(|()| mem::take(&mut self.pending_permissions));
                drop(ack.send(res));
            }
            PortRequest::TakePermissionChanges(reply) => {
                let changes = self
                    .apply_live_mode(None)
                    .await
                    .map(|_| mem::take(&mut self.pending_permissions))
                    .map_err(|e| {
                        PortError::with_source("failed to persist permission mode", Box::new(e))
                    });
                drop(reply.send(changes));
            }
            PortRequest::TakeInputs { reply } => {
                let inputs = self.drain_running_inputs().await;
                drop(reply.send(inputs));
            }
            PortRequest::RequestFinish { decision, reply } => {
                let decision = self.decide_finish(decision).await;
                drop(reply.send(decision));
            }
            PortRequest::Seal(reply) => {
                self.close_running_turn(AfterStop::StopOnly);
                let _sent = reply.send(());
            }
            PortRequest::Approval { request, reply } => {
                self.handle_interaction(PendingInteractionSlot::Approval { request, reply });
            }
        }
    }

    async fn append_on_active_writer(&mut self, record: TranscriptRecord) -> Result<(), PortError> {
        let ActorState::Turn(turn) = &mut self.state else {
            return Err(PortError::message(
                "no active writer in current actor state",
            ));
        };
        let [record] = turn
            .writer
            .write([record])
            .await
            .map_err(|err| PortError::with_source("failed to append record", Box::new(err)))?;
        if let TranscriptRecord::ToolResult { tool_call_id, .. } = record
            && let TurnPhase::Running(running) = &mut turn.phase
        {
            running.parent_delivery = match &running.parent_delivery {
                ParentDelivery::AwaitingToolResult { call_id } if *call_id == tool_call_id => {
                    ParentDelivery::Delivered
                }
                ParentDelivery::None
                | ParentDelivery::AwaitingToolResult { .. }
                | ParentDelivery::Delivered => ParentDelivery::None,
            };
        }
        Ok(())
    }

    async fn decide_finish(&mut self, decision: StopDecision) -> Result<FinishDecision, PortError> {
        let mut inputs = self.drain_running_inputs().await?;
        let ActorState::Turn(TurnExecution {
            turn_id,
            writer,
            phase: TurnPhase::Running(running),
            ..
        }) = &mut self.state
        else {
            return Ok(FinishDecision::Finish);
        };
        // 脚本检查的是旧回复，等待期间收到的真实输入优先。
        if !inputs.absorbed_records.is_empty() {
            return Ok(FinishDecision::Continue(inputs));
        }
        if inputs.force_compact {
            return Ok(FinishDecision::CompactOnly(decision));
        }
        let finish = match decision {
            StopDecision::Continue { .. } if running.remaining_stop_continuations == 0 => {
                FinishDecision::StopLimitExceeded
            }
            StopDecision::Continue { reason } => {
                let record = TranscriptRecord::AdditionalContext {
                    turn_id: *turn_id,
                    text: reason,
                };
                let [record] = writer.write([record]).await.map_err(|err| {
                    PortError::with_source("failed to append stop feedback", Box::new(err))
                })?;
                running.remaining_stop_continuations -= 1;
                running.parent_delivery = ParentDelivery::None;
                inputs.allow_empty_reply = false;
                inputs
                    .absorbed_records
                    .append(&mut self.pending_permissions);
                inputs.absorbed_records.push(record);
                return Ok(FinishDecision::Continue(inputs));
            }
            StopDecision::Finish => FinishDecision::Finish,
        };
        self.close_running_turn(AfterStop::StopOnly);
        Ok(finish)
    }

    async fn drain_running_inputs(&mut self) -> Result<TurnInputs, PortError> {
        let ActorState::Turn(TurnExecution {
            turn_id,
            writer,
            inbox,
            phase: TurnPhase::Running(running),
            ..
        }) = &mut self.state
        else {
            return Ok(TurnInputs::default());
        };
        let turn_id = *turn_id;
        // 观察边界先落盘，失败时保留已确认来信与未吸收输入给回合结算。
        writer
            .observe_inbox(turn_id, &inbox.received)
            .await
            .map_err(|err| PortError::with_source("failed to observe inbox", Box::new(err)))?;
        let force_compact = mem::take(&mut running.force_compact);
        let mut absorbed_records = mem::take(&mut inbox.received);
        let mut emitted_steers = Vec::with_capacity(inbox.steers.len());
        let mut discarded_ids = Vec::new();
        for steer in mem::take(&mut inbox.steers) {
            let stored = match Self::prepare_user_input(
                &self.store,
                &self.locator,
                &self.deps,
                &running.model_id,
                steer.parts,
            )
            .await
            {
                Ok(parts) => parts,
                Err(err) => {
                    tracing::warn!(
                        module = "agent",
                        session_id = %self.locator.session_id(),
                        error = %err,
                        "discarding steer input rejected for the active model"
                    );
                    discarded_ids.push(steer.id);
                    continue;
                }
            };
            match writer
                .append_input(turn_id, stored.clone(), steer.additional_context)
                .await
            {
                Ok(batch) => {
                    emitted_steers.push((steer.id, stored));
                    absorbed_records.extend(batch);
                }
                Err(err) => {
                    tracing::error!(
                        module = "agent",
                        session_id = %self.locator.session_id(),
                        error = %err,
                        "failed to persist steer input; discarding"
                    );
                    discarded_ids.push(steer.id);
                }
            }
        }
        if !absorbed_records.is_empty() {
            absorbed_records.splice(..0, self.pending_permissions.drain(..));
            running.parent_delivery = ParentDelivery::None;
        }
        let allow_empty_reply = matches!(running.parent_delivery, ParentDelivery::Delivered);

        for (id, content) in emitted_steers {
            self.broadcast_frame(&Frame::UserInput {
                id,
                turn_id,
                content,
            });
        }
        if !discarded_ids.is_empty() {
            self.broadcast_frame(&Frame::InputDiscarded { ids: discarded_ids });
        }

        Ok(TurnInputs {
            absorbed_records,
            force_compact,
            allow_empty_reply,
        })
    }
}
