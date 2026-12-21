//! 用户消息的准入。脚本等待期间只绑定原实例，最终目标由该实例复核。

use std::borrow::Cow;

use hook::{HookContext, PromptDecision};
use session::{PermissionMode, SessionLocator};
use tokio_util::sync::CancellationToken;
use turn_loop::TurnDeps;

use super::SessionHub;
use crate::{
    command::{
        Command, IncomingPart, MessageDelivery, SendMessageInput, SendMessageOutcome, Submission,
        UserTarget,
    },
    error::AgentError,
    io::validate_incoming_parts,
    port::execution_grant,
};

impl SessionHub {
    /// 自动投递或定向追加会在脚本放行后提交给原会话。后续任务在轮到执行时才经过脚本。
    ///
    /// 只有 `Started` 表示已启动。当前回合的 `Queued` 和后续的 `Scheduled` 都可能在写入前被丢弃。
    pub async fn send_message(
        &self,
        locator: &SessionLocator,
        input: SendMessageInput,
    ) -> Result<SendMessageOutcome, AgentError> {
        let SendMessageInput {
            parts,
            input_id,
            delivery,
        } = input;
        validate_incoming_parts(&parts)?;
        let generation = self.generation();
        let (actor, target) = match delivery {
            MessageDelivery::Auto { subscribe } => (
                self.ensure_actor(locator, &generation).await?,
                UserTarget::Auto(subscribe),
            ),
            MessageDelivery::Steer { expected_turn_id } => {
                let actor = self
                    .existing_actor(locator, &generation)
                    .await?
                    .ok_or(AgentError::TurnMismatch { expected_turn_id })?;
                (actor, UserTarget::Steer(expected_turn_id))
            }
            MessageDelivery::FollowUp => {
                return self
                    .ensure_actor(locator, &generation)
                    .await?
                    .dispatch(|reply| Command::FollowUp {
                        parts,
                        input_id,
                        reply,
                    })
                    .await;
            }
        };
        // 强发送端在整个准入期间阻止空闲卸载。显式删除和停机仍能通过独立令牌取消脚本。
        let (mode, cancel) = actor
            .dispatch(|reply| Command::PromptAdmission { target, reply })
            .await?;
        let additional_context = admit_prompt(self.deps(), locator, mode, &cancel, &parts).await?;
        actor
            .dispatch(|reply| Command::SendMessage {
                submission: Submission::User {
                    parts,
                    input_id,
                    target,
                    additional_context,
                    cancel,
                },
                reply,
            })
            .await
    }
}

pub(crate) async fn admit_prompt(
    deps: &TurnDeps,
    locator: &SessionLocator,
    mode: PermissionMode,
    cancel: &CancellationToken,
    parts: &[IncomingPart],
) -> Result<Option<String>, AgentError> {
    let grant = execution_grant(mode, locator.cwd().as_path());
    let ctx = HookContext {
        session_id: locator.session_id().as_str(),
        turn_id: None,
        policy: grant.policy(),
        cancel,
    };
    let prompt = match parts {
        [IncomingPart::Text(text)] => Cow::Borrowed(text.as_str()),
        parts => Cow::Owned(
            parts
                .iter()
                .filter_map(|part| match part {
                    IncomingPart::Text(text) => Some(text.as_str()),
                    IncomingPart::Media(_) => None,
                })
                .collect::<Vec<_>>()
                .join("\n"),
        ),
    };
    match deps.hooks().user_prompt_submit(&ctx, &prompt).await {
        PromptDecision::Allow { additional_context } => Ok(additional_context),
        PromptDecision::Block { .. } if cancel.is_cancelled() => Err(AgentError::Cancelled),
        PromptDecision::Block { .. } => Err(AgentError::Forbidden {
            reason: "message blocked by user_prompt_submit hook".to_owned(),
        }),
    }
}

/// 向刚创建的无人值守顶层会话派发自动化任务，不能追加引导或订阅交互。
pub async fn start_automation(
    hub: &SessionHub,
    locator: &SessionLocator,
    prompt: String,
) -> Result<(), AgentError> {
    if prompt.trim().is_empty() {
        return Err(AgentError::InvalidInput {
            field: "prompt",
            reason: "automation prompt must not be blank".to_owned(),
        });
    }
    hub.dispatch(locator, |reply| Command::SendMessage {
        submission: Submission::Automation(prompt),
        reply,
    })
    .await
    .map(drop)
}
