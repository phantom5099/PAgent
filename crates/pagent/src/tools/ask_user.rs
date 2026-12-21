//! 在组合根接入结构化提问。工具和会话只在此处转换具体展示与答复类型。

use std::sync::Arc;

use agent::{
    AgentError, ApprovalRequest, ExternalDisplay, ExternalInteraction, ExternalReply,
    ExternalResolveResult, InteractionReply, PendingInteractionNotice, SessionHub, WeakSessionHub,
    request_external_interaction, resolve_interaction,
};
use approval::ApprovalOutcome;
use session::SessionLocator;
use tool::{ToolContext, ToolRegistryBuilder};
use tools_ask_user::{
    AskCommitOutcome, AskUserOutcome, AskUserPort, AskUserReply, AskUserRequest, PendingQuestion,
    register_ask_user_tool,
};

pub(super) fn register(builder: &mut ToolRegistryBuilder, hub: WeakSessionHub) {
    register_ask_user_tool(builder, Questions(hub));
}

struct Questions(WeakSessionHub);

impl AskUserPort for Questions {
    async fn ask(
        &self,
        ctx: &ToolContext<'_>,
        pending: PendingQuestion,
        wait: impl Future<Output = Option<AskUserOutcome>> + Send,
    ) -> Result<AskUserOutcome, String> {
        let locator = SessionLocator::parse(ctx.cwd(), ctx.root_session_id(), ctx.session_id())
            .map_err(|error| error.to_string())?;
        let request = pending.request();
        Ok(request_external_interaction(
            &self.0,
            &locator,
            request.id.clone(),
            request.call_id.clone(),
            Box::new(Question(pending)),
            wait,
        )
        .await
        .unwrap_or(AskUserOutcome::Cancelled))
    }
}

struct Question(PendingQuestion);

impl ExternalInteraction for Question {
    fn display(&self) -> ExternalDisplay {
        ExternalDisplay::new(Arc::clone(self.0.request()))
    }

    fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    fn try_commit(&mut self, reply: ExternalReply) -> ExternalResolveResult {
        let Some(answer) = reply.into_value::<AskUserReply>() else {
            return ExternalResolveResult::InvalidInput("unexpected answer type".to_owned());
        };
        match self.0.try_commit(answer) {
            AskCommitOutcome::Committed => ExternalResolveResult::Committed,
            AskCommitOutcome::InvalidAnswer(reason) => ExternalResolveResult::InvalidInput(reason),
            AskCommitOutcome::NotFound => ExternalResolveResult::NotFound,
        }
    }

    fn cancel(self: Box<Self>) {
        self.0.cancel();
    }

    fn unavailable(self: Box<Self>) {
        // 唯一发送端随提问释放，等待方将断开解释为不可用。
        drop(self);
    }
}

/// 从实时事件或重连快照借出的交互内容。
pub enum InteractionView<'a> {
    /// 工具调用及其审批标识。
    Approval(&'a ApprovalRequest),
    /// 结构化提问的原题和选项。
    AskUser(&'a AskUserRequest),
}

/// 用户可以提交的交互答复。
pub enum InteractionAnswer {
    /// 对一次工具调用的审批决定。
    Approval(ApprovalOutcome),
    /// 对一次结构化提问的答复或取消。
    AskUser(AskUserReply),
}

/// 从帧中直接借出交互内容。未接入的外部展示类型返回空值。
#[must_use]
pub fn view(notice: &PendingInteractionNotice) -> Option<InteractionView<'_>> {
    match notice {
        PendingInteractionNotice::Approval(request) => Some(InteractionView::Approval(request)),
        PendingInteractionNotice::External { display, .. } => {
            ExternalDisplay::downcast_ref(display).map(InteractionView::AskUser)
        }
    }
}

/// 向展示交互的会话提交一次答复，输入错误时保留原请求以便重试。
pub async fn resolve(
    hub: &SessionHub,
    locator: &SessionLocator,
    id: String,
    answer: InteractionAnswer,
) -> Result<(), AgentError> {
    let reply = match answer {
        InteractionAnswer::Approval(outcome) => InteractionReply::Approval(outcome),
        InteractionAnswer::AskUser(answer) => {
            InteractionReply::External(ExternalReply::new(answer))
        }
    };
    resolve_interaction(hub, locator, id, reply).await
}
