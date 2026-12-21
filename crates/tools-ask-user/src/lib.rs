//! [`AskUserPort`] 接收一组经过校验的题目，并将用户答复交回 `ask_user`。
//! 展示端共享 [`AskUserRequest`]，宿主持有唯一的 [`PendingQuestion`]。
//! 答案无效时可以重试，交付成功后本次提问结束。

mod ask;
mod question;

#[cfg(test)]
mod tests;

pub use ask::{AskUserPort, register_ask_user_tool};
pub use question::{
    AskAnswer, AskCommitOutcome, AskQuestion, AskUserOutcome, AskUserReply, AskUserRequest,
    PendingQuestion, QuestionKind,
};
