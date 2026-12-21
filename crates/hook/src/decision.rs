//! 脚本只能提出当前阶段允许的决策。非零退出和无效协议均不使用原始脚本输出。

use serde::Deserialize;

use crate::process::Failure;

/// 用户消息准入结果。
#[derive(Debug, PartialEq, Eq)]
pub enum PromptDecision {
    /// 接受提交。
    Allow {
        /// 按配置顺序合并的补充上下文。
        additional_context: Option<String>,
    },
    /// 拒绝消息进入队列和转录。
    Block {
        /// 拒绝原因。
        reason: String,
    },
}

/// 单次工具调用准入结果。
#[derive(Debug, PartialEq, Eq)]
pub enum ToolDecision {
    /// 允许进入工具自身的权限检查。
    Allow,
    /// 拦截本次调用。
    Block {
        /// 返回模型的拦截理由。
        reason: String,
    },
}

/// 当前回合的正常结束协商。
#[derive(Debug, PartialEq, Eq)]
pub enum StopDecision {
    /// 允许正常结束。
    Finish,
    /// 请求在当前回合继续工作。
    Continue {
        /// 要求模型继续的理由。
        reason: String,
    },
}

#[derive(Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Block { reason: String },
    Continue { reason: String },
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Reply {
    Empty {},
    Context {
        #[serde(rename = "additionalContext")]
        text: String,
    },
    Action(Action),
}

impl Reply {
    pub(crate) fn parse(raw: &[u8]) -> Result<Self, Failure> {
        if raw.trim_ascii().is_empty() {
            return Ok(Self::Empty {});
        }
        let parsed = serde_json::from_slice(raw).map_err(|_| Failure::Output)?;
        let text = match &parsed {
            Self::Empty {} => return Ok(parsed),
            Self::Context { text } => text,
            Self::Action(Action::Block { reason } | Action::Continue { reason }) => reason,
        };
        if text.trim().is_empty() {
            return Err(Failure::Output);
        }
        Ok(parsed)
    }
}
