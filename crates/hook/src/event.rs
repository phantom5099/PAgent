//! 脚本事件的输入协议。执行策略和取消句柄仅供本进程使用。

use std::path::Path;

use sandbox::ExecutionPolicy;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// 每次执行所借用的会话、工作区与权限快照。
pub struct HookContext<'a> {
    /// 当前会话标识。
    pub session_id: &'a str,
    /// 提交前或空闲时没有活动回合。
    pub turn_id: Option<u64>,
    /// 当前会话权限，脚本不得申请提权。
    pub policy: &'a ExecutionPolicy,
    /// 取消时停止调度，并终止正在执行的脚本。
    pub cancel: &'a CancellationToken,
}

/// 触发摘要压缩的来源。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactTrigger {
    /// 手动请求。
    Manual,
    /// 窗口预算触发。
    Auto,
}

/// 摘要提交结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactOutcome {
    /// 新摘要已提交。
    Committed,
    /// 未产生新摘要。
    Skipped,
    /// 压缩失败。
    Failed,
    /// 压缩已取消。
    Cancelled,
}

/// 回合结算状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    /// 正常完成。
    Completed,
    /// 运行失败。
    Failed,
    /// 回合被中断。
    Interrupted,
}

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub(crate) enum Event<'a> {
    SessionStart,
    UserPromptSubmit {
        prompt: &'a str,
    },
    PreToolUse {
        tool_name: &'a str,
        arguments: &'a str,
    },
    PostToolUse {
        tool_name: &'a str,
        output: &'a str,
    },
    PermissionRequest {
        summary: &'a str,
    },
    PreCompact {
        trigger: CompactTrigger,
    },
    PostCompact {
        trigger: CompactTrigger,
        outcome: CompactOutcome,
    },
    SubagentStart {
        agent_path: &'a str,
    },
    SubagentStop {
        agent_path: &'a str,
        outcome: TurnStatus,
    },
    Stop {
        final_message: &'a str,
    },
    Interrupt,
    TurnEnd {
        outcome: TurnStatus,
    },
}

impl Event<'_> {
    pub(crate) fn encode(&self, context: &HookContext<'_>) -> Result<Vec<u8>, serde_json::Error> {
        #[derive(Serialize)]
        struct Input<'a> {
            session_id: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            turn_id: Option<u64>,
            cwd: &'a Path,
            #[serde(flatten)]
            payload: &'a Event<'a>,
        }

        let input = Input {
            session_id: context.session_id,
            turn_id: context.turn_id,
            cwd: context.policy.workspace_root(),
            payload: self,
        };
        let mut buffer = Payload(Vec::new());
        serde_json::to_writer(&mut buffer, &input)?;
        Ok(buffer.0)
    }
}

// 超限时拒绝整个事件，防止插件将半截参数判断为有效输入。
struct Payload(Vec<u8>);

impl std::io::Write for Payload {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        const MAX_INPUT_BYTES: usize = 4 * 1024 * 1024;
        if buf.len() > MAX_INPUT_BYTES - self.0.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
