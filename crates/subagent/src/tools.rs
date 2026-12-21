//! 在工具执行时解析请求，借助会话中心处理协作，并编码面向模型的结果。

use std::time::Duration;

use agent::{
    AgentDeliveryKind, SessionHub, SpawnSubagentInput, TreeAgentStatus, TreeAgentView, WaitOutcome,
    WeakSessionHub,
};
use serde::{Deserialize, Serialize};
use session::SessionLocator;
use tool::{
    PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistryBuilder, ToolSpec,
};

const DEFAULT_WAIT_TIMEOUT_MS: u64 = 30_000;
const MIN_WAIT_TIMEOUT_MS: u64 = 10;
const MAX_WAIT_TIMEOUT_MS: u64 = 300_000;

const SPAWN_AGENT_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["description", "prompt"],
  "properties": {
    "name": { "type": "string", "description": "Optional sibling-unique short name (1-32 lowercase [a-z0-9-], starting with [a-z], not 'lead')." },
    "description": { "type": "string", "description": "Short description of the delegated task." },
    "prompt": { "type": "string", "description": "Detailed task instructions for the subagent." },
    "model": { "type": "string", "description": "Optional model ID override; inherits caller model when omitted." }
  }
}"#;

const SEND_MESSAGE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["agent", "message"],
  "properties": {
    "agent": { "type": "string", "description": "Target agent full path (e.g. 'lead', 'reviewer', 'reviewer/checker') or session ID within the same tree." },
    "message": { "type": "string", "description": "Message content to deliver." }
  }
}"#;

const LIST_AGENTS_SCHEMA: &str = r#"{
  "type": "object",
  "properties": {
    "path_prefix": { "type": "string", "description": "Optional path prefix filter (e.g. 'reviewer')." }
  }
}"#;

const WAIT_AGENT_SCHEMA: &str = r#"{
  "type": "object",
  "properties": {
    "timeout_ms": { "type": "integer", "minimum": 10, "maximum": 300000, "description": "Maximum milliseconds to wait for inbox activity or user steer (default 30000)." }
  }
}"#;

const INTERRUPT_AGENT_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["agent"],
  "properties": {
    "agent": { "type": "string", "description": "Descendant agent full path or session ID to interrupt." }
  }
}"#;

/// 注册五项协作工具。只保存会话中心的弱引用，执行时无法升级则返回工具错误。
///
/// 只有 `list_agents` 可同波并行。`wait_agent` 超时返回正常结果，取消返回错误。
/// 停止等待不会撤销已经发送的消息或已经启动的子会话。
pub fn register_subagent_tools(builder: &mut ToolRegistryBuilder, hub: WeakSessionHub) {
    builder
        .register(SpawnAgentTool { hub: hub.clone() })
        .register(SendMessageTool { hub: hub.clone() })
        .register(ListAgentsTool { hub: hub.clone() })
        .register(WaitAgentTool { hub: hub.clone() })
        .register(InterruptAgentTool { hub });
}

fn caller(
    weak: &WeakSessionHub,
    ctx: &ToolContext<'_>,
) -> Result<(SessionHub, SessionLocator), ToolOutcome> {
    let hub = weak
        .upgrade()
        .ok_or_else(|| ToolOutcome::err("session hub is shutting down"))?;
    let locator = SessionLocator::parse(ctx.cwd(), ctx.root_session_id(), ctx.session_id())
        .map_err(|err| ToolOutcome::err(err.to_string()))?;
    Ok((hub, locator))
}

fn encode_json<T: Serialize>(value: &T) -> ToolOutcome {
    match serde_json::to_string(value) {
        Ok(json) => ToolOutcome::ok(json),
        Err(err) => ToolOutcome::err(format!("failed to serialize tool response: {err}")),
    }
}

#[derive(Deserialize)]
struct SpawnArgs {
    name: Option<String>,
    description: String,
    prompt: String,
    model: Option<String>,
}

#[derive(Serialize)]
struct SpawnResponse {
    session_id: String,
    full_path: String,
    model: String,
}

struct SpawnAgentTool {
    hub: WeakSessionHub,
}

impl Tool for SpawnAgentTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "spawn_agent",
            description: "Spawn a child subagent under the current session (up to 4 running direct children per parent).",
            parameters_schema_json: SPAWN_AGENT_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("spawn_agent cancelled");
            }
            let args: SpawnArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid spawn_agent arguments: {err}"));
                }
            };
            let (hub, caller) = match caller(&self.hub, &ctx) {
                Ok(h) => h,
                Err(out) => return out,
            };
            let spawn_fut = hub.spawn_subagent(
                &caller,
                SpawnSubagentInput {
                    name: args.name,
                    description: args.description,
                    prompt: args.prompt,
                    model: args.model,
                },
            );
            let res = tokio::select! {
                biased;
                () = ctx.cancel().cancelled() => return ToolOutcome::err("spawn_agent cancelled"),
                res = spawn_fut => res,
            };
            match res {
                Ok(spawned) => encode_json(&SpawnResponse {
                    session_id: spawned.session_id.as_str().to_owned(),
                    full_path: spawned.full_path.as_str().to_owned(),
                    model: spawned.model,
                }),
                Err(err) => ToolOutcome::err(err.to_string()),
            }
        })
    }
}

#[derive(Deserialize)]
struct SendMessageArgs {
    agent: String,
    message: String,
}

#[derive(Serialize)]
struct SendMessageResponse {
    target_path: String,
    target_session_id: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<u64>,
}

struct SendMessageTool {
    hub: WeakSessionHub,
}

impl Tool for SendMessageTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "send_message",
            description: "Send a message to any agent in the same session tree (queues if running, wakes into a new turn if idle).",
            parameters_schema_json: SEND_MESSAGE_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("send_message cancelled");
            }
            let args: SendMessageArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid send_message arguments: {err}"));
                }
            };
            let (hub, caller) = match caller(&self.hub, &ctx) {
                Ok(h) => h,
                Err(out) => return out,
            };
            let send_fut = agent::send_agent_message_from_tool(
                &hub,
                &caller,
                ctx.call_id(),
                &args.agent,
                args.message,
            );
            let res = tokio::select! {
                biased;
                () = ctx.cancel().cancelled() => return ToolOutcome::err("send_message cancelled"),
                res = send_fut => res,
            };
            match res {
                Ok(delivery) => {
                    let (status, turn_id) = match delivery.delivery {
                        AgentDeliveryKind::Queued => ("queued", None),
                        AgentDeliveryKind::Woken { turn_id } => ("woken", Some(turn_id.get())),
                    };
                    encode_json(&SendMessageResponse {
                        target_path: delivery.target_path.as_str().to_owned(),
                        target_session_id: delivery.target_session_id.as_str().to_owned(),
                        status,
                        turn_id,
                    })
                }
                Err(err) => ToolOutcome::err(err.to_string()),
            }
        })
    }
}

#[derive(Deserialize)]
struct ListAgentsArgs {
    path_prefix: Option<String>,
}

#[derive(Serialize)]
struct ListAgentEntry {
    session_id: String,
    full_path: String,
    is_self: bool,
    status: &'static str,
    description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_outcome: Option<&'static str>,
}

#[derive(Serialize)]
struct ListAgentsResponse {
    agents: Vec<ListAgentEntry>,
}

struct ListAgentsTool {
    hub: WeakSessionHub,
}

impl Tool for ListAgentsTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "list_agents",
            description: "List all agents in the current session tree (lead, self, siblings, and descendants) with live status and optional path_prefix filter.",
            parameters_schema_json: LIST_AGENTS_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("list_agents cancelled");
            }
            let args: ListAgentsArgs = if arguments_json.trim().is_empty() {
                ListAgentsArgs { path_prefix: None }
            } else {
                match serde_json::from_str(arguments_json) {
                    Ok(v) => v,
                    Err(err) => {
                        return ToolOutcome::err(format!("invalid list_agents arguments: {err}"));
                    }
                }
            };
            let (hub, caller) = match caller(&self.hub, &ctx) {
                Ok(h) => h,
                Err(out) => return out,
            };
            let list_fut = hub.list_tree_agents(&caller, args.path_prefix.as_deref());
            let res = tokio::select! {
                biased;
                () = ctx.cancel().cancelled() => return ToolOutcome::err("list_agents cancelled"),
                res = list_fut => res,
            };
            match res {
                Ok(entries) => encode_json(&ListAgentsResponse {
                    agents: entries.into_iter().map(map_agent_entry).collect(),
                }),
                Err(err) => ToolOutcome::err(err.to_string()),
            }
        })
    }
}

fn map_agent_entry(entry: TreeAgentView) -> ListAgentEntry {
    ListAgentEntry {
        session_id: entry.session_id.as_str().to_owned(),
        full_path: entry.full_path.as_str().to_owned(),
        is_self: entry.is_self,
        status: match entry.status {
            TreeAgentStatus::Running => "running",
            TreeAgentStatus::Idle => "idle",
        },
        description: entry.description,
        last_outcome: entry
            .last_outcome
            .as_ref()
            .map(session::SettlementKind::as_str),
    }
}

#[derive(Deserialize)]
struct WaitAgentArgs {
    timeout_ms: Option<u64>,
}

#[derive(Serialize)]
struct WaitAgentResponse {
    outcome: &'static str,
}

struct WaitAgentTool {
    hub: WeakSessionHub,
}

pub(crate) fn clamp_wait_timeout(raw_ms: Option<u64>) -> Duration {
    Duration::from_millis(
        raw_ms
            .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS)
            .clamp(MIN_WAIT_TIMEOUT_MS, MAX_WAIT_TIMEOUT_MS),
    )
}

impl Tool for WaitAgentTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "wait_agent",
            description: "Wait for incoming activity in your own inbox (subagent messages, settlement notices, or user steer). Does not return message bodies; they are absorbed on the next step.",
            parameters_schema_json: WAIT_AGENT_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: WaitAgentArgs = if arguments_json.trim().is_empty() {
                WaitAgentArgs { timeout_ms: None }
            } else {
                match serde_json::from_str(arguments_json) {
                    Ok(v) => v,
                    Err(err) => {
                        return ToolOutcome::err(format!("invalid wait_agent arguments: {err}"));
                    }
                }
            };
            let (hub, caller) = match caller(&self.hub, &ctx) {
                Ok(h) => h,
                Err(out) => return out,
            };
            let timeout = clamp_wait_timeout(args.timeout_ms);
            let outcome = match agent::wait_for_input(&hub, &caller, timeout, ctx.cancel()).await {
                WaitOutcome::Input => "input",
                WaitOutcome::Steered => "steered",
                WaitOutcome::TimedOut => "timed_out",
                WaitOutcome::Cancelled => return ToolOutcome::err("wait_agent cancelled"),
            };
            encode_json(&WaitAgentResponse { outcome })
        })
    }
}

#[derive(Deserialize)]
struct InterruptAgentArgs {
    agent: String,
}

#[derive(Serialize)]
struct InterruptAgentResponse {
    interrupted_path: String,
}

struct InterruptAgentTool {
    hub: WeakSessionHub,
}

impl Tool for InterruptAgentTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "interrupt_agent",
            description: "Interrupt a descendant subagent's active turn (only ancestors may call; preserves queued inbox messages).",
            parameters_schema_json: INTERRUPT_AGENT_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("interrupt_agent cancelled");
            }
            let args: InterruptAgentArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid interrupt_agent arguments: {err}"));
                }
            };
            let (hub, caller) = match caller(&self.hub, &ctx) {
                Ok(h) => h,
                Err(out) => return out,
            };
            let interrupt_fut = hub.interrupt_subagent(&caller, &args.agent);
            let res = tokio::select! {
                biased;
                () = ctx.cancel().cancelled() => {
                    return ToolOutcome::err("interrupt_agent cancelled");
                }
                res = interrupt_fut => res,
            };
            match res {
                Ok(path) => encode_json(&InterruptAgentResponse {
                    interrupted_path: path.as_str().to_owned(),
                }),
                Err(err) => ToolOutcome::err(err.to_string()),
            }
        })
    }
}
