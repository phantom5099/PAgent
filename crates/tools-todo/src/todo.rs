//! 校验整份清单，并在已排除回滚记录的历史中逆序查找最近一次可解析的写入。

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use session::{SessionLocator, SessionReader, UiTurnItemView};
use tool::{
    PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistryBuilder, ToolSpec,
};

const TODO_WRITE_NAME: &str = "todo_write";

const TODO_WRITE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["todos"],
  "properties": {
    "todos": {
      "type": "array",
      "items": {
        "type": "object",
        "required": ["id", "content", "status"],
        "properties": {
          "id": { "type": "string" },
          "content": { "type": "string" },
          "status": { "type": "string", "enum": ["pending", "in_progress", "completed"] }
        }
      }
    }
  }
}"#;

const TODO_READ_SCHEMA: &str = r#"{
  "type": "object",
  "properties": {}
}"#;

/// 模型提交和转录保存的状态使用同一组取值。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TodoStatus {
    Pending,
    InProgress,
    Completed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TodoItem {
    id: String,
    content: String,
    status: TodoStatus,
}

#[derive(Serialize, Deserialize)]
struct TodoListPayload {
    todos: Vec<TodoItem>,
}

/// 注册串行全量更新和可并行读取。只读句柄由读取工具接管，调用时确定会话。
///
/// 有效历史中没有清单时，`todo_read` 返回 `{"todos":[]}`。取消或历史读取失败会返回工具错误。
pub fn register_todo_tools(builder: &mut ToolRegistryBuilder, reader: SessionReader) {
    builder
        .register(TodoWriteTool)
        .register(TodoReadTool { reader });
}

#[derive(Clone, Copy, Debug, Default)]
struct TodoWriteTool;

impl Tool for TodoWriteTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: TODO_WRITE_NAME,
            description: "Replace the current session todo list with the complete updated list of tasks.",
            parameters_schema_json: TODO_WRITE_SCHEMA,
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
        PreparedCall::plain(move |_ctx| async move {
            match encode_validated_todo_args(arguments_json) {
                Ok(json) => ToolOutcome::ok(json),
                Err(msg) => ToolOutcome::err(msg),
            }
        })
    }
}

struct TodoReadTool {
    reader: SessionReader,
}

impl Tool for TodoReadTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "todo_read",
            description: "Read the latest valid (non-rolled-back) todo list from the session transcript.",
            parameters_schema_json: TODO_READ_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        _arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("todo_read cancelled");
            }
            let locator =
                match SessionLocator::parse(ctx.cwd(), ctx.root_session_id(), ctx.session_id()) {
                    Ok(locator) => locator,
                    Err(err) => return ToolOutcome::err(err.to_string()),
                };
            let reader = self.reader.clone();

            let mut read_task =
                tokio::task::spawn_blocking(move || read_latest_todos_json(&reader, &locator));

            let read_res = tokio::select! {
                biased;
                () = ctx.cancel().cancelled() => return ToolOutcome::err("todo_read cancelled"),
                res = &mut read_task => res,
            };

            match read_res {
                Ok(Ok(json)) => ToolOutcome::ok(json),
                Ok(Err(err)) => ToolOutcome::err(err),
                Err(err) => ToolOutcome::err(format!("todo_read task failed: {err}")),
            }
        })
    }
}

pub(crate) fn encode_validated_todo_args(arguments_json: &str) -> Result<String, String> {
    let parsed: TodoListPayload = serde_json::from_str(arguments_json)
        .map_err(|err| format!("invalid todo_write arguments: {err}"))?;
    let validated = validate_todos(parsed.todos)?;
    serde_json::to_string(&TodoListPayload { todos: validated })
        .map_err(|err| format!("failed to encode todo list: {err}"))
}

fn read_latest_todos_json(
    reader: &SessionReader,
    locator: &SessionLocator,
) -> Result<String, String> {
    let turns = reader
        .read_ui_turns(locator)
        .map_err(|e| format!("failed to read todos: {e}"))?;
    let mut latest = Vec::new();
    'outer: for turn in turns.iter().rev() {
        for item in turn.items.iter().rev() {
            match item {
                UiTurnItemView::ToolResult {
                    call_id: _,
                    name,
                    output,
                } => {
                    if name == TODO_WRITE_NAME
                        && let Ok(payload) = serde_json::from_str::<TodoListPayload>(output)
                    {
                        latest = payload.todos;
                        break 'outer;
                    }
                }
                UiTurnItemView::UserMessage { .. }
                | UiTurnItemView::Reasoning { .. }
                | UiTurnItemView::AssistantMessage { .. }
                | UiTurnItemView::ToolCall { .. }
                | UiTurnItemView::Summary { .. } => {}
            }
        }
    }
    serde_json::to_string(&TodoListPayload { todos: latest })
        .map_err(|err| format!("failed to encode todo list: {err}"))
}

fn validate_todos(items: Vec<TodoItem>) -> Result<Vec<TodoItem>, String> {
    let mut seen: HashSet<&str> = HashSet::with_capacity(items.len());
    for item in &items {
        let id = item.id.trim();
        if id.is_empty() {
            return Err("todo item id must be non-empty".to_owned());
        }
        if !seen.insert(id) {
            return Err(format!("duplicate todo item id '{id}'"));
        }
        if item.content.trim().is_empty() {
            return Err(format!("todo item '{id}' content must be non-empty"));
        }
    }
    let out = items
        .into_iter()
        .map(|item| TodoItem {
            id: trim_in_place(item.id),
            content: trim_in_place(item.content),
            status: item.status,
        })
        .collect();
    Ok(out)
}

fn trim_in_place(s: String) -> String {
    let trimmed = s.trim();
    if trimmed.len() == s.len() {
        s
    } else {
        trimmed.to_owned()
    }
}
