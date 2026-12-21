//! 提问工具的输入解析、宿主交互与结果格式化。

use std::collections::HashSet;

use serde::Deserialize;
use tool::{
    PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistryBuilder, ToolSpec,
};

use crate::{AskQuestion, AskUserOutcome, PendingQuestion, QuestionKind};

const ASK_USER_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["questions"],
  "properties": {
    "questions": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "required": ["id", "prompt", "questionType"],
        "properties": {
          "id": { "type": "string" },
          "prompt": { "type": "string" },
          "questionType": { "type": "string", "enum": ["single", "multiple", "text"] },
          "options": { "type": "array", "items": { "type": "string" } }
        }
      }
    }
  }
}"#;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AskUserArgs {
    questions: Vec<RawQuestion>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawQuestion {
    id: String,
    prompt: String,
    question_type: String,
    #[serde(default)]
    options: Option<Vec<String>>,
}

/// 交给宿主托管本次提问，等待答复期间保持请求可撤回。
pub trait AskUserPort: Send + Sync {
    /// 根据本次调用身份托管 `pending` 并驱动 `wait`，将交付的结果返回工具。
    ///
    /// `wait` 返回 `None` 时回合已取消且没有已交付的结果，应撤回挂起项。
    /// 若无法展示，释放 `pending` 会让等待端收到 [`AskUserOutcome::Unavailable`]。
    /// 返回的错误文本会交给模型，避免包含原始题目和答复。
    fn ask(
        &self,
        ctx: &ToolContext<'_>,
        pending: PendingQuestion,
        wait: impl Future<Output = Option<AskUserOutcome>> + Send,
    ) -> impl Future<Output = Result<AskUserOutcome, String>> + Send;
}

/// 注册串行的 `ask_user`。工具接管共享端口，每次调用从上下文确定发起会话。
pub fn register_ask_user_tool(builder: &mut ToolRegistryBuilder, port: impl AskUserPort + 'static) {
    builder.register(AskUserTool(port));
}

struct AskUserTool<P>(P);

impl<P: AskUserPort> Tool for AskUserTool<P> {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "ask_user",
            description: "Ask the user one or more structured questions (single choice, multiple choice, or free text) and wait for their reply.",
            parameters_schema_json: ASK_USER_SCHEMA,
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
            let questions = match parse_and_validate_questions(arguments_json) {
                Ok(q) => q,
                Err(msg) => return ToolOutcome::err(msg),
            };

            let (pending, wait) = PendingQuestion::new(ctx.call_id(), questions, ctx.cancel());
            match self.0.ask(&ctx, pending, wait).await {
                Err(reason) => ToolOutcome::err(reason),
                Ok(AskUserOutcome::Answered(answers)) => {
                    let payload: Vec<serde_json::Value> = answers
                        .into_iter()
                        .map(|a| {
                            serde_json::json!({
                                "questionId": a.id,
                                "values": a.values,
                            })
                        })
                        .collect();
                    match serde_json::to_string(&serde_json::json!({ "answers": payload })) {
                        Ok(json) => ToolOutcome::ok(json),
                        Err(_) => ToolOutcome::err("failed to encode answers"),
                    }
                }
                Ok(AskUserOutcome::Cancelled) => ToolOutcome::err("ask_user cancelled by user"),
                Ok(AskUserOutcome::Unavailable) => {
                    ToolOutcome::err("ask_user unavailable: no interactive subscriber is connected")
                }
            }
        })
    }
}

pub(crate) fn parse_and_validate_questions(
    arguments_json: &str,
) -> Result<Vec<AskQuestion>, &'static str> {
    let parsed: AskUserArgs =
        serde_json::from_str(arguments_json).map_err(|_| "invalid ask_user arguments")?;
    validate_questions(parsed.questions)
}

fn validate_questions(raw: Vec<RawQuestion>) -> Result<Vec<AskQuestion>, &'static str> {
    if raw.is_empty() {
        return Err("ask_user requires at least one question");
    }
    let mut seen_ids: HashSet<&str> = HashSet::with_capacity(raw.len());
    for q in &raw {
        let id = q.id.trim();
        if id.is_empty() {
            return Err("question id must be non-empty");
        }
        if !seen_ids.insert(id) {
            return Err("duplicate question id");
        }
        if q.prompt.trim().is_empty() {
            return Err("question prompt must be non-empty");
        }
    }

    let mut out = Vec::with_capacity(raw.len());
    for q in raw {
        let id = trim_in_place(q.id);
        let prompt = trim_in_place(q.prompt);
        let kind = match q.question_type.as_str() {
            "single" => QuestionKind::Single {
                options: require_non_empty_options(q.options)?,
            },
            "multiple" => QuestionKind::Multiple {
                options: require_non_empty_options(q.options)?,
            },
            "text" => {
                if q.options.is_some() {
                    return Err("text question must not include options");
                }
                QuestionKind::Text
            }
            _ => return Err("unknown questionType"),
        };
        out.push(AskQuestion { id, prompt, kind });
    }
    Ok(out)
}

fn require_non_empty_options(options: Option<Vec<String>>) -> Result<Vec<String>, &'static str> {
    let list: Vec<String> = options
        .unwrap_or_default()
        .into_iter()
        .map(trim_in_place)
        .filter(|o| !o.is_empty())
        .collect();
    if list.is_empty() {
        return Err("choice question requires non-empty options");
    }
    Ok(list)
}

fn trim_in_place(s: String) -> String {
    let trimmed = s.trim();
    if trimmed.len() == s.len() {
        s
    } else {
        trimmed.to_owned()
    }
}
