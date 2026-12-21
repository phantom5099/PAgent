//! 单文件覆盖与精确替换。等待审批后重新解析路径，并在最新内容上执行替换。

use std::{fs, path::Path};

use sandbox::{canonicalize_for_write, recheck_write_target_before_write, required_write_mode};
use serde::Deserialize;
use tool::{Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolSpec};

use crate::{atomic_write_file, resolve_path, run_blocking_outcome};

const WRITE_FILE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["path", "content"],
  "properties": {
    "path": { "type": "string" },
    "content": { "type": "string" }
  }
}"#;

const EDIT_FILE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["path", "oldString", "newString"],
  "properties": {
    "path": { "type": "string" },
    "oldString": { "type": "string" },
    "newString": { "type": "string" },
    "replaceAll": { "type": "boolean" }
  }
}"#;

#[derive(Deserialize)]
struct WriteFileArgs {
    path: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EditFileArgs {
    path: String,
    old_string: String,
    new_string: String,
    #[serde(default)]
    replace_all: bool,
}

/// 新建或覆盖整份文本。复检目标路径后直接替换，不比较旧文件内容。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteFileTool;

impl Tool for WriteFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write_file",
            description: "Create or overwrite a UTF-8 text file atomically.",
            parameters_schema_json: WRITE_FILE_SCHEMA,
            parallel_safe: false,
            modifies_files: true,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: WriteFileArgs = serde_json::from_str(arguments_json)
                .map_err(|err| ToolOutcome::err(format!("invalid write_file arguments: {err}")))?;
            prepare_file(ctx.cwd(), args.path, Change::Write(args.content)).await
        })
    }
}

/// 精确字符串替换编辑工具（先校验目标匹配，再审批并消费写前规范路径原子覆写）。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct EditFileTool;

impl Tool for EditFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "edit_file",
            description: "Replace exact text occurrences in an existing UTF-8 file.",
            parameters_schema_json: EDIT_FILE_SCHEMA,
            parallel_safe: false,
            modifies_files: true,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: EditFileArgs = serde_json::from_str(arguments_json)
                .map_err(|err| ToolOutcome::err(format!("invalid edit_file arguments: {err}")))?;
            if args.old_string.is_empty() {
                return Err(ToolOutcome::err("edit_file oldString must be non-empty"));
            }
            let change = Change::Edit {
                old: args.old_string,
                new: args.new_string,
                all: args.replace_all,
            };
            prepare_file(ctx.cwd(), args.path, change).await
        })
    }
}

enum Change {
    Write(String),
    Edit { old: String, new: String, all: bool },
}

impl Change {
    fn check(&self, target: &Path) -> Result<(), String> {
        match self {
            Self::Write(_) => Ok(()),
            Self::Edit { old, all, .. } => current_match(target, old, *all).map(|_| ()),
        }
    }

    fn apply(self, target: &Path) -> Result<(String, String), String> {
        match self {
            Self::Write(content) => {
                let summary = format!("wrote {} bytes to '{}'", content.len(), target.display());
                Ok((content, summary))
            }
            Self::Edit { old, new, all } => {
                let (current, count) = current_match(target, &old, all)?;
                let content = current.replacen(&old, &new, count);
                let summary = format!("replaced {count} occurrence(s) in '{}'", target.display());
                Ok((content, summary))
            }
        }
    }
}

async fn prepare_file(
    cwd: &Path,
    path: String,
    change: Change,
) -> Result<PreparedCall<'_>, ToolOutcome> {
    if path.trim().is_empty() {
        return Err(ToolOutcome::err("file path must be non-empty"));
    }
    let cwd = cwd.to_path_buf();
    let (raw, canonical, required, change) = tokio::task::spawn_blocking(move || {
        let raw = resolve_path(&cwd, &path);
        let canonical = canonicalize_for_write(&raw).map_err(|err| err.to_string())?;
        change.check(&canonical)?;
        let required = required_write_mode(&cwd, std::slice::from_ref(&canonical))
            .map_err(|err| err.to_string())?;
        Ok::<_, String>((raw, canonical, required, change))
    })
    .await
    .map_err(|err| ToolOutcome::err(format!("file planning failed: {err}")))?
    .map_err(ToolOutcome::err)?;

    Ok(PreparedCall::new(
        Access::Write { required },
        move |ctx| async move {
            let cancel = ctx.cancel().clone();
            let policy = ctx.into_policy();
            run_blocking_outcome(move || {
                let target = recheck_write_target_before_write(&policy, &raw)
                    .map_err(|err| err.to_string())?;
                if target != canonical {
                    return Err("file target changed after planning".to_owned());
                }
                let (content, summary) = change.apply(&target)?;
                if cancel.is_cancelled() {
                    return Err("file write cancelled".to_owned());
                }
                atomic_write_file(&target, content.as_bytes())?;
                Ok(summary)
            })
            .await
        },
    ))
}

fn current_match(
    target: &Path,
    old_str: &str,
    replace_all: bool,
) -> Result<(String, usize), String> {
    let content = fs::read_to_string(target)
        .map_err(|err| format!("failed to read '{}': {err}", target.display()))?;
    let count = content.matches(old_str).count();
    if count == 0 {
        return Err(format!("oldString not found in '{}'", target.display()));
    }
    if !replace_all && count > 1 {
        return Err(format!(
            "oldString matched {count} times in '{}'; provide more context or set replaceAll=true",
            target.display()
        ));
    }
    Ok((content, count))
}
