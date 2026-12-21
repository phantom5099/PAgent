//! `use_skill` 工具实现（只读无副作用，按需在阻塞线程池加载技能全文）。

use std::sync::Arc;

use serde::Deserialize;
use tool::{
    PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistryBuilder, ToolSpec,
};

use crate::{
    name::SkillName,
    registry::{SkillRegistry, SkillScope},
};

const USE_SKILL_SCHEMA: &str = r#"{"type":"object","properties":{"name":{"type":"string","description":"Name of the skill to load"}},"required":["name"],"additionalProperties":false}"#;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UseSkillArgs {
    name: String,
}

/// 注册可并行的 `use_skill`。模型提供 `name`，工作区取自本次调用。
///
/// 工具在派发阻塞任务前检查取消，任务开始后不再中断同步读取。
pub fn register_skill_tools(builder: &mut ToolRegistryBuilder, registry: Arc<SkillRegistry>) {
    builder.register(UseSkillTool::new(registry));
}

/// 按名称加载全局或工作区 `SKILL.md` 全文的只读工具。
pub(crate) struct UseSkillTool {
    registry: Arc<SkillRegistry>,
}

impl UseSkillTool {
    #[must_use]
    pub(crate) const fn new(registry: Arc<SkillRegistry>) -> Self {
        Self { registry }
    }
}

impl Tool for UseSkillTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "use_skill",
            description: "Load the full Markdown instructions of a discovered skill by name.",
            parameters_schema_json: USE_SKILL_SCHEMA,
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
                return ToolOutcome::err("use_skill cancelled");
            }
            let args: UseSkillArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => return ToolOutcome::err(format!("invalid use_skill arguments: {err}")),
            };
            let name = match SkillName::parse(&args.name) {
                Ok(n) => n,
                Err(err) => return ToolOutcome::err(err.to_string()),
            };
            let scope = SkillScope::Workspace(ctx.cwd().to_path_buf());
            let registry = Arc::clone(&self.registry);
            match tokio::task::spawn_blocking(move || registry.read_skill_body(&scope, &name)).await
            {
                Ok(Ok(body)) => ToolOutcome::ok(body),
                Ok(Err(err)) => ToolOutcome::err(err.to_string()),
                Err(err) => ToolOutcome::err(format!("use_skill worker failed: {err}")),
            }
        })
    }
}
