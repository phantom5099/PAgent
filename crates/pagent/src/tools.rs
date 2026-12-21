//! 每个运行时依次注册各模块的工具组，调用者身份由回合传入。

pub(crate) mod ask_user;

use std::{path::Path, sync::Arc};

use agent::WeakSessionHub;
use mcp::{McpManager, register_mcp_tools};
use session::SessionReader;
use skill::{SkillRegistry, register_skill_tools};
use subagent::register_subagent_tools;
use tool::ToolRegistry;
use tools_browser::register_browser_tools;
use tools_fs::register_fs_tools;
use tools_shell::register_shell_tools;
use tools_todo::register_todo_tools;
use tools_web::{WebConfig, register_web_tools};

use crate::config::read_env_value;

pub(crate) fn assemble_tools(
    data_dir: &Path,
    web: &WebConfig,
    hub: WeakSessionHub,
    reader: SessionReader,
    skills: Arc<SkillRegistry>,
    mcp: Arc<McpManager>,
) -> ToolRegistry {
    let mut builder = ToolRegistry::builder();
    register_fs_tools(&mut builder);
    register_shell_tools(&mut builder, data_dir);
    register_web_tools(&mut builder, web, read_env_value);
    register_browser_tools(&mut builder);
    register_mcp_tools(&mut builder, mcp);
    register_skill_tools(&mut builder, skills);
    register_subagent_tools(&mut builder, hub.clone());
    ask_user::register(&mut builder, hub);
    register_todo_tools(&mut builder, reader);
    builder.build()
}
