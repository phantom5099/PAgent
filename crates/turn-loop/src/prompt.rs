//! 在回合开局组装并冻结环境信息、项目规则和扩展段落。

mod rules;

use std::path::Path;

use session::WorkspacePath;

const BASE_SYSTEM_PROMPT: &str = "You are PAgent, a helpful and precise AI coding assistant.";

/// 在回合开局借用当前工作区，每个来源在阻塞池生成一个可选段落。
pub type PromptContributor = Box<dyn Fn(&Path) -> Option<String> + Send + Sync>;

/// 按基础身份、环境、项目规则和扩展段落的顺序组装本回合系统提示词。
pub(crate) fn build_frozen_system_prompt(
    cwd: &WorkspacePath,
    contributors: &[PromptContributor],
) -> String {
    let mut sections = vec![
        BASE_SYSTEM_PROMPT.to_owned(),
        format!(
            "## Environment\n- Workspace: {}\n- OS: {}",
            cwd.as_str(),
            std::env::consts::OS
        ),
    ];

    if let Some(rules_section) = rules::load_project_rules(cwd) {
        sections.push(rules_section);
    }

    for contributor in contributors {
        if let Some(section) = contributor(cwd.as_path()) {
            let trimmed = section.trim();
            if !trimmed.is_empty() {
                if trimmed.len() == section.len() {
                    sections.push(section);
                } else {
                    sections.push(trimmed.to_owned());
                }
            }
        }
    }

    sections.join("\n\n")
}
