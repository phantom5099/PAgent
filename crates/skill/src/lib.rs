//! 用工作区根目录查找生效的技能，项目同名技能优先。
//!
//! [`SkillRegistry::list_skills`] 返回摘要，[`SkillRegistry::read_skill_body`] 按名称读取全文。
//! 两者独立扫描磁盘。只需要提示词时，用 [`SkillRegistry::format_prompt_catalog`] 生成简短索引。

mod error;
mod frontmatter;
mod name;
mod registry;
mod tool;

#[cfg(test)]
mod tests;

pub use error::SkillError;
pub use name::SkillName;
pub use registry::{SkillRegistry, SkillScope, SkillSource, SkillSummary};
pub use tool::register_skill_tools;
