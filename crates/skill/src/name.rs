//! 目录发现和按名读取共用的技能名称规则。

use std::fmt;

use crate::error::SkillError;

const MAX_SKILL_NAME_LEN: usize = 64;

/// 精确匹配技能的名称，区分大小写。
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SkillName(String);

impl SkillName {
    /// 去除首尾空白后保留 1 至 64 个 Unicode 标量值。路径分隔符、`..` 或控制字符导致 [`SkillError::InvalidName`]。
    pub fn parse(raw: &str) -> Result<Self, SkillError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(SkillError::InvalidName {
                reason: "skill name must be non-empty".to_owned(),
            });
        }
        if trimmed.chars().count() > MAX_SKILL_NAME_LEN {
            return Err(SkillError::InvalidName {
                reason: format!("skill name exceeds {MAX_SKILL_NAME_LEN} characters"),
            });
        }
        if trimmed.contains('/')
            || trimmed.contains('\\')
            || trimmed.contains("..")
            || trimmed.chars().any(char::is_control)
        {
            return Err(SkillError::InvalidName {
                reason: "skill name must not contain path separators, '..', or control characters"
                    .to_owned(),
            });
        }
        Ok(Self(trimmed.to_owned()))
    }

    /// 返回底层只读字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SkillName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
