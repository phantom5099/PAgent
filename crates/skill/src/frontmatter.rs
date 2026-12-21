//! 只提取完整文件头中的顶层单行名称与简介。

/// 从 `SKILL.md` 头部 `--- ... ---` 提取的元数据。
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SkillFrontmatter {
    pub(crate) name: Option<String>,
    pub(crate) description: Option<String>,
}

/// 解析 `SKILL.md` 顶部可选 YAML frontmatter 中的顶层 `name` 与 `description` 字段（剥离 UTF-8 BOM，忽略缩进嵌套键）。
pub(crate) fn parse_frontmatter(raw: &str) -> SkillFrontmatter {
    let raw = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let mut lines = raw.lines();
    let Some(first) = lines.next() else {
        return SkillFrontmatter::default();
    };
    if first.trim() != "---" {
        return SkillFrontmatter::default();
    }

    let mut meta = SkillFrontmatter::default();
    for line in lines {
        let trimmed = line.trim();
        if trimmed == "---" {
            return meta;
        }
        // 跳过空行、注释行与缩进子键（仅解析顶层 name / description）
        if trimmed.is_empty()
            || trimmed.starts_with('#')
            || line.starts_with(' ')
            || line.starts_with('\t')
        {
            continue;
        }
        let Some((key, val)) = line.split_once(':') else {
            continue;
        };
        let key = key.trim();
        if key != "name" && key != "description" {
            continue;
        }
        let val = unquote_scalar(val.trim());
        if val.is_empty() {
            continue;
        }
        if key == "name" {
            meta.name = Some(val.to_owned());
        } else {
            meta.description = Some(val.to_owned());
        }
    }
    // 未遇到闭合分隔符时不采纳半截 frontmatter
    SkillFrontmatter::default()
}

fn unquote_scalar(raw: &str) -> &str {
    let bytes = raw.as_bytes();
    if bytes.len() >= 2
        && ((bytes.first() == Some(&b'"') && bytes.last() == Some(&b'"'))
            || (bytes.first() == Some(&b'\'') && bytes.last() == Some(&b'\'')))
    {
        raw.get(1..raw.len().saturating_sub(1)).unwrap_or("").trim()
    } else {
        raw
    }
}
