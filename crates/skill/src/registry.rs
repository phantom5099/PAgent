//! 合并全局与项目技能。列表、全文和提示词共用名称解析与目录范围检查。

use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
};

use crate::{error::SkillError, frontmatter::parse_frontmatter, name::SkillName};

const PROJECT_DIR_NAME: &str = ".pagent";
const SKILLS_DIR_NAME: &str = "skills";
const SKILL_FILE_NAME: &str = "SKILL.md";
const MAX_FRONTMATTER_BYTES: u64 = 16 * 1024;
const MAX_SKILL_BYTES: usize = 256 * 1024;

/// 选择本次查询扫描的目录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SkillScope {
    /// 仅全局技能目录（`<data_dir>/skills`）。
    Global,
    /// 全局 + 指定工作区（`<cwd>/.pagent/skills`，同名项目技能覆盖全局）。
    Workspace(PathBuf),
}

/// 同名覆盖后实际选中的文件来源。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkillSource {
    /// 全局配置目录。
    Global,
    /// 当前项目工作区。
    Project,
}

impl SkillSource {
    /// 返回用于目录展示的 `global` 或 `project`。
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Project => "project",
        }
    }
}

/// 单个已发现技能包的元数据摘要。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillSummary {
    /// 技能唯一名称。
    pub name: SkillName,
    /// 技能简短描述。
    pub description: String,
    /// 扫描时规范化的文件路径。需要原文时用技能名重新查询，以便复检目录范围。
    pub skill_path: PathBuf,
    /// 生效来源（全局或项目覆盖）。
    pub source: SkillSource,
}

struct DiscoveredSkill {
    description: String,
    skill_path: PathBuf,
    scope_root: PathBuf,
    source: SkillSource,
}

/// 保存数据根目录。查询同步访问磁盘，异步应用可将调用移入阻塞线程池。
#[derive(Clone, Debug)]
pub struct SkillRegistry {
    data_dir: PathBuf,
}

impl SkillRegistry {
    /// 绑定数据根目录。查询时自动追加 `skills` 子目录。
    #[must_use]
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
        }
    }

    /// 按名称列出有效技能。传入工作区根目录即可同时查询项目与全局来源。
    ///
    /// 目录缺失视为空。目录读取出错时，若另一个来源扫描成功则保留可用结果，
    /// 否则返回 [`SkillError::Io`]。单个文件头不可读只跳过该条目。
    ///
    /// ```
    /// use skill::{SkillRegistry, SkillScope, SkillSource};
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let data = tempfile::tempdir()?;
    /// let workspace = tempfile::tempdir()?;
    /// let global = data.path().join("skills/review");
    /// let project = workspace.path().join(".pagent/skills/team");
    /// std::fs::create_dir_all(&global)?;
    /// std::fs::create_dir_all(&project)?;
    /// std::fs::write(global.join("SKILL.md"), "# Global")?;
    /// std::fs::write(project.join("SKILL.md"), "---\nname: review\n---\n# Team")?;
    ///
    /// let registry = SkillRegistry::new(data.path());
    /// let scope = SkillScope::Workspace(workspace.path().to_owned());
    /// // 全局目录名和项目文件头都给出 review，项目文件位于 team 目录。
    /// let selected = registry.list_skills(&scope)?;
    /// assert_eq!(selected.len(), 1);
    /// assert_eq!(selected[0].source, SkillSource::Project);
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_skills(&self, scope: &SkillScope) -> Result<Vec<SkillSummary>, SkillError> {
        Ok(self
            .discover_effective(scope)?
            .into_iter()
            .map(|(name, item)| SkillSummary {
                name,
                description: item.description,
                skill_path: item.skill_path,
                source: item.source,
            })
            .collect())
    }

    /// 直接按名称读取当前生效的完整 UTF-8 Markdown，包括文件头，无需预先列目录。
    ///
    /// 未找到或复检发现路径越界时返回 [`SkillError::NotFound`]。超过 256 KiB
    /// 返回 [`SkillError::TooLarge`]，扫描、读取或全文解码失败可返回 [`SkillError::Io`]。
    pub fn read_skill_body(
        &self,
        scope: &SkillScope,
        name: &SkillName,
    ) -> Result<String, SkillError> {
        let mut map = self.discover_effective(scope)?;
        let Some(entry) = map.remove(name) else {
            return Err(SkillError::NotFound {
                name: name.as_str().to_owned(),
            });
        };
        // 发现后目录项可能被替换，打开前再次核对所属目录。
        let canon = fs::canonicalize(&entry.skill_path).map_err(|source| SkillError::Io {
            context: "canonicalize SKILL.md",
            source,
        })?;
        if !canon.starts_with(&entry.scope_root) {
            return Err(SkillError::NotFound {
                name: name.as_str().to_owned(),
            });
        }
        read_bounded_utf8(&canon, name.as_str(), MAX_SKILL_BYTES)
    }

    /// 生成只含名称、来源和简介的工作区提示词段。目录为空或扫描失败时返回 `None`。
    ///
    /// 需要区分空目录和 I/O 故障时，请用 [`Self::list_skills`]。
    #[must_use]
    pub fn format_prompt_catalog(&self, cwd: &Path) -> Option<String> {
        let by_name = match self.discover_effective(&SkillScope::Workspace(cwd.to_path_buf())) {
            Ok(map) => map,
            Err(err) => {
                tracing::warn!(
                    module = "skill",
                    error = %err,
                    "failed to discover skills for prompt catalog; omitting section"
                );
                return None;
            }
        };
        if by_name.is_empty() {
            return None;
        }
        let mut lines = Vec::with_capacity(by_name.len() + 2);
        lines.push("## Available Skills".to_owned());
        lines.push(
            "Call `use_skill` with the skill `name` to load its full instructions when relevant."
                .to_owned(),
        );
        for (name, item) in by_name {
            if item.description.is_empty() {
                lines.push(format!("- `{name}` ({})", item.source.as_str()));
            } else {
                lines.push(format!(
                    "- `{name}` ({}): {}",
                    item.source.as_str(),
                    item.description
                ));
            }
        }
        Some(lines.join("\n"))
    }

    /// 唯一有效技能集发现入口：按 `Global -> Project` 顺序扫描与覆盖；存在其余可读源时对单源故障告警降级，无任何可读源时返回真实错误。
    fn discover_effective(
        &self,
        scope: &SkillScope,
    ) -> Result<BTreeMap<SkillName, DiscoveredSkill>, SkillError> {
        let mut by_name: BTreeMap<SkillName, DiscoveredSkill> = BTreeMap::new();
        let global_dir = self.data_dir.join(SKILLS_DIR_NAME);
        let global_res = scan_skills_dir(
            &self.data_dir,
            &global_dir,
            SkillSource::Global,
            &mut by_name,
        );

        match scope {
            SkillScope::Global => {
                global_res?;
                Ok(by_name)
            }
            SkillScope::Workspace(cwd) => {
                let project_dir = cwd.join(PROJECT_DIR_NAME).join(SKILLS_DIR_NAME);
                let project_res =
                    scan_skills_dir(cwd, &project_dir, SkillSource::Project, &mut by_name);
                match (global_res, project_res) {
                    (Ok(_), Ok(_)) => Ok(by_name),
                    (Ok(ScanStatus::Scanned), Err(err)) => {
                        tracing::warn!(
                            module = "skill",
                            source = SkillSource::Project.as_str(),
                            error = %err,
                            "project skills directory failed; continuing with global skills"
                        );
                        Ok(by_name)
                    }
                    (Err(err), Ok(ScanStatus::Scanned)) => {
                        tracing::warn!(
                            module = "skill",
                            source = SkillSource::Global.as_str(),
                            error = %err,
                            "global skills directory failed; continuing with project skills"
                        );
                        Ok(by_name)
                    }
                    (Err(err), _) | (_, Err(err)) => Err(err),
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanStatus {
    Absent,
    Scanned,
}

fn canonicalize_optional_dir(
    path: &Path,
    context: &'static str,
) -> Result<Option<PathBuf>, SkillError> {
    match fs::canonicalize(path) {
        Ok(p) => Ok(Some(p)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(SkillError::Io { context, source }),
    }
}

fn scan_skills_dir(
    scope_anchor: &Path,
    base_dir: &Path,
    source: SkillSource,
    out: &mut BTreeMap<SkillName, DiscoveredSkill>,
) -> Result<ScanStatus, SkillError> {
    let Some(canon_anchor) = canonicalize_optional_dir(scope_anchor, "canonicalize scope anchor")?
    else {
        return Ok(ScanStatus::Absent);
    };
    let Some(canon_base) = canonicalize_optional_dir(base_dir, "canonicalize skills directory")?
    else {
        return Ok(ScanStatus::Absent);
    };
    // 拒绝 `.pagent` 或 `.pagent/skills` 本身通过软链/联接逃逸出作用域锚点目录
    if !canon_base.starts_with(&canon_anchor) {
        tracing::warn!(
            module = "skill",
            source = source.as_str(),
            "ignoring skills directory escaping its scope anchor via symlink"
        );
        return Ok(ScanStatus::Absent);
    }

    let entries = match fs::read_dir(&canon_base) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(ScanStatus::Absent),
        Err(source) => {
            return Err(SkillError::Io {
                context: "read skills directory",
                source,
            });
        }
    };

    let mut dirs: Vec<(String, PathBuf)> = Vec::new();
    for entry_res in entries {
        let entry = match entry_res {
            Ok(entry) => entry,
            Err(err) => {
                tracing::warn!(
                    module = "skill",
                    source = source.as_str(),
                    error = %err,
                    "failed to iterate entry in skills directory; skipping entry"
                );
                continue;
            }
        };
        let path = entry.path();
        // 拒绝越出当前技能根目录的符号链接目录
        let Ok(canon_entry) = fs::canonicalize(&path) else {
            continue;
        };
        if !canon_entry.starts_with(&canon_base) || !canon_entry.is_dir() {
            continue;
        }
        let dir_name = entry.file_name().to_string_lossy().into_owned();
        dirs.push((dir_name, canon_entry));
    }
    dirs.sort_by(|a, b| a.0.cmp(&b.0));

    for (dir_name, dir_path) in dirs {
        let raw_skill_path = dir_path.join(SKILL_FILE_NAME);
        let Ok(canon_skill) = fs::canonicalize(&raw_skill_path) else {
            continue;
        };
        if !canon_skill.starts_with(&canon_base) || !canon_skill.is_file() {
            continue;
        }
        let Ok(head) = read_head_valid_utf8(&canon_skill, MAX_FRONTMATTER_BYTES) else {
            tracing::warn!(
                module = "skill",
                dir = %dir_name,
                "skipping SKILL.md with invalid UTF-8 or unreadable content"
            );
            continue;
        };
        let fm = parse_frontmatter(&head);
        let raw_name = fm.name.as_deref().unwrap_or(&dir_name);
        let Ok(name) = SkillName::parse(raw_name) else {
            continue;
        };
        out.insert(
            name,
            DiscoveredSkill {
                description: fm.description.unwrap_or_default(),
                skill_path: canon_skill,
                scope_root: canon_base.clone(),
                source,
            },
        );
    }
    Ok(ScanStatus::Scanned)
}

/// 严格校验文件头部 UTF-8 合法性（仅容忍 `max_bytes` 截断导致末尾残缺多字节序列，拒绝真实损坏/二进制文件）。
fn read_head_valid_utf8(path: &Path, max_bytes: u64) -> Result<String, std::io::Error> {
    let file = fs::File::open(path)?;
    let mut buf = Vec::new();
    file.take(max_bytes).read_to_end(&mut buf)?;
    match String::from_utf8(buf) {
        Ok(valid) => Ok(valid),
        Err(err) => {
            let utf8_err = err.utf8_error();
            let hit_budget = u64::try_from(err.as_bytes().len()).unwrap_or(0) == max_bytes;
            if hit_budget && utf8_err.error_len().is_none() {
                let valid_up_to = utf8_err.valid_up_to();
                let mut raw = err.into_bytes();
                raw.truncate(valid_up_to);
                String::from_utf8(raw)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    utf8_err,
                ))
            }
        }
    }
}

fn read_bounded_utf8(path: &Path, name: &str, max_bytes: usize) -> Result<String, SkillError> {
    let file = fs::File::open(path).map_err(|source| SkillError::Io {
        context: "open SKILL.md",
        source,
    })?;
    let limit = u64::try_from(max_bytes)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    let mut buf = Vec::new();
    file.take(limit)
        .read_to_end(&mut buf)
        .map_err(|source| SkillError::Io {
            context: "read SKILL.md",
            source,
        })?;
    if buf.len() > max_bytes {
        return Err(SkillError::TooLarge {
            name: name.to_owned(),
            max_bytes,
        });
    }
    String::from_utf8(buf).map_err(|err| SkillError::Io {
        context: "decode SKILL.md UTF-8",
        source: std::io::Error::new(std::io::ErrorKind::InvalidData, err),
    })
}
