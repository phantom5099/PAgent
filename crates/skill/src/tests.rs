use std::fs;

use tempfile::tempdir;

use crate::{SkillError, SkillName, SkillRegistry, SkillScope, SkillSource};

#[test]
fn workspace_skill_overrides_global_and_rejects_traversal_names() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();

    let global_dir = data.path().join("skills").join("review");
    fs::create_dir_all(&global_dir).unwrap();
    fs::write(
        global_dir.join("SKILL.md"),
        "---\nname: review\ndescription: Global review\n---\n# Global Body",
    )
    .unwrap();

    let project_dir = ws.path().join(".pagent").join("skills").join("review");
    fs::create_dir_all(&project_dir).unwrap();
    fs::write(
        project_dir.join("SKILL.md"),
        "---\nname: review\ndescription: Project review\n---\n# Project Body",
    )
    .unwrap();

    let registry = SkillRegistry::new(data.path());
    let scope = SkillScope::Workspace(ws.path().to_path_buf());
    let listed = registry.list_skills(&scope).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name.as_str(), "review");
    assert_eq!(listed[0].description, "Project review");
    assert_eq!(listed[0].source, SkillSource::Project);

    // 三条入口（list_skills / format_prompt_catalog / read_skill_body）对覆盖结果严格一致
    let catalog = registry.format_prompt_catalog(ws.path()).unwrap();
    assert!(catalog.contains("review"));
    assert!(catalog.contains("Project review"));
    let body = registry
        .read_skill_body(&scope, &SkillName::parse("review").unwrap())
        .unwrap();
    assert!(body.contains("# Project Body"));

    assert!(matches!(
        SkillName::parse("../secret"),
        Err(SkillError::InvalidName { .. })
    ));
}

#[test]
fn broken_project_skills_dir_still_keeps_global_skills_consistent_across_registry_entries() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();

    let global_dir = data.path().join("skills").join("lint");
    fs::create_dir_all(&global_dir).unwrap();
    fs::write(
        global_dir.join("SKILL.md"),
        "---\nname: lint\ndescription: Global lint guide\n---\n# Global Lint Body",
    )
    .unwrap();

    // 将项目 .pagent/skills 故意破坏为普通文件而非目录
    fs::create_dir_all(ws.path().join(".pagent")).unwrap();
    fs::write(ws.path().join(".pagent").join("skills"), "not a directory").unwrap();

    let registry = SkillRegistry::new(data.path());
    let scope = SkillScope::Workspace(ws.path().to_path_buf());
    let name = SkillName::parse("lint").unwrap();

    let catalog = registry.format_prompt_catalog(ws.path()).unwrap();
    assert!(catalog.contains("lint"));
    assert!(catalog.contains("Global lint guide"));

    let listed = registry.list_skills(&scope).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, name);
    assert_eq!(listed[0].source, SkillSource::Global);

    let body = registry.read_skill_body(&scope, &name).unwrap();
    assert!(body.contains("# Global Lint Body"));
}

#[test]
fn broken_sole_source_skills_dir_returns_io_error() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();

    // 全局 skills 路径为普通文件而非目录：SkillScope::Global 必须返回真实 SkillError::Io
    fs::write(data.path().join("skills"), "not a directory").unwrap();
    let registry = SkillRegistry::new(data.path());
    assert!(matches!(
        registry.list_skills(&SkillScope::Global),
        Err(SkillError::Io { .. })
    ));
    // 工作区无 .pagent/skills（Absent）时，全局作为唯一现存源损坏亦必须返回错误
    assert!(matches!(
        registry.list_skills(&SkillScope::Workspace(ws.path().to_path_buf())),
        Err(SkillError::Io { .. })
    ));
}
