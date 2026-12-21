//! `pagent` Rust SDK 黑盒契约测试（验证公开运行时装配、配置错误退出码 `78` 与只读会话查询入口）。

use std::fs;

use pagent::{
    RuntimeAssemblyError, assemble_runtime, load_app_config,
    models::LlmError,
    sessions::{CreateSessionInput, PermissionMode, SessionLocator, WorkspacePath},
    skills::{SkillName, SkillScope, SkillSource},
};
use tempfile::tempdir;

#[tokio::test]
async fn sdk_assemble_runtime_validates_config_exit_codes_and_drives_public_session_queries() {
    let dir = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(
        dir.path().join("config.yaml"),
        "defaultModel: deepseek/deepseek-flash\ncompactionModel: openai/gpt-5.4\n",
    )
    .unwrap();
    let cfg = load_app_config(Some(dir.path())).unwrap();
    let rt = assemble_runtime(&cfg).unwrap();
    assert_eq!(rt.data_dir().root(), dir.path());
    assert_eq!(Some(rt.default_model()), cfg.default_model());

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = rt
        .hub()
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "SDK Session".to_owned(),
            model: rt.default_model().to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd.clone(), meta.session_id);
    let skill_dir = ws.path().join(".pagent").join("skills").join("lint");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: lint\ndescription: Lint workspace\n---\nRun clippy",
    )
    .unwrap();
    let scope = SkillScope::Workspace(ws.path().to_path_buf());
    let listed = rt.skills().list_skills(&scope).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].source, SkillSource::Project);
    let body = rt
        .skills()
        .read_skill_body(&scope, &SkillName::parse("lint").unwrap())
        .unwrap();
    assert!(body.ends_with("Run clippy"));

    let sessions = rt.sessions().list(&cwd).unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].model, rt.default_model());
    assert_eq!(rt.sessions().read_ui_turns(&locator).unwrap().len(), 0);
    assert_eq!(rt.checkpoints(&locator).list().await.unwrap().len(), 0);
    rt.hub().shutdown_all().await;

    fs::write(
        dir.path().join("hooks.yaml"),
        "hooks:\n  - event: unknown_event\n    command: echo hi\n",
    )
    .unwrap();
    let hook_err = assemble_runtime(&cfg).err().unwrap();
    assert!(matches!(hook_err, RuntimeAssemblyError::Hooks { .. }));
    assert_eq!(hook_err.exit_code(), 78);
    fs::remove_file(dir.path().join("hooks.yaml")).unwrap();

    for (expected_field, model) in [
        ("defaultModel", "unknown-startup-model"),
        ("compactionModel", "unknown-compaction-model"),
    ] {
        fs::write(
            dir.path().join("config.yaml"),
            format!("{expected_field}: {model}\n"),
        )
        .unwrap();
        let bad_cfg = load_app_config(Some(dir.path())).unwrap();
        let err = assemble_runtime(&bad_cfg).err().unwrap();
        assert!(matches!(
            &err,
            RuntimeAssemblyError::InvalidConfiguredModel {
                field,
                source: LlmError::ModelNotFound { model_id },
            } if *field == expected_field && model_id == model
        ));
        assert_eq!(err.exit_code(), 78);
    }
}
