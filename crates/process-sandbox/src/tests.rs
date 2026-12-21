#[cfg(windows)]
use std::fs;
use std::{collections::BTreeMap, io::Read};

use tempfile::tempdir;

#[cfg(windows)]
use crate::{
    spawn_confined,
    types::{ProcessNetwork, ProcessPolicy, RestrictedMode},
};
use crate::{
    spawn_unconfined,
    types::{
        DenialAttribution, Enforcement, SpawnSpec, StdinMode, WINDOWS_STATUS_DLL_INIT_FAILED,
        attribute_exit,
    },
};

#[test]
fn attribute_exit_prioritizes_runner_failure_before_sandbox_denial() {
    assert_eq!(
        attribute_exit(0, "permission denied", Enforcement::Full),
        DenialAttribution::Normal
    );
    assert_eq!(
        attribute_exit(
            1,
            "bwrap: setting up uid map: Permission denied",
            Enforcement::Full
        ),
        DenialAttribution::RunnerFailure
    );
    if cfg!(windows) {
        assert_eq!(
            attribute_exit(WINDOWS_STATUS_DLL_INIT_FAILED, "", Enforcement::Partial),
            DenialAttribution::RunnerFailure
        );
    }
    assert_eq!(
        attribute_exit(1, "Access is denied.", Enforcement::Partial),
        DenialAttribution::SandboxDenied
    );
    assert_eq!(
        attribute_exit(1, "fatal: not a git repository", Enforcement::Full),
        DenialAttribution::Normal
    );
}

#[test]
fn unconfined_spawn_executes_command_and_captures_stdout() {
    let dir = tempdir().unwrap();
    #[cfg(windows)]
    let spec = SpawnSpec {
        program: "cmd.exe".to_owned(),
        args: vec!["/C".to_owned(), "echo pagent-ok".to_owned()],
        cwd: dir.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    };
    #[cfg(not(windows))]
    let spec = SpawnSpec {
        program: "sh".to_owned(),
        args: vec!["-c".to_owned(), "echo pagent-ok".to_owned()],
        cwd: dir.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    };

    let mut child = spawn_unconfined(&spec).unwrap();
    let mut out = String::new();
    child
        .take_stdout()
        .unwrap()
        .read_to_string(&mut out)
        .unwrap();
    let code = child.wait_exit_code().unwrap();
    assert_eq!(code, 0);
    assert!(out.contains("pagent-ok"));
}

#[cfg(windows)]
#[test]
fn windows_read_only_sandbox_allows_reads_and_blocks_writes_outside_temp() {
    let ws = tempdir().unwrap();
    let outside = tempdir().unwrap();
    let probe_file = ws.path().join("readable.txt");
    fs::write(&probe_file, "visible-content").unwrap();
    let forbidden_target = outside.path().join("blocked.txt");

    let policy = ProcessPolicy {
        mode: RestrictedMode::ReadOnly,
        network: ProcessNetwork::Disabled,
        session_id: "test-sess-ro".to_owned(),
    };

    // 读不限制：只读模式下应可顺利读取工作区文件
    let read_spec = SpawnSpec {
        program: "cmd.exe".to_owned(),
        args: vec![
            "/C".to_owned(),
            format!("type \"{}\"", probe_file.display()),
        ],
        cwd: ws.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    };
    let mut reader = spawn_confined(&read_spec, &policy).unwrap();
    assert_eq!(reader.enforcement(), Enforcement::Partial);
    let mut read_out = String::new();
    reader
        .take_stdout()
        .unwrap()
        .read_to_string(&mut read_out)
        .unwrap();
    assert_eq!(reader.wait_exit_code().unwrap(), 0);
    assert!(read_out.contains("visible-content"));

    // 写受限：只读模式下向外部目录写入必须被 OS 拦截且文件不得被创建
    let write_spec = SpawnSpec {
        program: "cmd.exe".to_owned(),
        args: vec![
            "/C".to_owned(),
            format!("echo hacked > \"{}\"", forbidden_target.display()),
        ],
        cwd: ws.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    };
    let mut writer = spawn_confined(&write_spec, &policy).unwrap();
    let mut err_text = String::new();
    writer
        .take_stderr()
        .unwrap()
        .read_to_string(&mut err_text)
        .unwrap();
    let code = writer.wait_exit_code().unwrap();
    assert_ne!(code, 0);
    assert!(!forbidden_target.exists());
    assert_eq!(
        attribute_exit(code, &err_text, writer.enforcement()),
        DenialAttribution::SandboxDenied
    );
}

#[cfg(windows)]
#[test]
fn windows_workspace_write_allows_workspace_and_temp_but_blocks_outside() {
    let ws = tempdir().unwrap();
    let outside = tempdir().unwrap();
    let inside_target = ws.path().join("allowed.txt");
    let outside_target = outside.path().join("denied.txt");

    let policy = ProcessPolicy {
        mode: RestrictedMode::WorkspaceWrite {
            writable_roots: vec![ws.path().to_path_buf(), std::env::temp_dir()],
        },
        network: ProcessNetwork::Disabled,
        session_id: "test-sess-ww".to_owned(),
    };

    // 工作区内写入与私有 %TEMP% 写入均必须成功
    let ok_spec = SpawnSpec {
        program: "cmd.exe".to_owned(),
        args: vec![
            "/C".to_owned(),
            format!(
                "echo ok > \"{}\" && echo tmp > \"%TEMP%\\pagent_probe.txt\"",
                inside_target.display()
            ),
        ],
        cwd: ws.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    };
    let mut ok_child = spawn_confined(&ok_spec, &policy).unwrap();
    assert_eq!(ok_child.wait_exit_code().unwrap(), 0);
    assert!(fs::read_to_string(&inside_target).unwrap().contains("ok"));

    // 工作区外写入必须被 OS 拦截
    let deny_spec = SpawnSpec {
        program: "cmd.exe".to_owned(),
        args: vec![
            "/C".to_owned(),
            format!("echo nope > \"{}\"", outside_target.display()),
        ],
        cwd: ws.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    };
    let mut deny_child = spawn_confined(&deny_spec, &policy).unwrap();
    let mut err_text = String::new();
    deny_child
        .take_stderr()
        .unwrap()
        .read_to_string(&mut err_text)
        .unwrap();
    let code = deny_child.wait_exit_code().unwrap();
    assert_ne!(code, 0);
    assert!(!outside_target.exists());
    assert_eq!(
        attribute_exit(code, &err_text, deny_child.enforcement()),
        DenialAttribution::SandboxDenied
    );
}
