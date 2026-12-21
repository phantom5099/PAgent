//! macOS Seatbelt（`sandbox-exec`）进程沙箱实现（`(allow file-read*)` 读不限制，仅允许私有临时目录与显式可写根）。

use std::{
    path::Path,
    process::{Command, Stdio},
};

use crate::{
    child::{ConfinedChild, spawn_wrapped_command},
    error::ProcessSandboxError,
    types::{Enforcement, ProcessNetwork, ProcessPolicy, RestrictedMode, SpawnSpec},
};

pub(crate) fn spawn_darwin_confined(
    spec: &SpawnSpec,
    policy: &ProcessPolicy,
) -> Result<ConfinedChild, ProcessSandboxError> {
    if !has_sandbox_exec() {
        return Err(ProcessSandboxError::Unavailable {
            reason: "sandbox-exec is required for restricted execution on macOS".to_owned(),
        });
    }

    // 独占私有临时目录，杜绝 ReadOnly 模式写入宿主共享 /tmp 或 /private/tmp
    let temp_dir = tempfile::Builder::new()
        .prefix("pagent-sbx-")
        .tempdir()
        .map_err(|source| ProcessSandboxError::Io {
            context: "create private sandbox temp dir",
            source,
        })?;
    let profile = build_seatbelt_profile(policy, temp_dir.path());
    let temp_str = temp_dir.path().to_string_lossy().into_owned();
    let extra_env = [
        ("TMPDIR", temp_str.as_str()),
        ("TEMP", temp_str.as_str()),
        ("TMP", temp_str.as_str()),
    ];

    let mut args = Vec::with_capacity(spec.args.len() + 4);
    args.push("-p".to_owned());
    args.push(profile);
    args.push("--".to_owned());
    args.push(spec.program.clone());
    args.extend(spec.args.iter().cloned());

    spawn_wrapped_command(
        "sandbox-exec",
        &args,
        spec,
        &extra_env,
        Enforcement::Full,
        Some(temp_dir),
    )
}

fn build_seatbelt_profile(policy: &ProcessPolicy, private_temp: &Path) -> String {
    let mut writable = vec![
        "/dev/null".to_owned(),
        private_temp.to_string_lossy().into_owned(),
    ];
    if let Ok(canon_temp) = std::fs::canonicalize(private_temp) {
        writable.push(canon_temp.to_string_lossy().into_owned());
    }
    match &policy.mode {
        RestrictedMode::ReadOnly => {}
        RestrictedMode::WorkspaceWrite { writable_roots } => {
            for root in writable_roots {
                writable.push(root.to_string_lossy().into_owned());
            }
        }
    }

    let mut subpaths = String::new();
    for root in writable {
        let escaped = root.replace('\\', "\\\\").replace('"', "\\\"");
        subpaths.push_str("(subpath \"");
        subpaths.push_str(&escaped);
        subpaths.push_str("\") ");
    }

    let network_rule = match policy.network {
        ProcessNetwork::Disabled => "(deny network*)",
        ProcessNetwork::Enabled => "(allow network*)",
    };

    format!(
        "(version 1)\n(deny default)\n(allow process*)\n(allow sysctl-read)\n(allow file-read*)\n(allow file-write* {subpaths})\n{network_rule}"
    )
}

fn has_sandbox_exec() -> bool {
    Command::new("which")
        .arg("sandbox-exec")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}
