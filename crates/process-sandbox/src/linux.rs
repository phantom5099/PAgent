//! Linux 通过 Bubblewrap 以只读根目录为基础，按策略挂载可写目录并选择是否隔离网络。

use std::process::{Command, Stdio};

use crate::{
    child::{ConfinedChild, spawn_wrapped_command},
    error::ProcessSandboxError,
    types::{Enforcement, ProcessNetwork, ProcessPolicy, RestrictedMode, SpawnSpec},
};

pub(crate) fn spawn_linux_confined(
    spec: &SpawnSpec,
    policy: &ProcessPolicy,
) -> Result<ConfinedChild, ProcessSandboxError> {
    if !has_bwrap() {
        return Err(ProcessSandboxError::Unavailable {
            reason: "bubblewrap (bwrap) is required for restricted execution on Linux".to_owned(),
        });
    }

    let mut args = vec![
        "--die-with-parent".to_owned(),
        "--unshare-user-try".to_owned(),
        "--unshare-pid".to_owned(),
    ];
    if policy.network == ProcessNetwork::Disabled {
        args.push("--unshare-net".to_owned());
    }

    // 先遮蔽宿主 /tmp，避免只读进程通过默认临时目录写入宿主文件。
    args.extend([
        "--ro-bind".to_owned(),
        "/".to_owned(),
        "/".to_owned(),
        "--dev".to_owned(),
        "/dev".to_owned(),
        "--proc".to_owned(),
        "/proc".to_owned(),
        "--tmpfs".to_owned(),
        "/tmp".to_owned(),
    ]);

    match &policy.mode {
        RestrictedMode::ReadOnly => {
            // 若 cwd 位于宿主 /tmp 子目录下，被 --tmpfs /tmp 遮蔽后需以只读方式重新绑定以保证 --chdir 成功
            if spec.cwd.starts_with("/tmp") {
                let cwd_str = spec.cwd.to_string_lossy().into_owned();
                args.push("--ro-bind".to_owned());
                args.push(cwd_str.clone());
                args.push(cwd_str);
            }
        }
        RestrictedMode::WorkspaceWrite { writable_roots } => {
            for root in writable_roots {
                if root.exists() {
                    let text = root.to_string_lossy().into_owned();
                    args.push("--bind".to_owned());
                    args.push(text.clone());
                    args.push(text);
                }
            }
        }
    }

    args.push("--chdir".to_owned());
    args.push(spec.cwd.to_string_lossy().into_owned());
    args.push("--".to_owned());
    args.push(spec.program.clone());
    args.extend(spec.args.iter().cloned());

    spawn_wrapped_command("bwrap", &args, spec, &[], Enforcement::Full, None)
}

fn has_bwrap() -> bool {
    Command::new("bwrap")
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}
