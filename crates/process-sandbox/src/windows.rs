//! Windows 原生纯 Rust 进程沙箱入口（受限令牌 + 低完整性 + 能力 SID ACL + Job Object）。

mod acl;
mod spawn;
mod token;

use std::{fs, path::Path};

pub(crate) use spawn::{WindowsChildHandle, WindowsChildKiller};

use crate::{
    child::ConfinedChild,
    error::ProcessSandboxError,
    types::{Enforcement, ProcessNetwork, ProcessPolicy, RestrictedMode, SpawnSpec},
};

pub(crate) fn spawn_windows_confined(
    spec: &SpawnSpec,
    policy: &ProcessPolicy,
) -> Result<ConfinedChild, ProcessSandboxError> {
    let temp_sid = token::build_capability_sid(None);
    let temp_dir = acl::create_private_sandbox_temp(&temp_sid)?;

    let mut capability_sids = vec![temp_sid];
    match &policy.mode {
        RestrictedMode::ReadOnly => {}
        RestrictedMode::WorkspaceWrite { writable_roots } => {
            let ws_sid = token::build_capability_sid(Some(&policy.session_id));
            let host_temp = canonical_lowercase(&std::env::temp_dir());
            for root in writable_roots {
                // 严禁递归修改宿主全局 %TEMP% 的 DACL/低完整性标签；受限子进程统一重定向至私有沙箱临时目录
                if !root.is_dir() || canonical_lowercase(root) == host_temp {
                    continue;
                }
                acl::grant_directory_write(root, &ws_sid)?;
            }
            capability_sids.push(ws_sid);
        }
    }

    let restricted_token = token::create_write_restricted_token(&capability_sids)?;
    let temp_str = temp_dir.path().to_string_lossy().into_owned();
    let extra_env = [("TEMP", temp_str.as_str()), ("TMP", temp_str.as_str())];

    // Windows 受限令牌无法单独阻断网络，网络关闭时诚实报告 Partial
    let enforcement = match policy.network {
        ProcessNetwork::Disabled => Enforcement::Partial,
        ProcessNetwork::Enabled => Enforcement::Full,
    };

    spawn::spawn_with_optional_token(
        spec,
        &extra_env,
        Some(&restricted_token),
        enforcement,
        Some(temp_dir),
    )
}

pub(crate) fn spawn_windows_unconfined(
    spec: &SpawnSpec,
) -> Result<ConfinedChild, ProcessSandboxError> {
    spawn::spawn_with_optional_token(spec, &[], None, Enforcement::Full, None)
}

fn canonical_lowercase(path: &Path) -> String {
    let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    resolved.to_string_lossy().to_ascii_lowercase()
}
