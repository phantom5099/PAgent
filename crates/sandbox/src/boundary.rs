//! 文件预检和提交复检共用工作区及临时目录的边界。两次检查之间的目标一致性由写入方核对。

use std::{
    collections::VecDeque,
    ffi::OsString,
    fs,
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};

use crate::{ExecutionPolicy, SandboxError, SandboxMode};

const MAX_SYMLINK_DEPTH: usize = 32;

/// 工作区写模式仅允许工作区和平台临时目录。文件预检、落盘复检与进程隔离共用相同结果。
pub(super) fn writable_roots(root: &Path) -> Result<Vec<PathBuf>, SandboxError> {
    [root, std::env::temp_dir().as_path()]
        .into_iter()
        .map(canonicalize_for_write)
        .collect()
}

/// 从文件工具预检得到的规范化目标计算整批操作的最低模式。
/// 补丁可能先删除文件再创建同名目录，因此这里仅解析可写根，直接比较传入的目标。
/// 任一目标越界就返回 [`SandboxMode::FullAccess`]，全部在界内或目标为空时
/// 返回 [`SandboxMode::WorkspaceWrite`]。返回值是权限需求，不授予写入权限。
pub fn required_write_mode(cwd: &Path, targets: &[PathBuf]) -> Result<SandboxMode, SandboxError> {
    let roots = writable_roots(cwd)?;
    if targets.iter().all(|path| is_contained_in_any(path, &roots)) {
        Ok(SandboxMode::WorkspaceWrite)
    } else {
        Ok(SandboxMode::FullAccess)
    }
}

enum OwnedComponent {
    Prefix(OsString),
    RootDir,
    CurDir,
    ParentDir,
    Normal(OsString),
}

/// 返回写入目标的绝对路径，允许末端尚未创建。相对路径以进程当前目录为基准。
///
/// 按路径顺序展开符号链接（含悬空链接）再处理 `..`。空路径或展开超过 32 个链接
/// 返回 [`SandboxError::InvalidPath`]，文件系统检查失败返回 [`SandboxError::Io`]。
pub fn canonicalize_for_write(path: &Path) -> Result<PathBuf, SandboxError> {
    if path.as_os_str().is_empty() {
        return Err(SandboxError::InvalidPath {
            path: path.to_path_buf(),
            reason: "path must not be empty".to_owned(),
        });
    }

    let abs = if path.is_absolute() {
        strip_windows_verbatim(path.to_path_buf())
    } else {
        let cwd = std::env::current_dir().map_err(|source| SandboxError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        strip_windows_verbatim(cwd).join(path)
    };

    let mut queue = VecDeque::new();
    push_path_components_back(&abs, &mut queue);

    let mut resolved = PathBuf::new();
    let mut symlinks_followed = 0usize;

    while let Some(comp) = queue.pop_front() {
        match comp {
            OwnedComponent::Prefix(p) => resolved.push(p),
            OwnedComponent::RootDir => resolved.push(std::path::MAIN_SEPARATOR_STR),
            OwnedComponent::CurDir => {}
            OwnedComponent::ParentDir => {
                // 所有前驱软链已在入栈前展开完毕，此时 pop 严格等价 OS 解析顺序
                resolved.pop();
            }
            OwnedComponent::Normal(seg) => {
                resolved.push(&seg);
                match fs::symlink_metadata(&resolved) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        symlinks_followed += 1;
                        if symlinks_followed > MAX_SYMLINK_DEPTH {
                            return Err(SandboxError::InvalidPath {
                                path: path.to_path_buf(),
                                reason: "too many levels of symbolic links".to_owned(),
                            });
                        }
                        let link_target =
                            fs::read_link(&resolved).map_err(|source| SandboxError::Io {
                                path: resolved.clone(),
                                source,
                            })?;
                        let clean_target = strip_windows_verbatim(link_target);
                        resolved.pop();
                        if clean_target.is_absolute() {
                            resolved.clear();
                        }
                        prepend_path_components(&clean_target, &mut queue);
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(source) => {
                        return Err(SandboxError::Io {
                            path: resolved,
                            source,
                        });
                    }
                }
            }
        }
    }

    // 对最终已存在路径再跑一次 canonicalize 归一化盘符大小写与短文件名；未创建路径保持逐组件规范化结果
    match fs::canonicalize(&resolved) {
        Ok(canon) => Ok(strip_windows_verbatim(canon)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(strip_windows_verbatim(resolved)),
        Err(source) => Err(SandboxError::Io {
            path: resolved,
            source,
        }),
    }
}

/// 在写入前按生效策略重新解析原目标。只读或工作区写入越界时返回 [`SandboxError::OutOfBounds`]。
///
/// 成功时调用方应将返回路径与预检目标比对，一致后使用返回路径写入。
/// 该检查不持有文件句柄，不能保证后续打开文件时路径仍未变化。
#[must_use = "use the returned canonicalized path for writing to avoid TOCTOU and symlink mismatch"]
pub fn recheck_write_target_before_write(
    policy: &ExecutionPolicy,
    target: &Path,
) -> Result<PathBuf, SandboxError> {
    let canon = canonicalize_for_write(target)?;
    match policy.mode() {
        SandboxMode::FullAccess => Ok(canon),
        SandboxMode::ReadOnly => Err(SandboxError::OutOfBounds { path: canon }),
        SandboxMode::WorkspaceWrite => {
            let roots = writable_roots(policy.workspace_root())?;
            if is_contained_in_any(&canon, &roots) {
                Ok(canon)
            } else {
                Err(SandboxError::OutOfBounds { path: canon })
            }
        }
    }
}

fn push_path_components_back(path: &Path, queue: &mut VecDeque<OwnedComponent>) {
    for comp in path.components() {
        queue.push_back(to_owned_component(comp));
    }
}

fn prepend_path_components(path: &Path, queue: &mut VecDeque<OwnedComponent>) {
    let items: Vec<OwnedComponent> = path.components().map(to_owned_component).collect();
    for item in items.into_iter().rev() {
        queue.push_front(item);
    }
}

fn to_owned_component(comp: Component<'_>) -> OwnedComponent {
    match comp {
        Component::Prefix(p) => OwnedComponent::Prefix(p.as_os_str().to_os_string()),
        Component::RootDir => OwnedComponent::RootDir,
        Component::CurDir => OwnedComponent::CurDir,
        Component::ParentDir => OwnedComponent::ParentDir,
        Component::Normal(s) => OwnedComponent::Normal(s.to_os_string()),
    }
}

fn is_contained_in_any(target: &Path, roots: &[PathBuf]) -> bool {
    roots.iter().any(|root| path_starts_with(target, root))
}

fn path_starts_with(target: &Path, root: &Path) -> bool {
    if cfg!(windows) {
        let t = target.to_string_lossy().to_ascii_lowercase();
        let r = root.to_string_lossy().to_ascii_lowercase();
        let r_trimmed = r.trim_end_matches(['\\', '/']);
        if t == r_trimmed {
            return true;
        }
        t.strip_prefix(r_trimmed)
            .is_some_and(|rest| rest.starts_with('\\') || rest.starts_with('/'))
    } else {
        target.starts_with(root)
    }
}

fn strip_windows_verbatim(path: PathBuf) -> PathBuf {
    if !cfg!(windows) {
        return path;
    }
    let text = path.to_string_lossy();
    if let Some(stripped) = text.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{stripped}"));
    }
    if let Some(stripped) = text.strip_prefix(r"\\?\") {
        return PathBuf::from(stripped);
    }
    path
}
