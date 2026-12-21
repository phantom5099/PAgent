//! 四项读取工具按宿主权限访问文件。三项修改工具预检路径并声明所需沙箱模式。
//! 写入按本次获准策略复检，单个文件使用原子替换。多文件补丁失败时可能已有部分修改生效。

mod patch;
mod read;
mod write;

#[cfg(test)]
mod tests;

use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

use patch::ApplyPatchTool;
use read::{GlobFilesTool, GrepSearchTool, ListDirTool, ReadFileTool};
use tempfile::NamedTempFile;
use tool::{ToolOutcome, ToolRegistryBuilder};
use write::{EditFileTool, WriteFileTool};

/// 一次注册读取、列目录、文件匹配、文本搜索、覆盖、精确编辑和补丁工具。
///
/// 路径相对于本次调用的工作区解析。读取可并行，修改串行调度。
/// 补丁只在提交前响应取消，开始提交后会继续处理，直至完成或遇到错误。
pub fn register_fs_tools(builder: &mut ToolRegistryBuilder) {
    builder
        .register(ReadFileTool)
        .register(ListDirTool)
        .register(GlobFilesTool)
        .register(GrepSearchTool)
        .register(WriteFileTool)
        .register(EditFileTool)
        .register(ApplyPatchTool);
}

fn resolve_path(cwd: &Path, raw: &str) -> PathBuf {
    let candidate = Path::new(raw);
    if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        cwd.join(candidate)
    }
}

async fn run_blocking_outcome<F>(f: F) -> ToolOutcome
where
    F: FnOnce() -> Result<String, String> + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(Ok(text)) => ToolOutcome::ok(text),
        Ok(Err(msg)) => ToolOutcome::err(msg),
        Err(err) => ToolOutcome::err(format!("fs worker failed: {err}")),
    }
}

/// 在同一目录写完并同步临时文件，再替换目标，避免读者看到半写内容。
fn atomic_write_file(target: &Path, data: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| format!("target '{}' has no parent directory", target.display()))?;
    fs::create_dir_all(parent)
        .map_err(|err| format!("failed to create directory '{}': {err}", parent.display()))?;
    let mut temp = NamedTempFile::new_in(parent).map_err(|err| {
        format!(
            "failed to create temp file in '{}': {err}",
            parent.display()
        )
    })?;
    temp.write_all(data).map_err(|err| {
        format!(
            "failed to write temp file for '{}': {err}",
            target.display()
        )
    })?;
    temp.as_file()
        .sync_all()
        .map_err(|err| format!("failed to fsync '{}': {err}", target.display()))?;
    temp.persist(target).map_err(|err| {
        format!(
            "failed to atomically replace '{}': {}",
            target.display(),
            err.error
        )
    })?;
    Ok(())
}
