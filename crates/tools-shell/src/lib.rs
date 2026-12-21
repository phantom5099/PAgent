//! 按本次获准的策略运行 Shell 命令。前台调用等待退出，后台调用返回归当前会话所有的任务 ID。
//! 后台任务可以跨回合运行。读取只返回快照，停止任务或关闭会话才会释放跟踪名额。

mod buffer;
mod exec;
mod jobs;

#[cfg(test)]
mod tests;

use std::{path::Path, sync::Arc};

use exec::{ExecuteCommandTool, ReadJobOutputTool, StopJobTool};
use jobs::ShellJobManager;
use tool::ToolRegistryBuilder;

const JOBS_SUBDIR: &str = "jobs";

/// 注册 `execute_command`、`read_job_output` 和 `stop_job`，共享一个任务管理器。
///
/// 传入宿主数据根目录，长输出由工具保存在其 `jobs/` 子目录。启动和停止串行调度，
/// 读输出可以并行。只有所属会话可读取或停止任务，会话关闭时回收其进程和日志。
pub fn register_shell_tools(builder: &mut ToolRegistryBuilder, data_dir: impl AsRef<Path>) {
    let manager = Arc::new(ShellJobManager::new(data_dir.as_ref().join(JOBS_SUBDIR)));
    builder
        .register(ExecuteCommandTool::new(Arc::clone(&manager)))
        .register(ReadJobOutputTool::new(Arc::clone(&manager)))
        .register(StopJobTool::new(manager));
}
