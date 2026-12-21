# 执行 Shell 命令与管理后台任务（`tools-shell`）

## 模块职责

`tools-shell` 解析命令、管理进程和日志。前台命令通常等待进程退出，后台命令先交付任务 ID，模型可以用它读取输出或停止任务。`turn-loop` 根据 `approval` 的判定决定是否经会话请求用户批准，随后把生效策略交给工具。`sandbox` 按该策略选择进程隔离方式。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 在数据目录下定位 `jobs/`，为命令执行、输出读取和任务停止工具装配同一个任务管理器。 |
| `src/exec.rs` | 解析命令、工作目录和提权请求，执行前台命令，处理取消并格式化命令或后台任务的结果。 |
| `src/jobs.rs` | 按会话预留后台任务名额，跟踪进程和输出，负责读取、停止以及会话关闭后的资源回收。 |
| `src/buffer.rs` | 缓存近期输出，按 UTF-8 字符边界裁剪返回文本。输出超限时写入完整日志，清理时删除指定日志和已空的父目录。 |
| `src/tests.rs` | 验证前后台命令执行、任务名额释放、前后台进程取消和输出文件清理。 |
| `Cargo.toml` | 引入工具、沙箱和异步任务依赖，进程隔离通过沙箱接口完成。 |

## 类型定义诠释

- `RequestedSandboxPermission` 表示模型希望本次采用的模式。`workspace_write` 申请工作区写权限，`full_access` 申请解除进程的文件与网络隔离。实际策略取自执行时的 `ToolContext`。
- `ShellJobManager` 保存各会话的任务记录和待清理日志。`JobSlotReservation` 是启动前的名额，`JobRecord` 绑定任务 ID、所属会话、启动模式和进程树终止句柄。
- `JobStatus` 区分运行中 `Running`、已获得退出码 `Exited` 和等待失败 `Failed`。`JobSnapshot` 是某一刻的状态及输出副本。`OutputBuffer` 维护近期输出、独立的标准错误缓冲和可选日志文件。上述类型均为内部实现。

## 对外提供入口

### 注册签名

```text
pub fn register_shell_tools(builder: &mut ToolRegistryBuilder, data_dir: impl AsRef<Path>)
```

### 宿主调用

传入宿主数据根路径。工具组自行定位 `jobs/`，有长输出时再创建日志。

```rust
use std::path::Path;
use tool::ToolRegistry;

fn shell_tools(data_dir: &Path) -> ToolRegistry {
    let mut builder = ToolRegistry::builder();
    tools_shell::register_shell_tools(&mut builder, data_dir);
    builder.build()
}
```

### 模型调用

| 工具 | 参数示例 | 返回文本 |
| --- | --- | --- |
| `execute_command` | `{"command":"cargo check","cwd":"crates/tool","timeoutMs":60000}` | 前台返回退出码、输出尾部和可用时的日志路径。 |
| `execute_command` | `{"command":"cargo test","background":true,"sandboxPermissions":"workspace_write"}` | 启动成功后返回 `started background job` 和新任务 ID，此时尚无最终退出码。 |
| `read_job_output` | `{"jobId":"job-…","waitMs":2000}` | 运行中返回状态和近期输出，已退出时按前台格式返回结果。 |
| `stop_job` | `{"jobId":"job-…"}` | 终止运行中的进程树并移除记录，成功后返回已停止的 ID。也可用来释放已退出的记录。 |

后两项的 `jobId` 使用启动时取得的完整 ID。只能操作当前会话的任务，根会话也不能凭 ID 读取或停止子会话的任务。未知 ID、归属不符和停止失败均返回工具错误。

## 核心能力设计

### 权限与启动

`ExecuteCommandTool::prepare` 检查命令非空，解析 `cwd` 和可选的 `sandboxPermissions`。`cwd` 缺省为工作区根，也接受相对路径和绝对路径。改变工作目录不会改变策略绑定的工作区。

命令可以调用其他程序，工具无法根据命令文本预知所有写入和联网行为。因此 `execute_command` 始终声明这两项能力，并通过 `Access::Process` 报告本次模式请求。只读和工作区模式下每次调用都要批准。省略 `sandboxPermissions` 时，批准后仍按原策略执行。显式申请 `workspace_write` 可以开放工作区写入，只有 `full_access` 才会解除进程的文件和网络隔离。完全访问会话无需审批，较低的申请也不会收紧已有权限。

获准后，Windows 通过 `cmd.exe /C` 执行，其他平台通过 `/bin/sh -c` 执行，标准输入关闭。Windows 受限令牌无法单独阻断联网，详见 [各平台的隔离方式](../process-sandbox/README.md#平台如何执行限制)。

上述审批针对模型请求的 `execute_command`。用户配置的生命周期脚本由 `hook` 按匹配事件执行，沿用事件的基础策略，不经过本工具，也不会获得命令的单次提权。

### 如何解释命令失败

缺少所需的沙箱运行器时，启动返回 `SANDBOX_UNAVAILABLE`。若受限进程已启动并以非零状态退出，`process-sandbox` 根据退出码和标准错误推测原因。`format_exit_outcome` 将可能的运行器故障或权限拒绝附在输出后。构建脚本可能已改写文件，随后才由其中一个子命令报告权限错误。**重试前应先核实已经发生的变更。** 工具不会自动重跑或提权，新调用须重新判定。

### 前台、后台与取消

1. 前台 `timeoutMs` 默认 60000，范围 1 至 600000 毫秒。取消、超时或执行任务被丢弃时会请求终止进程树。取消或超时后最多再等待收尾 1500 毫秒，返回错误不代表所有清理工作都已结束。
2. 后台任务在获准后、启动前预留名额。每个会话最多跟踪 8 项，包括预留项和自然退出但尚未移除的记录。启动失败或交付 ID 前取消会释放名额并回收已启动的进程。交付后任务可以跨回合运行，前台 `timeoutMs` 不适用。
3. 只有 `read_job_output` 能同波并行。`waitMs` 默认 0，最多 60000 毫秒，等待的是任务结束。等待超时或中途收到取消信号时，工具重新取一次快照，不终止后台任务。查询不会消费输出，也不会释放名额。
4. `stop_job` 等待输出收集结束后移除任务记录，后续查询该 ID 会失败。已保存的日志留到会话关闭或管理器释放。

## 数据所有权

- 三项工具共享一个 `Arc<ShellJobManager>`。执行计划持有命令、参数和目录，启动时把本次策略移入进程任务。后台记录保存所属会话 ID，后续调用借用上下文核对身份。
- 收尾线程独占子进程，先等标准输出与标准错误管道读完，再取退出码，避免遗漏继承管道的后代进程输出。取消路径另持 `ChildKiller`，无需取得正在等待退出的子进程句柄。
- 内存保留最近 256 KiB，返回模型时从最后 16 KiB 字节解码。另存标准错误末尾 32 KiB 供沙箱退出归因。累计输出超过 16 KiB 后尝试把完整输出写入 `<data_dir>/jobs/<session_id>/`，写入失败则只提供内联尾部。
- 未移交的临时日志由 `TempSpill` 清理。回合结束或会话实例空闲卸载时，已交付的后台任务和日志仍归管理器持有。删除会话或调用 `SessionHub::shutdown_all` 时，工具注册表通知管理器按会话 ID 回收进程和日志。最后一个管理器引用释放时清理剩余资源。

## 决策记录

1. 将命令工具与操作系统隔离分开。工具编排前后台任务，隔离规则集中在沙箱。
2. 内存限制输出尾部，长输出另存日志，兼顾模型上下文预算与排查需要。
3. 将 `jobs/` 的位置交给工具组决定，宿主只需提供数据根目录。
4. 权限申请交给回合引擎，前后台统一使用本次获准的策略。命令由执行计划持有，审批展示沿用原调用参数。
5. 按运行时共享工具组。任务按调用者归属和清理，避免会话间混用。
