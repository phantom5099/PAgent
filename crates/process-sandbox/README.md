# 子进程隔离与回收（`process-sandbox`）

## 模块职责

`sandbox` 根据本次执行策略选择直接启动或受限启动，并在需要时提供规范化的可写根。`process-sandbox` 负责调用操作系统，返回能读写管道、等待退出和请求终止的安全句柄。Shell 工具、钩子和 MCP 本地服务的输入、超时和输出处理各不相同，调用方各自管理这些操作。本模块不读取会话权限，也不发起审批。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 提供统一的进程启动接口，按目标操作系统选择隔离实现。 |
| `src/types.rs` | 定义启动参数、文件与网络限制、隔离强度，以及如何判断进程退出原因。 |
| `src/child.rs` | 管理子进程的输入输出和等待操作，提供可独立持有的进程树终止句柄。 |
| `src/linux.rs` | 检查 Bubblewrap 是否可用，构造挂载与网络隔离参数并启动进程。 |
| `src/darwin.rs` | 根据允许写入的目录和网络策略生成 Seatbelt 规则，通过 `sandbox-exec` 启动进程。 |
| `src/windows.rs` | 协调 Windows 令牌、目录授权和进程启动，报告实际可提供的隔离强度。 |
| `src/windows/token.rs` | 创建受限令牌和能力标识，管理令牌相关的系统句柄与内存。 |
| `src/windows/acl.rs` | 为可写目录配置访问控制和完整性标签，创建受限进程使用的临时目录。 |
| `src/windows/spawn.rs` | 创建进程和标准流管道，控制句柄继承，通过 Job Object 管理进程树。 |
| `src/error.rs` | 将平台启动、隔离准备和子进程操作失败转换成跨平台错误。 |
| `src/tests.rs` | 验证退出原因判定、直接启动，以及 Windows 只读和工作区模式下的访问限制。 |
| `Cargo.toml` | 按目标平台引入 Windows 系统接口，单独配置不安全代码和安全注释检查。 |

## 类型定义诠释

- `SpawnSpec` 给出程序、参数、工作目录、环境覆盖和标准输入模式。`StdinMode::Null` 让子进程读到 EOF，`Piped` 允许父进程写入，例如钩子的 JSON 事件或 MCP 消息。
- `ProcessPolicy` 只表示受限执行。`RestrictedMode::ReadOnly` 没有可写根，`WorkspaceWrite` 带上层计算的目录列表。`ProcessNetwork` 指定是否允许联网，会话标识用于 Windows 工作区授权。
- `ConfinedChild` 持有等待退出所需的系统资源。`ChildKiller` 可另交取消任务使用，等待线程阻塞时仍能请求终止。
- `Enforcement` 表示平台落实所选策略的程度。直接启动也返回 `Full`，仅凭该值无法判断进程是否受限。`DenialAttribution` 是对命令退出原因的推断。

## 对外提供入口

以下摘录启动与管理子进程的公开签名。

```text
pub fn spawn_confined(
    spec: &SpawnSpec,
    policy: &ProcessPolicy,
) -> Result<ConfinedChild, ProcessSandboxError>
pub fn spawn_unconfined(spec: &SpawnSpec) -> Result<ConfinedChild, ProcessSandboxError>

impl ConfinedChild {
    pub const fn enforcement(&self) -> Enforcement
    pub fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>>
    pub fn take_stdout(&mut self) -> Option<Box<dyn Read + Send>>
    pub fn take_stderr(&mut self) -> Option<Box<dyn Read + Send>>
    pub fn killer(&self) -> ChildKiller
    pub fn kill_tree(&mut self) -> Result<(), ProcessSandboxError>
    pub fn wait_exit_code(&mut self) -> Result<i32, ProcessSandboxError>
}

impl ChildKiller {
    pub fn kill_tree(&self) -> Result<(), ProcessSandboxError>
}
```

两种启动入口都同步校验规格。空程序名、程序或参数中的 NUL、无效工作目录和非法环境覆盖返回 `InvalidSpec`。受限启动缺少支持的平台或运行器时返回 `Unavailable`，不会自动重试直接启动。文件或进程操作错误归入 `Io`，Windows 系统调用失败还可能返回 `Os`。

在 `sandbox/src/lib.rs` 中，完全访问的分支直接返回 `spawn_unconfined(spec)` 的结果。其余分支将已经确定的文件和网络边界交给受限入口。

```rust
let proc_policy = ProcessPolicy {
    mode: restricted_mode,
    network,
    session_id: session_id.to_owned(),
};
Ok(spawn_confined(spec, &proc_policy)?)
```

上层工具从 `sandbox` 取得进程句柄。以 `hook/src/process.rs` 的工作线程为例，先通过单次通道把终止守卫交给异步任务，再处理可能阻塞的管道。若接收者已退出，未送达的守卫会在发送侧释放并请求终止。

```rust
if killer_tx.send(KillOnDrop(Some(child.killer()))).is_err() {
    return Err(Failure::Cancelled);
}
exchange(&mut child, &input)
```

## 核心能力设计

### 平台如何执行限制

| 平台 | 文件写入 | 请求禁网时 |
| --- | --- | --- |
| Linux | `bwrap` 先只读挂载根目录、在 `/tmp` 建临时文件系统，再按模式挂载所需目录。 | 使用独立网络命名空间。 |
| macOS | `sandbox-exec` 加载 Seatbelt 规则，允许写入私有临时目录、`/dev/null` 和指定可写目录。 | 拒绝网络操作。 |
| Windows | 使用受限令牌与低完整性级别，按能力 SID 授予目录权限。跳过宿主全局临时目录，重定向 `TEMP`、`TMP` 到私有目录。 | 令牌无法单独阻断联网，报告 `Enforcement::Partial`。 |

Windows 为工作区目录写入可继承的访问控制项和低完整性标签。这些目录设置不会随进程句柄释放而还原。进程创建时先挂起，加入 Job Object 后再恢复主线程，使后续派生的进程也受作业管理。

### 等待、取消与退出归因

`wait_exit_code` 阻塞等待直接子进程。输入写完要关闭写端，标准输出和错误输出需并发排空，避免管道写满导致双方都在等待。后代可能继承管道。Unix 上需要在管道排空期间保留终止进程组的能力时，应像钩子一样先排空再回收直接子进程。

- Unix 使用独立进程组。终止请求先发给整个进程组，失败且尚未回收时再尝试直接子进程。等待成功后标记已回收，后续观察到该标记的终止请求直接返回成功。信号退出没有普通退出码时返回 `1`。
- Windows 终止请求交给 `TerminateJobObject`。等待仅针对直接子进程，返回值保留退出码的 32 位模式。需要主动停止作业时应显式调用 `kill_tree`。

退出归因的公开签名如下。

```text
pub fn attribute_exit(
    exit_code: i32,
    stderr_text: &str,
    _enforcement: Enforcement,
) -> DenialAttribution
```

**退出归因无法证明目标命令执行到了哪一步。** 例如 Linux 启动的是 `bwrap`，即使调用方已经取得进程句柄，它仍可能在运行目标命令前就退出。目标命令也可能在改写文件后自行输出与运行器相同的错误。

`attribute_exit` 对零退出码返回 `Normal`。非零时结合 Windows 状态码和标准错误中的特征文本，先匹配 `RunnerFailure`，再匹配 `SandboxDenied`，其余归入 `Normal`。当前分类不使用隔离强度。`tools-shell` 保留退出码，把前两类作为可能原因提示调用方。`Normal` 也可能是失败，需看退出码。

## 数据所有权

- 启动只借用规格和策略。新进程的句柄以及平台创建的 `TempDir` 由 `ConfinedChild` 持有。各管道只能取走一次，移交后由读写线程关闭，析构时只关闭仍在句柄上的管道。
- Unix 上 `ConfinedChild` 独占 `Child`。终止句柄仅持有进程号和共享的回收标记，因而无需锁住等待线程。直接子进程尚未回收时，析构会尝试终止进程组并阻塞等待直接子进程退出。
- Windows 上两类句柄通过 `Arc` 共享进程和作业。只要仍有 `ChildKiller` 存活，丢弃 `ConfinedChild` 就不会关闭最后一个作业句柄。最后一个作业句柄关闭时，系统按 `KILL_ON_JOB_CLOSE` 终止剩余作业进程。

## 决策记录

1. 将系统接口和平台差异集中在本模块。其余 crate 只依赖安全句柄，无需引入平台 FFI 或放宽 `unsafe_code`。
2. 受限启动和直接启动分设入口，避免缺少运行器时无意中扩大权限。等待和终止使用独立句柄，使超时任务能在另一线程等待退出时发出终止请求。
