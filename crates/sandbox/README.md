# 文件写入、进程隔离和网络访问边界（`sandbox`）

## 模块职责

`approval` 根据会话权限和本次工具的需求判断是否需要用户确认，会话和回合引擎处理答复。`sandbox` 提供落实执行策略的接口。文件工具调用它计算写入所需的最低模式并在提交前复检路径，Shell 工具和钩子通过它启动进程，宿主网络工具通过它检查访问目标。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 定义单次执行策略，按有效模式选择进程隔离方式。 |
| `src/boundary.rs` | 计算工作区可写根，逐段解析路径，推导所需模式并复检落盘位置。 |
| `src/ssrf.rs` | 分类 IP 地址、检查字面地址和 DNS 解析结果。 |
| `src/error.rs` | 保留文件系统或进程隔离错误的来源，区分无可用沙箱的情况。 |
| `src/tests.rs` | 验证多目标写入、只读拒绝和内网地址拦截。 |
| `Cargo.toml` | 约束对底层进程隔离库的依赖。 |

## 类型定义诠释

- `SandboxMode` 的权限从低到高依次为只读、工作区写、完全访问。
- `ExecutionPolicy` 绑定工作区根、文件模式和 `NetworkAccess`。完全访问会直接启动进程，策略中的联网能力也随之开放。
- `SandboxError` 表达无效路径、写入越界、底层 I/O 和进程隔离错误。`IpSafety` 和 `SsrfError` 分别说明地址分类与网络校验失败原因。

## 对外提供入口

### 文件和进程

文件工具在阻塞线程上完成路径解析与写入检查。预检只确定权限需求，执行时再按获准的策略检查。

文件检查、策略和进程启动的公开签名如下。

```text
pub fn canonicalize_for_write(path: &Path) -> Result<PathBuf, SandboxError>
pub fn required_write_mode(cwd: &Path, targets: &[PathBuf]) -> Result<SandboxMode, SandboxError>
pub fn recheck_write_target_before_write(
    policy: &ExecutionPolicy,
    target: &Path,
) -> Result<PathBuf, SandboxError>

impl ExecutionPolicy {
    pub fn new(root: &Path, mode: SandboxMode, network: NetworkAccess) -> Self
    pub const fn mode(&self) -> SandboxMode
    pub const fn network(&self) -> NetworkAccess
    pub fn workspace_root(&self) -> &Path
}

pub fn spawn_process(
    spec: &SpawnSpec,
    policy: &ExecutionPolicy,
    session_id: &str,
) -> Result<ConfinedChild, SandboxError>
```

例如 `tools-fs/src/write.rs` 先用工作区解析文件名，避免相对路径落到宿主进程的当前目录。

```rust
let raw = resolve_path(&cwd, &path);
let canonical = canonicalize_for_write(&raw).map_err(|err| err.to_string())?;
change.check(&canonical)?;
let required = required_write_mode(&cwd, std::slice::from_ref(&canonical))
    .map_err(|err| err.to_string())?;
```

获准后，该工具把原路径和预检结果带到提交阶段。即使复检后仍在允许范围内，目标改变也会中止写入。

```rust
let target = recheck_write_target_before_write(&policy, &raw)
    .map_err(|err| err.to_string())?;
if target != canonical {
    return Err("file target changed after planning".to_owned());
}
```

### 网络地址

网络工具在处理 URL 和实际建立连接时分别调用地址校验入口。

地址分类与解析的公开签名如下。

```text
pub fn classify_ip(ip: IpAddr) -> IpSafety
pub fn check_literal_ip_host(host: &str) -> Result<(), SsrfError>
pub async fn resolve_and_verify_host(host: &str, port: u16) -> Result<Vec<SocketAddr>, SsrfError>
```

`SandboxError::is_unavailable` 表示缺少平台支持或隔离运行器。`SsrfError::is_policy_block` 在地址被拦截或解析结果为空时返回 `true`，DNS 查询本身失败时返回 `false`。诊断中可用 `SandboxMode::as_str` 显示模式名。

## 核心能力设计

### 只读会话为什么也能批准一次写入

文件工具的读取不受 `SandboxMode` 限制。写入时，只读策略拒绝全部目标，工作区写策略允许工作区根和平台临时目录内的目标。一旦有文件越界，整批操作需要完全访问。只读会话批准写项目文件时，回合引擎把单次工作区写策略交给这份执行计划。会话原有的只读策略保持不变。

路径解析先展开符号链接，再消解父目录引用。末端可以尚不存在。预检、提交复检和进程隔离共用可写根的规范化过程，无法解析根时返回错误。`required_write_mode` 直接比较传入的规范化目标，避免按当前磁盘结构误判补丁先删文件再创建同名目录的计划。复检只返回路径，后续写入仍由工具负责。

### 进程联网与宿主联网

`spawn_process` 根据文件模式选择直接启动或受限启动。受限启动时，它把可写范围和网络限制一起交给 `process-sandbox`。Windows 将临时文件重定向到进程私有目录，跳过对宿主全局临时目录的授权。禁网时返回 `Enforcement::Partial`，受限令牌本身无法阻断联网。

宿主的 HTTP 客户端在进程沙箱之外运行。即使获准联网，`tools-web` 和 HTTP MCP 仍会对请求地址和重定向目标预检字面 IP。域名的预检成功只表示尚未命中字面地址限制。建连时解析结果为空或含任一被拦截地址，整组拒绝。连接器应直接使用通过检查的地址，避免二次解析拿到不同结果。

## 数据所有权

- `ExecutionPolicy::new` 借用工作区路径并保存自有的 `PathBuf`，便于把策略移交给阻塞线程或后台进程。
- `required_write_mode` 只借用文件工具的操作计划，返回枚举值。文件工具继续持有原始目标，供提交前比对。
- `recheck_write_target_before_write` 借用策略和路径，将规范化后的 `PathBuf` 移交给实际写入方。`spawn_process` 借用进程参数与策略，把子进程句柄交给调用者管理。
- DNS 查询返回自有地址列表，HTTP 解析器可直接移动其迭代器给连接器，无需保留主机名借用。

## 决策记录

1. 将文件与进程的边界管理集中在沙箱模块，操作系统差异封装在 `process-sandbox`。
2. 工具与钩子共用一个波次的基础策略，运行中的进程保留自己的执行快照。
3. 文件和进程统一采用单次模式提权。文件操作根据整批规范化目标计算所需模式，不追加临时可写目录。
