# 工具注册与单次执行契约（`tool`）

## 模块职责

工具作者实现 `Tool`，描述模型可以传什么、操作需要哪些资源、获准后如何执行。宿主将工具注册成运行时共享的目录。`turn-loop` 根据各阶段的资源需求安排审批、执行和记录结果。`tool` 不依赖会话存储、模型协议或审批服务。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 定义工具入口、静态能力与返回结果。 |
| `src/registry.rs` | 保持注册顺序，查找实现并通知会话资源回收。 |
| `src/call.rs` | 绑定资源需求和执行闭包，表达结束或下一阶段。 |
| `src/context.rs` | 借出会话身份、调用 ID、工作区、执行策略和取消信号。 |
| `src/tests.rs` | 验证注册顺序、同名替换和静态能力。 |
| `Cargo.toml` | 引入有序映射、沙箱策略和取消令牌。 |

## 类型定义诠释

- `ToolSpec` 中的名称、说明和参数 JSON Schema 供模型选择工具。`parallel_safe` 给出默认并发条件，`modifies_files` 和 `accesses_network` 独立声明写文件和联网能力。实现仍须解析请求并检查业务约束。
- `PreparedCall` 把当前阶段的资源需求和一次性执行闭包放在一起。工具可以在闭包中保留预检过的目标，引擎只需读取资源需求就能发起审批。
- `Access` 补充当前阶段的需求。`Plain` 沿用静态声明，`Write { required }` 表示整批文件的最低模式，`Process { requested }` 表示进程及其可选权限请求，`Network` 和 `ExternalMutation` 补充联网和外部变更。`CallFacts` 合并静态与动态信息，供引擎判断是否需要批准。
- `ToolContext` 只代表一个阶段。根会话中 `session_id` 与 `root_session_id` 相同。子会话中，前者确定调用者，后者标识整棵树。`call_id` 将本次结果与模型请求配对。
- `PrepareFuture` 返回 `Result<PreparedCall, ToolOutcome>`。准备失败直接交出结果。`CallProgress::Next` 交出待评估的新计划，`Complete` 结束调用。`ToolOutcome` 同时持有 `text` 与 `is_error`，当前回合引擎将文本写入转录，故错误文本也要适合交给模型。

## 对外提供入口

### 实现工具与返回结果

```text
trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    fn prepare<'a>(&'a self, arguments_json: &'a str, ctx: &'a ToolContext<'a>) -> PrepareFuture<'a>;
    fn parallel_safe_for(&self, cwd: &Path, arguments_json: &str) -> bool;
    fn on_session_closed(&self, session_id: &str);
}
ToolOutcome::ok(text: impl Into<String>) -> Self
ToolOutcome::err(text: impl Into<String>) -> Self
```

后两个 trait 方法有默认实现，分别读取 `spec().parallel_safe` 和跳过清理。需要按目标判断并行性或按会话回收资源时覆盖。

### 构造计划与访问上下文

```text
impl<'a> PreparedCall<'a> {
    pub fn plain<F, Fut>(run: F) -> PrepareFuture<'a>
    where F: FnOnce(ToolContext<'a>) -> Fut + Send + 'a,
          Fut: Future<Output = ToolOutcome> + Send + 'a

    pub fn new<F, Fut>(access: Access, run: F) -> Self
    where F: FnOnce(ToolContext<'a>) -> Fut + Send + 'a,
          Fut: Future<Output = ToolOutcome> + Send + 'a

    pub fn then<F, Fut>(access: Access, run: F) -> Self
    where F: FnOnce(ToolContext<'a>) -> Fut + Send + 'a,
          Fut: Future<Output = Result<Self, ToolOutcome>> + Send + 'a

    pub fn facts(&self, spec: ToolSpec) -> CallFacts
    pub fn execute(self, ctx: ToolContext<'a>) -> impl Future<Output = CallProgress<'a>> + Send + 'a
}

impl<'a> ToolContext<'a> {
    pub const fn new(session_id: &'a str, root_session_id: &'a str, call_id: &'a str,
        policy: Cow<'a, ExecutionPolicy>, cancel: &'a CancellationToken) -> Self
    pub const fn session_id(&self) -> &'a str
    pub const fn root_session_id(&self) -> &'a str
    pub const fn call_id(&self) -> &'a str
    pub fn cwd(&self) -> &Path
    pub fn policy(&self) -> &ExecutionPolicy
    pub fn into_policy(self) -> ExecutionPolicy
    pub const fn cancel(&self) -> &'a CancellationToken
}
```

`plain` 适用于无需补充资源信息的工具。`new` 绑定预检结果与最终操作。只有先访问资源才能确定下一步权限时，用 `then` 将两次访问分开。

### 注册和会话清理签名

```text
ToolRegistry::builder() -> ToolRegistryBuilder
ToolRegistryBuilder::register<T: Tool + 'static>(&mut self, tool: T) -> &mut Self
ToolRegistryBuilder::build(self) -> ToolRegistry
ToolRegistry::get(&self, name: &str) -> Option<&dyn Tool>
ToolRegistry::specs(&self) -> Vec<ToolSpec>
ToolRegistry::close_session(&self, session_id: &str)
```

### 调用示例

在组合根中按组注册。`tools_fs` 和 `tools_shell` 是调用方依赖的具体工具组。

```rust
use std::path::Path;
use tool::ToolRegistry;

fn file_and_process_tools(data_dir: &Path) -> ToolRegistry {
    let mut builder = ToolRegistry::builder();
    tools_fs::register_fs_tools(&mut builder);
    tools_shell::register_shell_tools(&mut builder, data_dir);
    builder.build()
}
```

## 核心能力设计

`pagent` 每个运行时装配一次目录。组内由注册函数确定顺序。同名工具在原位置替换，`specs` 仍按首次注册顺序列出。未知名称查找返回 `None`。`turn-loop` 调用 `parallel_safe_for`，将相邻且允许并行的调用合为一波，其余逐个执行，按请求顺序记录结果。串行限制只约束本次调度，其他会话仍可能同时使用同一实例。

### 为什么先准备计划再执行

`ToolSpec` 能说明 `write_file` 会写文件，但只有解析本次路径后才知道目标是否在工作区内。如果由引擎推断写入范围，它就得重复实现每个工具的参数解析和路径处理。`PreparedCall` 让工具保留这些决定，同时让 `turn-loop` 统一安排审批。

1. 前置钩子放行后，`turn-loop` 用本波基础策略调用 `prepare`。例如 `tools-fs/src/write.rs` 中的 `prepare_file` 保留原路径和规范化目标，用 `Access::Write { required }` 报告最低写入模式。实际写入留在闭包里。
2. 引擎用 `plan.facts(tool.spec())` 合并静态能力和阶段需求，交给 `approval` 判定。需要批准时，只有 `AllowedOnce` 放行。拒绝、取消或无人可答时，引擎丢弃计划。
3. `execute` 消费计划，把本阶段生效的策略交给闭包。文件工具复检目标，一致后才能写入。取消是协作式的，长任务需自行监听并清理资源。

有些调用要分阶段执行。例如 `mcp_call` 取得连接后，才能从服务端工具目录判断远端调用是否可能修改数据。它将连接移入下一份计划，返回 `Next`。引擎用本波原有的基础策略重新评估新计划。前一阶段的批准不会自动放行后一阶段。

## 数据所有权

- 构建器接管 `Box<dyn Tool>`，`build` 将整张有序表移入 `Arc`。注册表副本共享工具，`get` 只借出实现。删除会话或关闭运行时时，`close_session` 通知所有工具清理该 ID 下的状态，目录仍可服务其他会话。
- `prepare` 借用实例、参数和基础上下文。执行闭包可借用仍然有效的输入，或接管已解析参数。`FnOnce` 让同一计划只能执行一次，未放行就丢弃计划。
- `ToolContext` 借用标识与取消令牌。`Cow` 借用基础策略或持有获批策略。需将策略移入阻塞任务时调用 `into_policy`，仅借用版本需要复制。

## 决策记录

1. 将工具契约与具体实现分离，使注册表无需认识会话存储和模型协议。
2. 工具与钩子共享同波权限快照，避免同波执行时读取到不同的基础策略。
3. 准备和执行分开。工具保管操作目标，引擎按资源需求审批，展示沿用原始调用参数。
4. 向模型提供工具时保留首次注册顺序，让组合根和各组分别控制排列。
5. 将会话身份移入调用上下文，整个运行时可以共享同一组实现。
