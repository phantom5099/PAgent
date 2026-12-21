# 工具准入与单次提权（`approval`）

## 模块职责

用户为会话选择一种权限模式。后端据此决定**这一步是否要征得同意**，以及**同意后能访问什么**。例如，只读模式下，批准文件工具改写项目文件会为这次写入开放工作区写权限。批准一条没有申请提权的 Shell 命令，进程仍按只读策略启动。

`agent` 把会话模式与工作区绑定为基础策略。`turn-loop` 每批工具取一次基础策略，按执行阶段把访问需求交给 `approval` 判定。需要询问时，`approval` 给出候选策略，根会话的 `SessionActor` 收集答复，`turn-loop` 只在获准后把候选策略交给工具。`sandbox` 负责按生效策略检查写入路径、选择进程隔离方式。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 把三种权限选择绑定到工作区和基础执行策略。 |
| `src/decision.rs` | 合并文件、联网、外部变更和进程提权条件，生成单次准入结果。 |
| `src/tests.rs` | 检查进程提权、普通批准与网络和文件权限的独立性。 |
| `Cargo.toml` | 约束本模块的直接依赖。 |

## 类型定义诠释

- `ExecutionGrant` 持有同一批调用（一个波次）共享的基础策略。只读和工作区模式按操作能力询问，完全访问模式可直接执行。
- `Operation` 记录操作是否可能修改数据、访问网络或启动进程，以及显式申请或预检所需的沙箱模式。
- `ApprovalDecision` 表达直接放行和等待批准。已有基础权限足够且无需人工同意时，调用方继续借用基础策略。
- `ApprovalOutcome` 表达用户的单次批准、拒绝、审批取消或当前无法交互。

## 对外提供入口

以下摘录授权构造和准入判定的公开签名。

```text
impl ExecutionGrant {
    pub fn read_only(root: &Path) -> Self
    pub fn workspace(root: &Path) -> Self
    pub fn full_access(root: &Path) -> Self
    pub const fn policy(&self) -> &ExecutionPolicy
    pub fn evaluate(&self, operation: &Operation) -> ApprovalDecision
}

pub enum ApprovalDecision {
    Allowed,
    NeedsApproval(ExecutionPolicy),
}
```

在 `turn-loop/src/tools.rs` 中，`run_tool` 从已经准备好的操作提取需求。文件工具应在准备阶段计算整批写入所需的最低模式。仅设置 `mutates` 无法推导写入位置。

```rust
let facts = plan.facts(tool.spec());
let decision = grant.evaluate(&Operation {
    mutates: facts.mutates,
    network: facts.network,
    process: facts.process,
    requested: facts.requested,
});
```

`Allowed` 直接借用 `grant.policy()`。`NeedsApproval(policy)` 要等待本次答复。收到 `AllowedOnce` 时，引擎把 `policy` 移入执行上下文。收到 `Rejected`、`Cancelled` 或 `Unavailable` 时，引擎丢弃计划并返回相应的工具错误。

用户答复 `cancelled` 只取消这次审批，模型仍可根据工具错误继续本轮任务。要中止回合，调用方应另发 `abort`。回合中止也会让等待审批的调用收到 `Cancelled`，因此不能据此判断整轮结果。

## 核心能力设计

| 当前操作 | 只读 | 工作区 | 完全访问 |
| --- | --- | --- | --- |
| 读取本地文件 | 直接执行 | 直接执行 | 直接执行 |
| 写项目或平台临时目录 | 批准后临时工作区写 | 直接执行 | 直接执行 |
| 写其他位置 | 批准后临时完全访问 | 批准后临时完全访问 | 直接执行 |
| `execute_command` 启动命令 | 询问 | 询问 | 直接执行 |
| 工具声明宿主联网需求 | 询问 | 询问 | 直接执行 |
| 仅声明外部变更 | 询问 | 直接执行 | 直接执行 |

文件工具能在预检时列出全部写入目标，由 `sandbox::required_write_mode` 计算整批所需的最低模式。Shell 命令可能再调用其他程序，无法从命令文本可靠推导写入位置。`execute_command` 始终声明写文件和联网能力，只有显式传入 `sandboxPermissions` 才会申请指定模式。候选策略取基础模式和所需模式中权限较高的一项。

联网声明在受限模式下会触发审批。批准宿主的网页请求可以单独开放本次联网权限。批准启动进程时，`process` 标记让判定保留原有网络限制，只有获准完全访问才解除进程隔离。平台实际能落实的限制见 [process-sandbox](../process-sandbox/README.md)。

同一阶段的多项条件合并询问。只读会话调用 HTTP MCP 工具时，第一阶段需要批准联网，即使复用连接也要询问。若远端工具未明确声明只读，第二阶段还需要批准外部变更。两次审批共用调用 ID，各有独立的交互 ID。拒绝第二阶段不会撤销已经发生的握手。

## 数据所有权

- 基础执行策略由 `ExecutionGrant` 持有，各并发调用只读借用它。等待审批期间切换会话权限，下一波调用读取新值，本波仍按原快照执行。
- `evaluate` 借用操作。需要询问时才生成新策略并移交回合引擎。答复前工具无法取得候选策略。
- `ApprovalOutcome` 是小型值枚举。批准结果只用于当前操作，不保留可复用的历史记录。

## 决策记录

1. 将人工交互交给会话所有者，无人可交互时立即返回 `Unavailable`。
2. 执行边界与工作区一起绑定，同一批工具共享基础快照，避免并发执行期间切换权限导致同批判定不一致。
3. 所有工具统一准入。按操作目标和显式申请计算本次沙箱模式，不按工具分别实现审批，也不维护目录授权。
4. 准入决策只携带执行策略。工具名与原始参数由回合引擎直接交给会话，展示文案由客户端决定。
