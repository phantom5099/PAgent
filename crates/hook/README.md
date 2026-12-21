# 生命周期脚本（hook）

## 模块职责

钩子是由会话或回合中的特定事件自动触发的脚本。例如，团队希望每次调用 `write_file` 前都检查目标目录，就可以把检查命令绑定到 `pre_tool_use`。这样即使模型没有主动安排检查，写入前也会执行这条规则。

`pagent` 装配运行时时从 `<data_dir>/hooks.yaml` 加载规则。`agent` 负责用户输入、会话开场和回合收尾，`turn-loop` 负责工具调用、审批请求、摘要压缩和结束协商。两者在对应时点调用 `HookRunner`，按事件允许的范围处理返回值。`hook` 负责匹配规则、运行脚本、解析输出、处理失败和回收进程。

模型通过 Shell 工具 `execute_command` 提交命令时，回合按工具调用流程检查权限。钩子的命令由配置指定，运行器直接按会话的执行策略启动脚本，不发起工具审批，也不能申请扩大权限。工具即使获准临时扩大权限，前后脚本仍使用该批工具开始时的基础策略。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开运行器、执行环境、状态和决策。 |
| `src/config.rs` | 从 YAML 解析带合法匹配条件的规则，按工具名或压缩来源筛选。 |
| `src/event.rs` | 定义执行环境和各事件的数据，生成有大小限制的脚本输入。 |
| `src/decision.rs` | 将标准输出解析为补充上下文、拦截或继续请求。 |
| `src/runner.rs` | 按配置顺序执行规则，合并上下文，在首次拦截或明确续跑时停止。 |
| `src/process.rs` | 在当前权限内启动命令，收发管道，处理超时、中断与进程树回收。 |
| `src/error.rs` | 区分文件读取、配置解析与空命令错误。 |
| `src/tests.rs` | 使用实际子进程验证准入、上下文、隔离、大小限制和超时回收。 |
| `Cargo.toml` | 声明沙箱、序列化、异步运行和测试依赖。 |

## 类型定义诠释

- `HookRunner` 保存启动时读入的规则。缺少配置文件时，所有事件直接采用默认行为。
- `HookContext` 借用会话 ID、执行策略和取消令牌。提交前或空闲压缩时没有回合号，工作目录取自策略。
- `PromptDecision` 允许提交并可附加上下文，或者拒绝消息入队。`ToolDecision` 只允许放行和拦截，无法改写参数或代替人工授权。
- `StopDecision` 区分允许结束和附理由继续。会话决定是否采纳该理由。
- `CompactTrigger` 区分手动和自动压缩。`CompactOutcome` 表示提交、跳过、失败或取消。`TurnStatus` 表示完成、失败或中断。

## 对外提供入口

以下摘录 `HookRunner` 的公开签名。事件方法由触发方按阶段调用。

```text
impl HookRunner {
    pub fn load_from_data_dir(data_dir: &Path) -> Result<Self, HookError>;

    pub async fn session_start(&self, ctx: &HookContext<'_>) -> Option<String>;
    pub async fn user_prompt_submit(&self, ctx: &HookContext<'_>, prompt: &str) -> PromptDecision;
    pub async fn pre_tool_use(&self, ctx: &HookContext<'_>, name: &str, arguments: &str) -> ToolDecision;
    pub async fn post_tool_use(&self, ctx: &HookContext<'_>, name: &str, output: &str) -> Option<String>;
    pub async fn permission_request(&self, ctx: &HookContext<'_>, summary: &str);

    pub async fn pre_compact(&self, ctx: &HookContext<'_>, trigger: CompactTrigger);
    pub async fn post_compact(
        &self, ctx: &HookContext<'_>, trigger: CompactTrigger, outcome: CompactOutcome,
    ) -> Option<String>;

    pub async fn subagent_start(&self, ctx: &HookContext<'_>, agent_path: &str) -> Option<String>;
    pub async fn subagent_stop(&self, ctx: &HookContext<'_>, agent_path: &str, outcome: TurnStatus);
    pub async fn stop(&self, ctx: &HookContext<'_>, final_message: &str) -> StopDecision;
    pub async fn interrupt(&self, ctx: &HookContext<'_>);
    pub async fn turn_end(&self, ctx: &HookContext<'_>, outcome: TurnStatus);
}
```

例如 `turn-loop/src/compaction.rs` 在摘要处理结束后调用 `post_compact`。此时原始令牌可能已经取消。使用单独的令牌，脚本才能收到 `Cancelled` 等终态，每条规则仍受超时约束。

```rust
let cleanup = HookContext {
    cancel: &CancellationToken::new(),
    ..*context
};
hooks
    .post_compact(&cleanup, hook_trigger(trigger), status)
    .await
```

只有 `status` 为 `CompactOutcome::Committed` 时，返回的 `Option<String>` 才可能携带补充上下文。调用方负责把它加入更新后的窗口。

## 核心能力设计

### 配置和输入

`HookRunner::load_from_data_dir` 同步加载 `hooks.yaml`。缺失或空文件对应空规则集，读取失败、非法配置或空白命令会使整个加载失败。下面的两条规则分别审查写入和在自动压缩后恢复任务进度。

```yaml
hooks:
  - event: pre_tool_use
    matcher: write_file
    command: python .hooks/check.py
  - event: post_compact
    matcher: auto
    command: python .hooks/restore.py
    timeout_ms: 5000
```

省略 `matcher` 或设为 `null` 时，规则对该事件的所有调用生效。工具事件按 YAML 解析后的字符串精确匹配，保留首尾空白。`matcher: ""` 和 `matcher: "   "` 都不会匹配正常工具名。压缩事件只接受 `auto` 或 `manual`。其他事件不接收匹配条件。每条命令默认超时 10 秒，`timeout_ms` 解析为无符号整数后限制在 1 至 60 000 毫秒之间。

脚本从标准输入读取一个完整的 UTF-8 JSON 对象。所有事件都有 `event`、`session_id` 和 `cwd`。回合内事件还带有 `turn_id`。**用户消息准入时始终省略 `turn_id`**，即使用户用 `steer` 指定了正在运行的回合。空闲压缩及其中断事件也省略该字段。需要事件数据时读到文件尾即可，纯观察脚本也可以提前关闭输入端。

```json
{"event":"post_compact","session_id":"abc","turn_id":7,"cwd":"C:/project","trigger":"auto","outcome":"committed"}
```

### 何时触发，脚本能决定什么

| 事件 | 触发时机 | 专属输入 | 允许的反馈 |
| --- | --- | --- | --- |
| `user_prompt_submit` | 用户消息提交前，排队的 `followUp` 到队首时 | `prompt`，只含用户文本 | 拦截或补充上下文 |
| `session_start` | 每个会话首次在本地启动回合，分叉继承的历史不计 | 无 | 补充上下文 |
| `subagent_start` | 子会话首轮，紧随 `session_start` | `agent_path` | 补充上下文 |
| `pre_tool_use` | 找到工具后，准备执行计划和判断权限前 | `tool_name`、原始参数字符串 `arguments` | 拦截 |
| `permission_request` | 每次即将申请人工审批时 | `summary`，只含工具名 | 仅观察 |
| `post_tool_use` | 前置检查放行后得到工具结果，包括准备失败或审批被拒 | `tool_name`、`output` | 补充上下文 |
| `pre_compact` | 实际尝试生成摘要前 | `trigger` | 仅观察 |
| `post_compact` | 摘要尝试结束时 | `trigger`、`outcome` | 仅 `committed` 可补充上下文，`failed`、`skipped`、`cancelled` 仅观察 |
| `stop` | 模型给出候选回复，当前回合没有待吸收的输入时 | `final_message` | 请求在同一回合继续 |
| `interrupt` | 用户主动中止运行中的回合或空闲压缩，任务收尾时 | 无 | 仅观察 |
| `turn_end` | 回合已有最终结果，若有 `interrupt` 则在其后 | `outcome` | 仅观察 |
| `subagent_stop` | 子会话每轮收尾时，紧随 `turn_end` | `agent_path`、`outcome` | 仅观察 |

回合状态取值为 `completed`、`failed`、`interrupted`。例如，父级用 `interrupt_agent` 中断子会话，子回合以 `interrupted` 结束时会依次触发 `turn_end` 和 `subagent_stop`。只有用户主动中止才会触发 `interrupt`。之后再次唤醒该子会话时，两个开场钩子都不会重跑。

`user_prompt_submit` 只检查用户提交。调度器的首条任务、子智能体的初始任务和智能体之间的来信各有投递入口，不触发它。脚本拒绝即时输入时，提交方收到错误。若拒绝已排队的 `followUp`，会话丢弃该项及其后的排队任务，并向在线订阅者报告 `InputDiscarded`。

`pre_tool_use` 拦截调用后，回合跳过该次工具和对应的 `post_tool_use`，把拦截结果作为工具错误交给模型。

“仅观察”限制脚本输出对流程的影响。脚本本身仍可在策略允许的范围内写文件，拒绝或取消都不会撤销已发生的写入。空闲会话的 `user_prompt_submit` 在新回合暂存检查点基线之前执行，建议准入脚本只做检查。

### 输出与失败处理

命令退出码为零时，标准输出留空或写入 `{}` 表示无意见。脚本也可以按事件能力输出下列对象之一，每次只写一个。理由和补充文本必须包含非空白字符。

```json
{"decision":"block","reason":"该目录由生成器维护"}
```

```json
{"decision":"continue","reason":"请修复本轮新增的测试失败"}
```

```json
{"additionalContext":"迁移已完成，下一步验证增量导入。"}
```

多个脚本的补充文本按声明顺序以换行拼接。准入脚本首次拦截就终止后续规则。`stop` 只采纳第一条明确要求继续的理由。

`config.yaml` 的 `maxStopContinuations` 默认允许每回合采纳两次续跑请求。用完次数后仍可正常结束，若再次要求继续，回合以 `failed` 结束。设为 `0` 时，首次要求继续就会失败。检查期间收到新消息会使本次建议失效，不消耗次数。

输入上限为 4 MiB，超过上限时不启动脚本。标准输出上限为 8 KiB，超限后继续排空管道，整条输出作废。输入无法编码、脚本异常退出、超时或输出协议无效都会使消息与工具准入失败。其他事件跳过失败的规则，脚本错误本身无法让回合继续。标准错误独立排空，原始输出不进入日志和错误消息。

### 中断和进程回收

命令在工作区中通过 Windows 的 `cmd.exe /C` 或 Unix 的 `/bin/sh -c` 执行，沿用当前权限策略，脚本没有提权入口。写入标准输入期间，两个读取线程分别排空标准输出和错误输出。先等管道关闭再回收直接子进程，使后代继承管道时仍能请求终止进程组。

超时或取消会触发终止守卫，异步任务最多再等 1.5 秒接收工作线程结果。返回失败时，后台线程仍可能在收尾。取消后不再启动后续规则，超时后是否继续取决于事件的失败处理方式。

## 数据所有权

- 规则在加载时移入 `Arc<[Rule]>`，运行器克隆只增加引用计数。规则在运行期不可变，各会话无需加锁。
- 事件借用调用方的提示、参数、工具输出和路径。首条规则命中后才编码，多个脚本共享同一份只读输入。
- 阻塞线程可以晚于调用者退出，因此它拥有命令、策略快照、会话标识和输入的共享引用。标准输入写完即关闭，两个读取线程各自持有一个读取端。
- 创建进程后，阻塞线程把整树终止守卫交给执行任务持有的单次通道。正常退出时解除守卫，取消和超时则把回收交给阻塞池。若宿主直接销毁运行时，通道释放守卫时也会终止进程树。此时尚未送达的守卫由发送线程负责释放。
- 脚本产生的理由或补充文本按值交给调用方。运行器不保存会话转录，也不管理回合预算。

## 决策记录

1. 将脚本和规则放在独立模块，装配时一次性加载 `<data_dir>/hooks.yaml`，复用沙箱提供的进程隔离和整树终止能力。
2. 将进程等待放在管道排空之后，解决直接子进程先退出、后代仍持有管道时无法及时终止的问题。
3. 覆盖十二项生命周期事件并采用结构化标准输入输出。脚本按能力返回决策，错误输出独立处理，避免截断后的参数参与准入判断。
4. 将结束协商与最终结算分开，压缩结果显式区分是否提交。只有已提交的摘要允许追加上下文，防止取消后错误恢复任务状态。
5. 让执行任务持有整树终止守卫，避免异步取消监听器随运行时销毁后，仍占用管道的后代进程继续写文件。
6. 工具名匹配直接采用 `Option<String>` 的反序列化结果，避免把显式填写的空字符串或纯空白扩大为匹配全部工具。
7. 将续跑次数交由会话按实际采纳结果统计。脚本执行完成时仍可能有新消息等待处理，运行器无法单独决定本次建议是否生效。
