# 进程内 Rust SDK 与宿主配置（`pagent`）

## 模块职责

嵌入程序和 `pagent-app-server` 都从这里装配运行时。SDK 负责读取宿主配置，把会话、模型、工具和检查点连接起来。调用方通过 `hub()` 改变会话，通过 `sessions()` 读取已保存的历史，通过 `checkpoints(&locator)` 处理工作区快照。

直接使用 SDK 不会打开 HTTP 端口、取得守护进程锁或启动定时巡检。回环监听、协议转换和服务租约由 `pagent-app-server` 管理。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 按会话、模型、检查点等能力组织 Rust SDK，公开调用方需要的类型和运行时入口。 |
| `src/config.rs` | 合并环境变量与 `config.yaml`，确定数据目录、日志过滤、模型和停止钩子续跑次数，转写与网络配置由各自模块解析。 |
| `src/config/data_dir.rs` | 发现进程数据目录，或接收 SDK 显式路径，定位配置文件。 |
| `src/config/error.rs` | 区分目录定位、配置读取和解析失败，保留底层错误原因。 |
| `src/telemetry.rs` | 解析日志过滤表达式，将结构化日志写到标准错误流。 |
| `src/runtime.rs` | 创建业务服务，接入回合提示词来源，借出 SDK 能力句柄。 |
| `src/tools.rs` | 依次调用各工具组的注册入口，构造全运行时共享的只读工具注册表。 |
| `src/tools/ask_user.rs` | 连接提问工具与会话，提供 SDK 强类型交互视图和答复入口。 |
| `src/checkpoints.rs` | 连接回合生命周期与代码快照，按会话查询、比较和恢复检查点。 |
| `src/config/tests.rs` | 验证目录选择、配置优先级、缺省值和无效输入。 |
| `src/tests.rs` | 验证日志过滤、运行时流式输出及检查点恢复，并组织跨模块测试。 |
| `src/tests/agent_hub.rs` | 验证本轮追加和后续任务的提交顺序，以及中止、订阅断开和审批期间的状态变化。 |
| `src/tests/agent_subagent.rs` | 验证父子智能体的启动名额、消息投递、回合结算和空闲卸载前后的权限约束。 |
| `src/tests/scheduler_hub.rs` | 验证自动化触发去重、停机排空，以及取消任务时的空会话回收。 |
| `src/tests/tools_integration.rs` | 通过完整回合验证技能和用户提问，并检查文件、Shell、网页、浏览器和远程工具的单次授权边界。 |
| `src/tests/tools_integration/hooks.rs` | 通过外部脚本验证消息准入、同回合续跑、子会话和压缩后的上下文恢复。 |
| `tests/sdk_contract.rs` | 从外部调用者的角度验证 SDK 装配、配置错误与会话查询。 |
| `Cargo.toml` | 声明运行时装配所需的业务依赖，保持 SDK 与 HTTP 服务框架分离。 |

## 类型定义诠释

| 类型 | 需要它的场景 |
| --- | --- |
| `AppConfig`、`DataDir`、`LogFilterConfig` | 保存已合并的启动配置。配置中的模型可能缺省，装配后才有确定的默认模型。 |
| `AssembledRuntime` | 持有同一组服务实例。可克隆给多个调用者，所有副本共享会话状态。 |
| `sessions::SessionLocator` | 用工作区、根会话 ID 和目标会话 ID 确定一份转录。顶层会话的两个 ID 相同。 |
| `sessions::SessionReader` | 允许查询列表、有效历史和媒体，可以单独交给只负责展示的调用方。 |
| `sessions::MessageDelivery` | 决定自动投递、只追加到指定回合，还是安排新的独立回合。 |
| `interactions::InteractionView`、`InteractionAnswer` | 前者借用事件中的审批或题面，后者持有要交给会话的决议或答案。 |
| `checkpoints::Checkpoints` | 绑定目标会话的快照入口。恢复成功的 `RestoreCheckpointOutcome` 含回合号、Git 提交哈希和新上下文的 token 估算值。 |

## 对外提供入口

`rt` 代表已装配的 `AssembledRuntime`。下表按用途列出调用入口。

| 要做的事 | 调用 |
| --- | --- |
| 指定数据目录并加载配置 | `load_app_config(Some(data_dir))?` |
| 查询配置中可选的默认模型和压缩模型 ID | `config.default_model()`、`config.compaction_model()` |
| 初始化全局日志、装配运行时 | `init_stderr_telemetry(config.log_filter())?`、`assemble_runtime(&config)?` |
| 确认数据目录和模型选择 | `rt.data_dir().root()`、`rt.default_model()`、`rt.catalog().list_models()` |
| 创建会话、发消息或订阅 | `rt.hub().create_session(input)?`、`rt.hub().send_message(&locator, message).await?`、`rt.hub().subscribe_events(&locator, kind).await?` |
| 读取历史与媒体 | `rt.sessions().read_ui_turns(&locator)?`、`rt.sessions().read_asset(locator.cwd(), &asset_id)?` |
| 比较或恢复工作区 | `rt.checkpoints(&locator).diff(turn_id).await?`、`rt.checkpoints(&locator).restore(turn_id).await?` |
| 展示或答复交互 | `interactions::view(&notice)`、`interactions::resolve(rt.hub(), &locator, id, answer).await?` |
| 发现技能、管理远程工具和定时任务、转写音频 | `rt.skills()`、`rt.mcp()`、`rt.scheduler()`、`rt.transcription()` |

### 一个数据目录装配一次，多个项目共用运行时

`data_dir` 存放宿主配置、自动化任务和各项目的会话数据。启动时调用一次 `start_host(data_dir)?`，保存返回的 `rt`。每次为项目新建会话时，调用 `open_project(&rt, workspace)?`，由 `cwd` 区分项目。这两个调用同步读写磁盘，创建会话只写入元数据，无需推理凭据。

```rust
use std::path::Path;

use pagent::{
    AssembledRuntime, assemble_runtime, load_app_config,
    sessions::{CreateSessionInput, PermissionMode, SessionLocator, WorkspacePath},
};

fn start_host(data_dir: &Path) -> Result<AssembledRuntime, Box<dyn std::error::Error>> {
    let config = load_app_config(Some(data_dir))?;
    Ok(assemble_runtime(&config)?)
}

fn open_project(
    rt: &AssembledRuntime,
    workspace: &str,
) -> Result<SessionLocator, Box<dyn std::error::Error>> {
    let meta = rt.hub().create_session(CreateSessionInput {
        cwd: WorkspacePath::parse(workspace)?,
        title: "审查工作区".to_owned(),
        model: rt.default_model().to_owned(),
        permission_mode: PermissionMode::ReadOnly,
    })?;
    Ok(SessionLocator::root(meta.cwd, meta.session_id))
}
```

多个窗口或任务可以分别持有 `rt.clone()`，共享会话中心、工具和调度器。对同一目录再次调用 `assemble_runtime` 会创建独立的会话中心和调度器。两个调度器各有一份任务表和写锁，保存整份 `automations.json` 时，后写者可能覆盖另一方刚保存的任务。

同进程还要提供 HTTP 接口时，把 `rt.clone()` 交给 [`bind_loopback`](../app-server/README.md#由-rust-宿主绑定服务)。`server.lock` 只约束绑定到同一数据目录的本机服务。直接装配 SDK 不会取得这把锁，会话写锁也只保护单份转录。

模型选择使用 `rt.default_model()` 或 `rt.catalog().list_models()` 中的完整 `id`，例如 `openai/gpt-5.4`。要允许工作区写入可选 `PermissionMode::Workspace`，也是默认模式。

### 读取已落盘的历史

此函数只需要只读句柄。把 `rt.sessions()` 和 `&locator` 传给它即可。列表、历史和媒体查询都是同步文件操作，异步服务可克隆读句柄并移入阻塞线程。

```rust
use pagent::sessions::{SessionError, SessionLocator, SessionReader, UiTurnView};

fn history(
    reader: &SessionReader,
    locator: &SessionLocator,
) -> Result<Vec<UiTurnView>, SessionError> {
    reader.read_ui_turns(locator)
}
```

`rt.sessions().list(locator.cwd())?` 列出工作区的顶层会话，`rt.sessions().read_asset(locator.cwd(), &asset_id)?` 读取媒体。回滚隐藏的回合不会出现在有效历史中。需要实时增量时使用订阅。

### 发送消息和答复交互

启动任务或在当前任务中途补充要求时，使用 `MessageDelivery::Auto`。订阅选项仅在本次调用启动新回合时生效。

```rust
use pagent::sessions::{IncomingPart, MessageDelivery, SendMessageInput, SubscriberKind};

let sent = rt.hub().send_message(&locator, SendMessageInput {
    parts: vec![IncomingPart::Text("概述本项目的目录布局".to_owned())],
    input_id: None,
    delivery: MessageDelivery::Auto {
        subscribe: Some(SubscriberKind::Interactive),
    },
}).await?;
```

只针对某一轮的指令使用 `MessageDelivery::Steer { expected_turn_id }`。准入期间若该轮已结束，不会把消息投给新回合。要等当前任务成功后另起一轮，使用 `MessageDelivery::FollowUp`，空闲时会直接启动。

| `SendMessageOutcome` | 接下来观察什么 |
| --- | --- |
| `Started` | 首条输入已提交。按 `turn_id` 找到对应的 `Frame::End`，判断执行结果。 |
| `Queued` | 本轮追加尚未写入。按 `input_id` 识别 `Frame::UserInput` 或 `Frame::InputDiscarded`。 |
| `Scheduled` | 后续任务在内存中等待。启动时 `Frame::Start` 把 `input_id` 关联到真实回合号，放弃时通过 `Frame::InputDiscarded` 通知在线观察者。 |

- 需要连续观察或答复交互时，先用 `rt.hub().subscribe_events(&locator, SubscriberKind::Interactive).await?`。首帧快照带有待启动的 `scheduled_ids` 和可选待答项。丢弃订阅只会退订，显式中止用 `rt.hub().abort_turn(&locator).await?`。
- 从实时通知或快照调用 `interactions::view(&notice)`。用交互 ID 提交 `interactions::resolve(rt.hub(), &locator, id, answer).await?`。同一工具调用可能多次申请批准，每次都有独立的交互 ID。无效答复可以修正后重试。
- 切换权限用 `rt.hub().set_permission_mode(&locator, mode).await?`。返回受祖先权限限制后的模式，下一波工具读取它。切换模型在下一回合生效。

### 预览或恢复检查点

以下是三个独立的异步调用。由调用方选择 `turn_id`。预览不会锁定工作区，恢复前应确认没有其他会话或编辑器正在改写同一批文件。

| 调用 | 结果 |
| --- | --- |
| `rt.checkpoints(&locator).list().await?` | 按回合号升序列出已保存的起点。没有文件变动的回合通常没有标签。 |
| `rt.checkpoints(&locator).diff(turn_id).await?` | 预览目标起点与当前文件的差异。`untracked_files` 相对当前 Shadow Git 索引，`truncated` 只描述差异正文。 |
| `rt.checkpoints(&locator).restore(turn_id).await?` | 按 `turn-<turn_id>` 标签恢复该轮开始前的文件，可能覆盖或删除工作区内容。随后从目标会话的有效历史中隐藏该轮及已有的后续回合。 |

若只需回退对话，调用 `rt.hub().rollback_context(&locator, turn_id, reason).await?`，工作区文件保持原样。**两种回滚都无法撤销。** 比如先恢复 `turn-3`，再恢复仍然保留的 `turn-5`，文件会变成第 5 轮开始前的版本，第 3、4 轮的对话仍然隐藏。其他会话的历史也不会随共享文件改变。

### 其他能力与停机

`rt.skills()` 发现技能，`rt.mcp()` 管理 MCP 配置和连接，`rt.scheduler()` 管理定时任务，`rt.transcription()` 提供语音转写。`RunningServer::serve_until` 会启动定时巡检，停服时等待巡检退出。只用 SDK 且需要自动巡检时，调用 `rt.scheduler().spawn_background_loop(shutdown)`，持有任务句柄并在停机时取消令牌、等待退出。

停止提交新任务后，`rt.hub().shutdown_all().await` 等待会话退出并回收工具资源，`rt.mcp().shutdown_all().await` 关闭 MCP 连接。前者完成后同一运行时仍可重新加载会话。单独关闭 HTTP 服务不会替嵌入方执行这两步。

## 核心能力设计

### 配置来源与失败时机

1. `load_app_config(None)` 优先使用非空 `PAGENT_HOME`，否则使用系统主目录下的 `.pagent`。非空 `PAGENT_LOG` 优先于 `config.yaml` 的 `logLevel`。传 `Some(path)` 时按原路径读取配置，跳过这两个环境变量。空路径和纯空白路径无效。配置文件缺失或空白时采用默认值。
2. `ConfigError` 区分目录不可用、文件读取失败和配置解析失败。可选的 `init_stderr_telemetry(config.log_filter())` 安装全局 JSON 日志订阅器。非法过滤指令或非 UTF-8 日志环境值会回退到 `info` 并告警。全局订阅器已安装时可能返回 `TelemetryError`。
3. `assemble_runtime` 加载目录、验证默认和压缩模型、读取 `hooks.yaml` 与 `automations.json`，每个运行时只注册一次工具。`RuntimeAssemblyError::exit_code()` 对内置目录错误返回 `1`，对配置、钩子或自动化装载失败返回 `78`。
4. 推理和转写在请求时才按服务取得凭据并按需建立客户端。显式数据目录只隔离启动配置，不改变后续凭据读取。每回合从实际工作区取得规则、技能目录和 MCP 摘要。

宿主把 `maxStopContinuations` 交给会话按回合分配，默认允许采纳两次停止钩子的续跑要求。`transcription` 和 `web` 分别由转写与网络工具模块解析。各项参数和生效时机见[后端配置](../../docs/configuration.md)。

### 恢复失败后还能相信哪些状态

会话 Actor 先停止并结算目标会话的活跃任务，持有该会话写锁读取最新转录，计算加入 `Rollback` 后的候选窗口。该锁只保护目标会话的转录。文件恢复开始前会检查请求是否已取消，开始后即使调用方断开，Actor 仍会继续结算。

| `RestoreError` | 已发生的动作 |
| --- | --- |
| `Prepare` | 会话准备失败，尚未开始恢复文件。活跃任务可能已停止。 |
| `Checkpoint` | 文件恢复失败，工作区可能已有部分修改，未尝试追加回滚事件。 |
| `Commit` | 文件恢复成功，追加转录失败，候选窗口没有发布。需核对工作区和转录，不能假定两者仍同步。 |

成功追加事件后才切换内存窗口并释放写锁。之前记录的回合号不会复用。Git 和转录文件没有共同事务，不能依靠取消等待或重试来撤销文件操作。

## 数据所有权

- `assemble_runtime` 借用 `&AppConfig`，把已选择的模型、转写配置和目录句柄保存在服务中，装配完成即可释放配置。目录和模型清单由多个服务共享，避免重复解析。
- 会话中心和工具表供所有运行时副本共享。需要回调会话的工具只持有 `WeakSessionHub`，防止工具和会话中心互相维持生命周期。每次请求只把指定名称的凭据交给相应服务。
- 发送时把消息内容移给会话。后续任务仅在开始时读取当时的模型和权限，等待期间不占用回合号。前序失败、中止或回滚会清空未启动的任务，运行时退出后不会重放。空闲卸载释放可重建的上下文，保留会话工具资源。
- `sessions()` 借出轻量读句柄，记录和资产按值返回。`checkpoints(&locator)` 同时借用运行时和定位器，恢复时将可独立存活的快照句柄交给 Actor，允许调用方提前断开。
- `view` 的借用与事件同寿命，保留题面不会保留答复权。`resolve` 消耗答案，交给根会话持有的唯一待答对象。

## 决策记录

1. **集中读取配置**。将环境变量和配置文件留在宿主，使业务模块可以在调用方传入的配置下独立工作。
2. **接入多智能体与检查点**。通过弱引用让工具回调会话，通过生命周期回调维护回合快照，避免业务模块相互依赖。
3. **拆分 SDK 和 HTTP 服务**。嵌入式调用方无需引入监听框架，SDK 按能力模块显式重导出原领域类型，不整包重导出或暴露内部装配句柄。运行时字段全部私有并只借出已装配好的服务，防止克隆后替换导致状态分裂；测试注入入口 `assemble_runtime_with_model` 保持 `#[cfg(test)] pub(crate)`。
4. **统一 SDK 权限选择**。调用方只传 `ReadOnly`、`Workspace` 或 `FullAccess`，执行边界由后端随波次绑定。
5. **审批复用 `StoredToolCall`**。SDK 直接公开会话持有的审批信息，嵌入方可以自行决定如何呈现参数。
6. **按请求取得供应商凭据**。启动时加载模型目录并校验默认与压缩模型，组合根只注入单名环境变量查询函数。即使某项能力无法创建 HTTP 客户端，调用方仍能启动运行时并使用其他能力。
7. **统一传递完整模型 ID**。配置、SDK、会话、自动化与压缩均使用供应商限定的完整 ID（`provider/upstream_id`），旧裸名直接拒绝且不自动改写。
8. **限制停止钩子续跑**。将次数按回合分配给会话，防止错误脚本无限续跑，同时允许正常任务持续调用工具。
9. **独立选择语音服务**。转写模块持有完整配置并决定音频发往哪里，避免其他服务的密钥影响选择。
10. **按用途提供会话能力与共享工具目录**。只读查询、绑定会话的检查点和交互答复各有入口，内部协作函数留在 `agent`。每个运行时只装配一份工具目录，工具仅在执行时取得调用者身份，删除会话或关闭运行时按会话释放资源。
11. **明确选择搜索服务**。抓取与搜索独立启用，只有显式指定的首选服务和备用服务可以接收搜索请求。
12. **统一数据目录发现**。系统主目录由 Rust 标准库解析。SDK 显式路径独立于进程配置，避免误读其他目录的配置或会话。
13. **以投递意图区分回合**。允许调用方绑定目标回合或安排独立任务，把检查状态和提交输入留给同一会话，避免准入脚本执行期间换轮造成误投。
14. **复用文件工具维护任务清单**。用 `task.md` 记录进度即可，无需注册专用读写工具。清单遵循工作区文件的权限和恢复规则。
