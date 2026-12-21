# 本地 HTTP/SSE 服务与守护进程（`pagent-app-server`）

## 模块职责

桌面端启动 `pagent` 后，从就绪行取得本地端口，用 HTTP 发消息、读历史和答复交互，借助 SSE 接收实时变化。Rust 宿主也可直接绑定一个已有的 SDK 运行时。

这里负责监听、同一数据目录的服务互斥、服务发现、请求追踪及 HTTP/SSE 格式转换。工作区内只依赖 `pagent`。会话写锁、模型调用、权限检查和文件恢复由 SDK 及其下游执行。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/main.rs` | 启动守护进程，通过 `load_app_config(None)` 自动加载配置，组装运行时、报告就绪端口并接收停机信号。 |
| `src/lib.rs` | 公开回环监听入口、服务句柄和服务错误。 |
| `src/server.rs` | 绑定回环端口，管理服务生命周期，在途请求处理完毕后释放服务租约。 |
| `src/lease.rs` | 持有数据目录的排他锁，原子写入服务信息，释放锁前移除租约文件。 |
| `src/middleware.rs` | 校验或生成请求标识，记录访问日志，设置本机跨域访问规则。 |
| `src/routes.rs` | 将 HTTP 方法和路径绑定到处理函数，挂载中间件并跟踪已接收的请求。 |
| `src/routes/health.rs` | 返回服务健康状态。 |
| `src/routes/sessions.rs` | 处理会话创建、历史查询、改名、模型与权限切换、分叉、压缩、回滚和删除。 |
| `src/routes/sessions/dto.rs` | 定义会话接口的请求与响应格式，将历史记录转换成对外展示的回合条目。 |
| `src/routes/messages.rs` | 解析投递意图，按会话受理结果返回 SSE 或 JSON，并处理事件订阅和中止。 |
| `src/routes/interactions.rs` | 将审批决定或结构化答案交给对应的待处理交互。 |
| `src/routes/checkpoints.rs` | 按目标会话列出检查点、预览文件差异，委托 SDK 同步恢复工作区并回滚会话。 |
| `src/routes/assets.rs` | 按工作区和资产标识读取媒体，返回二进制内容与媒体类型。 |
| `src/routes/models.rs` | 将模型目录和各模型支持的能力转换成查询结果。 |
| `src/routes/settings.rs` | 处理技能发现与 MCP 服务器配置。 |
| `src/routes/automations.rs` | 处理自动化任务的增删改查、启停和立即执行。 |
| `src/routes/transcription.rs` | 解码请求中的 Base64 音频，交给 SDK 校验和转写，并返回转写结果。 |
| `src/sse.rs` | 直接从帧读取审批或题面，转换为 SSE 事件，为每条连接独立编号，断开时解除订阅。 |
| `src/sse/tests.rs` | 验证审批快照、实时事件和回合结果的序列化。 |
| `src/routes/sessions/dto/tests.rs` | 验证工具调用后的助手正文在会话历史中正确显示。 |
| `src/error.rs` | 把领域错误映射到 HTTP 状态码和统一错误体，处理路径或方法不匹配的请求。 |
| `src/tests.rs` | 验证路由、协议转换、跨域访问和有在途请求时的停机行为。 |
| `tests/server_contract.rs` | 通过真实端口和子进程验证事件流、单服务锁、启动握手与退出码。 |
| `Cargo.toml` | 声明服务端依赖和 `pagent` 二进制入口，工作区内只引用 SDK。 |

## 类型定义诠释

| 类型 | 生命周期或用途 |
| --- | --- |
| `RunningServer` | 成功绑定后的句柄，同时持有运行时、监听器、实际地址和目录租约。 |
| `ServerError` | `DataDirLocked` 表示锁已被占用，`LockFailed` 表示取锁出错。`BindFailed`、`LocalAddrFailed`、`LeasePersistFailed` 分别标记监听、地址读取和服务发现文件写入失败。服务执行失败由 `ServeFailed` 报告。 |
| `DaemonLock`、`LeaseGuard` | 前者持有 `server.lock` 的操作系统文件锁，后者负责让 `server.json` 的清理发生在放锁之前。 |
| `RequestId`、`ApiError` | 前者关联访问日志与响应，后者把领域错误转换为状态码及含 `code`、`message`、`requestId` 的 `error` 对象。 |
| `WireFrameEnvelope` | 每条 SSE 事件的 `data` 包含连接内序号 `seq` 和带 `type` 的 `body`。 |
| `DeliveryRequest`、`AcceptedMessageResponse` | 请求按 `kind` 区分投递意图。HTTP 202 按 `status` 回报已启动、当前轮待吸收或后续待启动。 |

## 对外提供入口

### 由 Rust 宿主绑定服务

| 公开调用 | 行为 |
| --- | --- |
| `bind_loopback(runtime).await?` | 取得数据目录锁，在 `127.0.0.1:0` 监听并写入实际地址，返回 `RunningServer`。 |
| `running.port()` | 返回系统分配的 `u16` 端口，进入服务循环前就能读取。 |
| `running.serve_until(shutdown).await?` | 消耗句柄，启动 HTTP 服务和本次服务的定时巡检，停机排空后返回。 |

下面的调用示例用 `oneshot` 通知服务停止。`runtime` 是已装配的 `pagent::AssembledRuntime`。实际应用可把 `stop` 交给窗口关闭事件，把 `port` 交给客户端。

```rust
use pagent_app_server::bind_loopback;
use tokio::sync::oneshot;

let running = bind_loopback(runtime.clone()).await?;
let port = running.port();
let (stop, stopped) = oneshot::channel::<()>();
let task = tokio::spawn(running.serve_until(async move {
    drop(stopped.await);
}));
stop.send(()).map_err(|()| "服务已退出")?;
task.await??;
```

独立二进制通过 `load_app_config(None)` 从非空 `PAGENT_HOME` 或默认的 `~/.pagent` 读取 `config.yaml`，装配运行时、绑定服务并注册停机信号后，向标准输出写入唯一一行 `PAGENT_SERVER_READY:<port>` 并刷新。日志写入标准错误。配置错误退出码为 `78`，内置模型目录或服务启动失败为 `1`。

### HTTP 调用索引

会话路径中的 `{id}` 是顶层会话 ID，`{turn_id}` 是从 1 开始的回合号。会话的 GET、DELETE 和媒体读取都在查询参数中传 `cwd`，会话的 POST、PUT 在 JSON 请求体中传 `cwd`。技能与 MCP 设置统一在查询参数中选择作用域。

| 目的 | 方法和路径 |
| --- | --- |
| 检查服务和列出模型 | `GET /api/health`、`GET /api/models` |
| 创建与列出会话 | `POST /api/sessions`、`GET /api/sessions` |
| 读取历史与媒体 | `GET /api/sessions/{id}/history`、`GET /api/assets/{id}`（此处用资产 ID） |
| 修改标题、模型或权限 | `PUT /api/sessions/{id}/title`、`PUT /api/sessions/{id}/model`、`PUT /api/sessions/{id}/permissions` |
| 发消息、持续订阅或中止 | `POST /api/sessions/{id}/messages`、`GET /api/sessions/{id}/events`、`POST /api/sessions/{id}/abort` |
| 提交答复 | `POST /api/sessions/{id}/interactions/{interaction_id}` |
| 分叉、压缩或仅回滚对话 | `POST /api/sessions/{id}/fork`、`POST /api/sessions/{id}/compact`、`POST /api/sessions/{id}/rollback` |
| 列出与预览检查点 | `GET /api/sessions/{id}/checkpoints`、`GET /api/sessions/{id}/checkpoints/{turn_id}/diff` |
| 恢复工作区并回滚对话 | `POST /api/sessions/{id}/checkpoints/{turn_id}/restore` |
| 删除会话及后代 | `DELETE /api/sessions/{id}` |
| 查询技能 | `GET /api/settings/skills` |
| 列出与创建自动化任务 | `GET /api/automations`、`POST /api/automations` |
| 修改与删除自动化任务 | `PUT /api/automations/{id}`、`DELETE /api/automations/{id}` |
| 启停与手动触发任务 | `POST /api/automations/{id}/enabled`、`POST /api/automations/{id}/trigger` |
| 转写音频 | `POST /api/audio/transcribe` |

### 设置查询与 MCP 写入

技能和 MCP 设置只接受一个可选的 `cwd` 查询参数。省略时选择全局，传入项目路径时先做 URL 编码。空串、纯空白、重复参数和未知参数均返回 `400`。假设就绪端口是 `54321`，在项目 `/projects/demo` 中新增服务器的完整地址为 `http://127.0.0.1:54321/api/settings/mcp?cwd=%2Fprojects%2Fdemo`。

| 方法和项目路径示例 | 作用与请求体 |
| --- | --- |
| `GET /api/settings/mcp?cwd=%2Fprojects%2Fdemo` | 列出合并后的服务器。`source` 标明来源，`hasProjectOverride` 表示项目项覆盖了同名全局项。 |
| `POST /api/settings/mcp?cwd=%2Fprojects%2Fdemo` | 新增一项，同层重名返回 `409`。 |
| `PUT /api/settings/mcp/{name}?cwd=%2Fprojects%2Fdemo` | 用完整配置替换指定层的条目，正文中的 `name` 可以改名。 |
| `DELETE /api/settings/mcp/{name}?cwd=%2Fprojects%2Fdemo` | 删除指定层的条目，非空请求体返回 `413`。 |
| `POST /api/settings/mcp/{name}/enabled?cwd=%2Fprojects%2Fdemo` | 仅提交 `{"enabled":false}` 或 `{"enabled":true}`。 |

创建和替换提交单个服务器对象。例如下列 JSON 使用远端 HTTP，本地服务可改用 `"transport":{"type":"stdio","command":"docs-server"}`。服务器对象还可带 `enabled`、`concurrency` 和 `autoReconnect`。服务器对象、`transport` 和启停请求都拒绝额外字段，误把 `cwd` 放在这些位置会返回 `422`。请求体解析失败时保留 HTTP 状态码，响应不回显原文。

```json
{"name":"docs","transport":{"type":"http","url":"https://example.com/mcp"}}
```

全局配置在 `<data_dir>/mcp.json`，项目配置在 `<cwd>/.pagent/mcp.json`。文件中的 `servers[]` 每项直接写 `command` 或 `url`，详见 [MCP 配置](../mcp/README.md#配置发现与文件格式)。项目内替换或删除仅继承的全局项会返回 `404`。对继承项执行启停时，管理器会把完整配置连同环境变量或请求头复制到项目文件。此后修改全局项不会更新副本，删除项目覆盖后才重新继承。

**两个配置位置重合时，项目查询只显示全局项**，例如默认数据目录下用用户主目录作为工作区。此时 `source` 为 `global`，`hasProjectOverride` 为 `false`。对这个项目新增、替换、删除或启停都返回 `400 invalid_input`，不会修改全局文件。需要修改全局配置时须省略 `cwd`。

### 从创建会话到接收结果

将 `GET /api/models` 返回的 `models[].id` 原样传给 `POST /api/sessions`，例如下列请求。权限模式可取 `read_only`、`workspace` 或 `full_access`，省略时默认 `workspace`。

```json
{"cwd":"/projects/demo","model":"openai/gpt-5.4","permissionMode":"read_only"}
```

将响应的 `sessionId` 填入 `POST /api/sessions/{id}/messages`，例如发送以下文本。

```json
{"cwd":"/projects/demo","input":[{"type":"text","text":"说明项目的入口"}],"delivery":{"kind":"auto"}}
```

| `delivery` 的写法 | 客户端如何处理 |
| --- | --- |
| `{"kind":"auto"}` | 可开局时启动并返回 SSE，目标回合 `end` 后关闭该响应流。当前轮还在接收输入时返回 `202 queued`，等待吸收。 |
| `{"kind":"auto","detach":true}` | 新开局时返回 `202 started` 和 `turnId`。追加到当前轮时仍为 `202 queued`。 |
| `{"kind":"steer","expectedTurnId":5}` | 只有第 5 轮正在接收输入时才返回 `202 queued`。目标已过期时返回 `409`，不会改投下一轮。 |
| `{"kind":"followUp"}` | 可开局时等待准入，通过并启动后返回 `202 started`。当前轮运行中或前一项正在准入时，安排独立任务并返回 `202 scheduled`，尚无回合号。 |

以提交时会话的受理结果为准。`snapshot.runtime.state` 为 `idle` 只表示没有活动回合。队首任务正在执行准入脚本或会话正在空闲压缩时，快照也显示 `idle`，此时 `auto` 返回 `409`。回合正在停止时也会拒绝新投递。需要把输入限定到指定回合时用 `steer`。

请求体和 `delivery` 都必须是 JSON 对象，`delivery.kind` 必填。`interactive`、`detach` 只能写在 `auto` 内。追加和排队结果会返回 `inputId`，可由请求在顶层提供或让服务分配。标识用于关联通知，重复提交仍按多条消息处理。

## 核心能力设计

### 重连、答复与中止

`GET /api/sessions/{id}/events?cwd=%2Fprojects%2Fdemo` 跨回合保持订阅，首帧 `snapshot` 提供运行状态、`permissionMode`、待启动的 `scheduledIds` 和可选 `pendingInteraction`。有多项待答时，首项放入快照，其余按顺序补发 `interaction_requested`。后续权限改变由 `permission_changed` 通知。每条连接的 SSE `id` 和 `seq` 从 1 重新递增，不能用旧序号恢复历史。断线后可重读 `history` 并从新快照恢复当前状态。

收到 `queued` 后，等 `user_input.id` 确认消息已进入转录。后续任务排队时收到 `input_scheduled.id`，启动时 `start.inputId` 把该标识关联到实际的 `turnId`。若输入被丢弃，对应标识出现在 `input_discarded.ids` 中。前序失败、中止或回滚会放弃尚未启动的任务，重启后不重放内存队列。需要跨轮人工审批的客户端应维持可交互的 `events` 订阅。

同一步的 `tool_call` 在执行前按模型给出的顺序发出，表示模型提出调用，尚不能据此判断是否获准或执行。每批工具完成后，服务按原顺序提交结果，提交成功后才发布 `tool_result`。用 `tool_result.callId` 匹配 `tool_call.id`，`output` 也会包含拒绝、取消或执行错误。回合提前中止时，部分调用可能没有对应结果帧。

`interactive` 默认开启，仅观察的客户端可设为 `false`。根会话统一处理自身和后代的交互。向根会话的 `interactions/{interaction_id}` 提交答复，路径使用 `interaction_requested` 中的 `interaction.id` 或首帧的 `pendingInteraction.id`。`callId` 关联工具调用，一次调用可能发起多次审批。审批中的 `argumentsJson` 保留参数原文。例如拒绝本次申请时提交以下请求体。

```json
{"cwd":"/projects/demo","answer":{"kind":"approval","decision":"rejected"}}
```

审批的 `allowed_once` 只批准本次申请。`rejected` 和 `cancelled` 分别表示拒绝和取消，都会结束当前工具调用，回合可以继续。SSE 断开会解除订阅，回合继续执行。根会话失去最后一名可交互订阅者时，所有待答审批和提问立即以不可用结束，剩余观察者会收到对应的 `interaction_resolved`。此时新交互也直接返回不可用，重连无法补答已关闭的交互。无人值守会话始终无法通过订阅获得交互资格。

要停止活动回合、队首准入或空闲压缩，请向 `POST /api/sessions/{id}/abort` 提交 `{"cwd":"/projects/demo"}`。响应只确认服务已处理请求，回合可能仍在收尾，已发生的文件修改不会撤销。流已建立后的回合失败通过 `end` 中的 `outcome.kind = "error"` 报告。子会话失败也会通过 `child_session` 通知根会话。

### 回滚与文件恢复

**两种回滚都无法撤销。** `rollback` 提交 `{"cwd":"/projects/demo","throughTurnId":5}` 后，服务追加回滚事件，在有效历史和模型上下文中隐藏第 5 轮及当时已有的后续回合。原转录仍在，回合号不会复用，工作区文件保持原状。成功时返回 `promptEstimate`。

`restore` 使用路径中的回合号和正文中的 `cwd`，还会把工作区恢复到该回合开始前。恢复会覆盖文件、清理未忽略的未跟踪文件和目录。建议先预览差异并自行保存重要修改。预览的 `untrackedFiles` 基于当前 Shadow Git 索引，不能当作全部删除清单。

SDK 停止目标会话的活动任务，持会话写锁计算候选窗口。准备失败沿用会话错误映射。文件恢复与转录追加分两步完成，客户端断开不会撤销恢复。恢复文件失败沿用检查点错误映射，此时可能已有部分改动。文件已恢复但转录追加失败时返回 `500 internal_error`，文件保留恢复后的状态。成功时返回 `turnId`、`commitId` 和 `promptEstimate`。没有单独的回滚推送，客户端应重新读取历史。

### 请求错误与服务停机

- 外层中间件校验 `X-Request-Id`，去除首尾空白后需为 1 至 128 个可见 ASCII 字符。缺失或无效时生成 UUID。响应头回传同一标识，访问日志只记录方法、路径、状态、耗时和标识。
- `ApiError` 穷举映射领域错误。进入处理函数前的请求解析失败可能使用不同响应格式。转写服务已关闭返回 `409`，缺少凭据或上游失败返回 `502`。请求中的 `model` 和 `language` 不能改变服务地址或凭据。
- `POST /api/automations/{id}/trigger` 手动触发无人值守回合。服务在开始投递前观察到客户端断开时会取消本次投递，只回收仍未使用、没有写者、后代或其他数据的空会话。投递已经开始时会继续投递并记录结果。其他已受理的普通请求也会在断开后继续处理。
- 停机信号会结束 SSE 和本次服务的巡检。服务等待已受理的处理任务、手动触发的回收或投递及在途阻塞写入完成后释放目录锁。丢弃已开始执行的 `serve_until` 也会触发停机，此时调用方无法据此判断锁是否已释放。
- 服务排空只覆盖本服务的工作，后台回合可能仍在执行。独立守护进程在服务返回后另行等待 `hub().shutdown_all()` 和 `mcp().shutdown_all()`。嵌入方可继续使用保留的运行时副本。

## 数据所有权

- `bind_loopback` 接管运行时，直接使用 `runtime.data_dir()` 取锁，杜绝服务和锁目录错配。写入租约的阻塞任务同时接管锁，调用方取消等待也不会让写入过程失去保护。
- `serve_until` 将运行时、监听器和 `LeaseGuard` 交给独立任务。守卫释放时先读回 `server.json`，只尝试删除与本次写入一致的内容，再释放 `server.lock` 的 OS 文件锁。锁文件本身可能保留。
- 列表、历史和媒体查询把克隆的只读句柄与定位信息移到阻塞线程。SSE 流单独持有订阅，转换时消费事件帧并借用题面，发往客户端的 JSON 拥有自己的字段，不需要再查询运行时。

## 决策记录

1. **独立管理服务锁和订阅**。同一数据目录只允许一个服务持锁。将订阅与回合生命周期分开，使网络中断后仍可继续执行。
2. **守护进程的启动和退出**。标准输出保留给启动方读取端口，诊断写入标准错误。清理租约时仍持有锁，防止新实例已经写入服务信息。
3. **拆分 SDK 与应用服务**。`app-server` 仅依赖 `pagent`。`bind_loopback(runtime)` 从被服务的运行时取得锁目录，避免两者错配。
4. **统一权限字段**。会话、自动化与 SSE 采用同一闭合枚举，默认值委托给 SDK。协议信息不包含沙箱与审批的内部组合。
5. **区分工具准入与配置错误**。回合循环处理 MCP 工具联网被拒的结果。服务器配置接口只映射 MCP 管理器能返回的领域错误。
6. **审批事件保留原始调用信息**。转换事件时保留工具名和原始参数，交给客户端展示，避免解析参数或依赖更早的事件。
7. **区分转写状态和上游故障**。已关闭的转写服务与已停用的 MCP 服务同样返回状态冲突，方便客户端提示用户检查设置。
8. **统一使用完整模型 ID**。HTTP 接口均传递供应商限定的完整 ID（`provider/upstream_id`），拒绝无法确定供应商的旧裸名。
9. **按 SDK 能力分派请求**。会话只读查询、检查点操作和交互答复各走独立入口。题面随帧传递，避免答复先于事件转换时丢失展示数据。
10. **由操作系统分配端口**。守护进程和嵌入服务统一绑定 `127.0.0.1:0`。租约与就绪握手使用监听器返回的地址，客户端无需预设端口范围。
11. **不提供 HTTP/SSE 协议描述导出**。请求、响应和事件类型由各自的处理模块持有，不引入 `schemars`，避免为集中导出暴露内部结构；工具参数与 MCP 的协议描述不受影响。
12. **按投递意图解析用户消息**。用 `delivery.kind` 约束每种意图可携带的字段。后续任务只有在实际开局时才获得回合号，客户端通过输入标识跟踪等待、启动和丢弃；单轮 SSE 在本轮结束时关闭，跨轮通知走会话事件流。
13. **统一设置作用域**。技能与 MCP 设置在查询入口解析可选的工作区路径。MCP 写入拒绝额外字段，删除只接受空正文，防止客户端把项目路径放错位置后误改全局配置。
