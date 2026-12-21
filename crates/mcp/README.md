# MCP 配置、连接复用与远端工具调用（`mcp`）

## 模块职责

按工作区合并全局 `<data_dir>/mcp.json` 与项目 `<cwd>/.pagent/mcp.json`，按需启动本地 Stdio 服务或连接远端 Streamable HTTP 服务。模块管理握手、工具发现、调用与断连。回合引擎根据每个阶段声明的访问需求决定是否发起审批。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开 MCP 服务器管理、配置类型与工具注册入口。 |
| `src/types.rs` | 定义服务器名称、地址、作用域、传输方式与连接状态，校验配置并隐藏敏感字段。 |
| `src/config.rs` | 识别全局与项目配置位置是否重合，读写各层的 `mcp.json`，解析当前工作区实际采用的服务器配置。 |
| `src/pool.rs` | 协调配置更新与连接复用，合并并发握手，按传输方式声明联网需求，处理重连并撤销失效的连接。 |
| `src/jsonrpc.rs` | 构造 JSON-RPC 请求和通知，解析响应、远端工具清单及调用结果。 |
| `src/stdio.rs` | 在当前执行策略下启动本地服务器，通过标准流收发消息，匹配请求与答复并回收进程。 |
| `src/http.rs` | 校验目标地址和重定向，管理请求头、超时和响应大小，解析 HTTP 返回的 RPC 消息。 |
| `src/tools.rs` | 实现服务器管理、工具检索与调用，用缓存的只读提示安排并发，用实际连接的工具目录声明外部变更。 |
| `src/error.rs` | 统一表达配置无效、连接失败、访问受限、协议错误和取消。 |
| `src/tests.rs` | 验证配置覆盖与并发修改、HTTP 访问声明、进程复用边界和配置撤销。 |
| `src/pool/tests.rs` | 模拟已有 HTTP 连接，验证重连被拒、审批期间禁用和等待显式恢复时的并发行为。 |
| `Cargo.toml` | 声明 HTTP、JSON、工具和沙箱依赖，支持远端服务与本地子进程两种传输。 |

## 类型定义诠释

- `McpServerName` 接受去除首尾空白后长度为 1 至 64 的 ASCII 字母、数字、连字符和下划线。`McpUrl` 只接受带主机且无内嵌凭据的 HTTP(S) 地址。解析 URL 时不查询 DNS，网络限制在实际访问时检查。
- `McpTransport` 选择本地 Stdio 命令或远端 HTTP 地址。`McpServerConfig::new` 消费 `McpServerConfigInit`，检查命令、参数、环境变量或请求头。并发上限缺省为 3，超出 1 至 16 的值会调整至最近边界。
- `McpScope` 决定读写哪一层配置，`McpSource` 说明条目的实际来源。`McpServerEntry` 返回生效配置、来源、是否覆盖全局项及连接状态。
- `McpConnectionState` 区分已禁用、空闲和已连接。只有工作区查询才能匹配池中的连接并返回工具数量。全局查询的启用项都显示为空闲。

## 对外提供入口

### 配置发现与文件格式

宿主向 `McpManager::new` 传入数据目录。独立守护进程优先使用非空的 `PAGENT_HOME`，缺省使用 `~/.pagent`。全局列表只读 `<data_dir>/mcp.json`。工作区列表再读 `<cwd>/.pagent/mcp.json`，按名称用项目项整体覆盖全局项，包括已禁用的项目项。管理器只在这两个位置读配置，不向工作区的父目录查找。文件缺失或仅有空白时该层视为空列表。

**项目配置与全局配置指向同一位置时，该工作区只有全局层。** 例如使用默认数据目录，并把用户主目录作为工作区。列表、提示词摘要和连接使用全局配置，列表中的 `source` 为 `Global`，`has_project_override` 为 `false`。该工作区的创建、替换、删除和启停都返回 `McpError::InvalidConfig`。显式指定 `McpScope::Global` 仍可写入，其他工作区可照常覆盖。

两层文件使用同一种 JSON 格式。`servers` 数组中每项直接给出 `name` 和 `command`、`url` 二者之一。本地命令可带 `args`、`env`，HTTP 地址可带 `headers`。`enabled` 和 `autoReconnect` 默认开启。

```json
{
  "servers": [
    {"name":"local","command":"docs-server","args":["--stdio"]},
    {"name":"docs","url":"https://example.com/mcp"}
  ]
}
```

同一文件内，服务器名称去除首尾空白后必须唯一。读取时发现重名会返回 `McpError::InvalidConfig`。查询、连接和配置修改都在读取该文件时停止，避免列表展示的条目与实际连接目标不同。请先修正文件中的重名项。项目和全局分开检查，仍可同名覆盖。JSON 解析失败时只报告行列位置，避免把请求头或环境变量的原值写入诊断。

### HTTP 调用与项目覆盖

[应用服务](../app-server/README.md#设置查询与-mcp-写入)用查询参数 `cwd` 指定项目，省略时选全局。假设就绪端口为 `54321`，向 `POST http://127.0.0.1:54321/api/settings/mcp?cwd=%2Fprojects%2Fdemo` 提交以下请求体，即可在 `/projects/demo` 创建上例的 `docs` 项。HTTP 每次提交一个对象，使用 `transport.type` 区分 `http` 和 `stdio`，其余传输参数也放入 `transport`。把 `cwd` 放进请求体会被拒绝。

```json
{"name":"docs","transport":{"type":"http","url":"https://example.com/mcp"}}
```

`PUT` 和 `DELETE` 只操作指定层，目标仅存在于其他层时返回 `404`。若项目仅继承全局的 `docs`，向 `POST /api/settings/mcp/docs/enabled?cwd=%2Fprojects%2Fdemo` 提交 `{"enabled":false}` 会把**完整配置**复制到项目文件并禁用，启用时也会复制。环境变量和请求头的值会随之落盘，提交项目文件前需检查其中的敏感信息。副本不会随全局配置更新。向 `DELETE /api/settings/mcp/docs?cwd=%2Fprojects%2Fdemo` 发送空请求体即可删除项目覆盖，恢复继承。

### Rust 入口

以下摘录配置、管理与工具注册的公开签名。

```text
impl McpServerConfig {
    pub fn new(init: McpServerConfigInit) -> Result<Self, McpError>
    pub const fn name(&self) -> &McpServerName
    pub const fn enabled(&self) -> bool
    pub const fn transport(&self) -> &McpTransport
    pub const fn concurrency(&self) -> usize
    pub const fn auto_reconnect(&self) -> bool
}

impl McpManager {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self
    pub fn list_servers(&self, scope: &McpScope) -> Result<Vec<McpServerEntry>, McpError>
    pub fn format_prompt_summary(&self, cwd: &Path) -> Option<String>
    pub async fn create_server(&self, scope: &McpScope, server: McpServerConfig)
        -> Result<(), McpError>
    pub async fn update_server(&self, scope: &McpScope, target: &McpServerName, server: McpServerConfig)
        -> Result<(), McpError>
    pub async fn delete_server(&self, scope: &McpScope, target: &McpServerName)
        -> Result<(), McpError>
    pub async fn set_server_enabled(&self, scope: &McpScope, target: &McpServerName, enabled: bool)
        -> Result<(), McpError>
    pub async fn shutdown_all(&self)
}

pub fn register_mcp_tools(builder: &mut ToolRegistryBuilder, manager: Arc<McpManager>)
```

`new` 只绑定数据目录。`list_servers` 和 `format_prompt_summary` 同步读取配置，不发起握手。前者返回读盘或解析错误，后者遇到错误时记录告警并返回 `None`，没有已启用项时也返回 `None`。

`app-server/src/routes/settings.rs` 在请求指定的作用域内新增服务器。同层重名返回 `AlreadyExists`，在项目中新增与全局同名的条目则建立覆盖。成功仅表示配置已提交，启动进程或连接远端要等到工具实际使用它。

```rust
let req = mcp_request(input)?;
let scope = query.mcp_scope();
let cfg = parse_mcp_config(req, &request_id)?;
deps.mcp()
    .create_server(&scope, cfg)
    .await
    .map_err(|err| ApiError::from_mcp(&err, request_id))?;
Ok(Json(SettingsOkResponse { ok: true }))
```

## 核心能力设计

### 工具发现与调用

`pagent` 在装配时注册三个工具，共享运行时中的管理器。每轮提示词只需带上已启用的服务器摘要。

- `manage_mcp` 查询状态、连接、断开、重连或列举已发现的工具。目录不超过 15 项时直接展示定义，超过时只显示前 15 项的名称并引导检索。
- `mcp_search` 只搜索已连接的工具，先对匹配结果排序，再按 `limit` 截断。
- `mcp_call` 先选择服务器和传输，再依据实际连接的工具目录确定调用需求。缓存中的 `readOnlyHint` 只用于并发调度，未明确只读时串行执行。

### 两次判定的边界

1. HTTP 握手或复用连接都声明 `Access::Network`，每次操作重新判定。显式 HTTP 重连在通过联网判定后才替换旧槽，审批被拒时原连接保留。Stdio 通过 `sandbox` 启动，只在配置、来源、会话标识和执行策略都一致时复用。
2. 握手后按实际工具目录判定外部变更。只有明确声明 `readOnlyHint: true` 的工具按只读处理，其余声明 `Access::ExternalMutation`。第二阶段获准后才在同一连接上发出调用，沿用本次网络许可。若被拒绝，已经发生的握手不会撤销。

HTTP 禁用代理和自动重定向，每跳重新检查目标。跨源时不传递自定义请求头和 MCP 会话标识，仍会将请求体发往新目标。命中地址限制时返回 `SsrfBlocked`。受限 Stdio 缺少运行器时返回 `SandboxUnavailable`。

### 连接复用与配置更新

池按工作区路径和服务器名查找连接。同一槽内的并发请求共用一次成功的初始化和工具发现，失败后允许再次尝试。`autoReconnect: false` 允许首次按需连接。已有断开记录时，后续隐式调用返回 `Transport`，直到显式连接成功。

管理器先取得提交锁，再访问连接池。写入配置并移出失效连接的操作由同一阻塞任务负责，释放锁后才等待进程回收。调用方放弃等待不会撤回已提交的更改。旧槽取消会阻止等待握手或并发许可的调用继续，已经发出的请求仍可能在远端生效。

## 数据所有权

- `McpManager` 的克隆共享提交锁和连接池。`PoolSlot` 持有配置快照和取消令牌，`OnceCell` 保存初始化成功的 `Arc<LiveServer>`。并发调用在池锁外等待握手，连接内的信号量控制同时发送的调用数量。
- `PendingConnection` 借用管理器并共享选定的槽。第一阶段消费连接计划，把实际连接和参数移入下一阶段，避免审批期间换到另一台服务器。联网许可不随连接保存。
- `McpUrl` 的调试输出只含源站，传输配置的调试输出隐藏环境变量和请求头的值。配置文件仍会保存这些值，工作区覆盖也会写入完整配置。
- Stdio 客户端一次取走写入通道、终止守卫和线程句柄，在锁外关闭通道、请求终止进程树并等待线程。回收线程先等输出管道排空，再等待直接子进程退出。宿主停机时调用 `shutdown_all` 移出当前连接并通知取消。

## 决策记录

1. 将 MCP 配置和传输收在独立模块。组合根注入摘要与工具，回合引擎无需识别具体服务器。
2. 固定注册三个工具，按目录大小决定是否展示完整定义，避免把所有远端参数都放入提示词。并发握手共享结果，配置更新统一撤销旧槽，避免重用失效连接。
3. **按传输方式划分授权生命周期**。Stdio 进程只能在启动边界内复用。HTTP 即使复用连接，每次操作也要独立取得联网资格，并在真正发包前服从连接槽的取消信号。
4. **按调用阶段报告访问需求**。握手前可以确定传输方式和目标地址，握手后才能确认远端工具的只读提示。MCP 分阶段报告事实，回合循环负责审批，拒绝 HTTP 重连时不替换原连接。
5. **移除审批展示用的目标文本**。连接和远端操作只报告联网或外部变更需求，实际调用仍绑定已选中的连接。
6. **读取单层配置时拒绝重名**。读取时按解析后的名称判重，保留有效配置的原有顺序和跨层覆盖规则，避免列表展示与实际连接条目不一致。
7. **配置位置重合时保留全局层**。先规范化目录，文件存在符号链接时再解析目标。即使尚未创建文件，也能在首次写入前识别目录重合。所有配置变更共用同一读改写入口，避免项目操作覆盖全局数据。
