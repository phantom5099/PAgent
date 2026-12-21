# AGENTS.md — PAgent 全仓工作宪法（L0 总入口）

> 本文件是 AI 编码代理进入 `PAgent` 纯 Rust 仓库的第一入口。修改任何 crate 前，**必须先阅读对应 `crates/<crate>/README.md`**。
>
> **唯一事实源**：工具链版本、依赖特性、格式化与静态门禁以 `rust-toolchain.toml`、`Cargo.toml`、`clippy.toml`、`rustfmt.toml`、`deny.toml` 与 `.cargo/config.toml` 为准，不在文档中抄写版本列表。
>
> **冲突优先级**：`源码与配置 > 距被改文件最近的 AGENTS.md > 根 AGENTS.md > docs/ > README.md`。

---

## 1. 架构铁律：零公共包、垂直切片、边界序列化

1. **零公共 crate**：全仓禁止任何 `protocol` / `common` / `utils` / `helpers` / `misc` / `shared` / `infra` / `ext` 共享包或杂物文件；共享机械能力直接用外部库（如 `tempfile`）。
2. **类型跟拥有者走**：领域类型归隐藏该设计决策的 crate；被多方依赖的内核库必须满足“可独立发布”（不认识任何调用方，只含自身类型）。
3. **对外 wire 序列化只在 `crates/app-server`**：22 个业务 crate 与 `crates/pagent` SDK 均零 HTTP 入站框架、零 `axum`/`schemars`、零对外 wire `Serialize`；HTTP `*Request` / `*Response` 私有写在 `crates/app-server/src/routes/<feature>.rs` 内，不建通用 `dto/` 汇总包；`ApiError` 通过穷举匹配映射领域错误（无 `_ =>`）。
4. **虚拟工作区双宿主在上、22 个垂直切片在下**：根 `Cargo.toml` 为纯 virtual workspace（无根 `src/`）。顶层由 `crates/pagent`（包名 `pagent`：宿主配置、观测、唯一业务组合根与进程内 Rust SDK）与 `crates/app-server`（包名 `pagent-app-server`：唯一二进制 `pagent`、回环监听/单守护租约与横向 HTTP/SSE 协议边界，工作区依赖仅限 `pagent`）组成；下方 22 个纯垂直能力/领域 crate 零 `std::env::var*`、零 HTTP，平级能力 crate 在 `Cargo.toml` 物理零互引。

---

## 2. 防 AI 打补丁五把机械死锁（硬性）

1. **锁 1 — 闭合 `enum` 状态机与禁通配兜底**：
   - 互斥状态严禁在 `struct` 中堆叠 `bool` / `Option<T>` 拼盘，必须建模为带合法载荷的闭合 `enum`。
   - 内部闭合 `enum` 的 `match` 必须穷举全部变体（`wildcard_enum_match_arm = "deny"`），禁 `_ =>` 与静默忽略新变体的 `if let`；核心领域结构慎派生 `Default` 防 `..Default::default()` 掩盖新字段。
2. **锁 2 — 系统边界铅封（私有字段 Newtype `Parse, don't validate`）**：
   - 跨边界不可信输入必须在入口一次性解析为内部字段非 `pub` 的私有 Newtype；反序列化走 `#[serde(try_from = "...")]`，严禁裸派生 `Deserialize` + `transparent` 绕过校验。
   - 下游内部业务函数只接收已铅封 Newtype，不在深层函数重复写局部防御 `if`。
   - 凭据 Newtype 严禁派生 `Debug` / `Serialize`，手写脱敏输出 `"[REDACTED]"`，仅经 `.expose_secret()` 读取明文。
3. **锁 3 — 零容忍门禁与封杀“借用检查畏难逃避三件套”**：
   - 除 `crates/process-sandbox`（`unsafe_code = "deny"` + `undocumented_unsafe_blocks = "deny"` + 完备 `// SAFETY:`）外，全仓继承 `unsafe_code = "forbid"`。
   - 生产路径禁 `unwrap` / `expect` / `panic!` / `todo!` / `unimplemented!` / `dbg!` / `let _ = fallible()` 与裸 `#[allow(...)]`（仅确有硬理由时用带 `reason` 的 `#[expect]`）。
   - 撞上 Borrow Checker 时优先理顺所有权树、借用 `&T` / `&mut T`、值转移或 `Cow<'_, str>`，严禁无脑 `.clone()` 与滥套 `Arc<Mutex<T>>` / `RefCell<T>`；严禁跨 `.await` 持锁或在 `async` 上下文执行阻塞 I/O。
   - 失去真实生产调用方的死代码与兼容分支当场连根删除。
4. **锁 4 — 无环 DAG 与精干粒度**：
   - 兄弟 crate 与兄弟子模块零横向互引；通用编排层禁特判具体下游工具名；单实现且无外部 I/O 测试接缝价值时禁建空壳 `trait`。
   - 单文件聚焦单一职责（建议 `80–250` 行），单函数 `< 100` 行（`clippy.toml` 硬上限）。
5. **锁 5 — 深模块窄门与禁“同模块连调接力”**：
   - 默认私有，crate 内共享用 `pub(super)` / `pub(crate)`；`lib.rs` 严禁 `pub mod` 敞开内部工序子模块，配合 `unreachable_pub = "deny"` 只按终态意图窄门重导出。
   - 严禁调用方在同一调用链对同一外部模块连调 `>= 2` 步代劳其内部工序；每个 crate 的 `README.md` 在“数据所有权”中说明借用、移动与共享归属，在“核心能力设计”与“决策记录”中说明架构不变量及其理由。

---

## 3. 代码布局、导包、命名、错误与进程契约（对齐 `CareerSim`）

- **模块布局（禁 `mod.rs`）**：统一使用 Rust 2018+ 布局 `foo.rs` + `foo/bar.rs`，全仓硬禁 `mod.rs`（`mod_module_files = "deny"`）。
- **导包格式**：按 `Std` / `External` / `Crate` 三段分组并以 crate 粒度合并（`rustfmt.toml` 配置 `imports_granularity = "Crate"` 与 `group_imports = "StdExternalCrate"`，必须使用 `cargo +nightly fmt`）；禁通配导入 `use foo::*;`。
- **层间命名**：HTTP `*Request` / `*Response`（仅 `crates/app-server`、`camelCase`）、用例输入 `*Input`、持久化载荷 `Create*Record` / `Update*Record`、只读投影 `*View`。
- **错误与观测**：库 crate 统一用 `thiserror` 闭合 `enum` 保留 `#[source]`，不向公开 API 泄漏第三方库错误；仅 `crates/pagent/src/config.rs` 允许读 `std::env::var` / `var_os`。密钥、提示词、模型正文、请求体与工具原始参数严禁进入日志、错误或指标。
- **进程契约与单守护锁**：`pagent-app-server` 产出唯一 HTTP/SSE 守护进程二进制 `pagent`（无多余 CLI 子命令），`stdout` 仅输出就绪握手行 `PAGENT_SERVER_READY:<port>`，全部 `tracing` 日志输出到 `stderr`；配置错误退出码 `78`；服务对 `<data_dir>/server.lock` 持 OS 文件锁 `File::try_lock` 保证同目录单写者且锁目录直接取自被绑定 `AssembledRuntime::data_dir()`；全部资源（锁、租约、订阅、句柄、子进程）使用 RAII `Drop` 对称释放。

### 文档与注释

- 根 `README.md` 面向使用者，介绍项目能力、整体架构、运行环境和必要配置。开发约束、依赖准入与门禁留在 `AGENTS.md`。
- 各 crate 的中文 `README.md` 面向维护者，保留“模块职责”（含文件职责）、“类型定义诠释”、“对外提供入口”、“核心能力设计”、“数据所有权”、“决策记录”六章。用关键公开签名和真实调用片段说明调用条件、结果与失败后果。解释职责边界、关键不变量，以及为何借用、移动或共享数据，谁在何时释放资源。决策按演进顺序编号，写明原因与影响，不标注日期；同一位置发生不同决策时只保留最终方案。
- crate 根与模块用中文 `//!` 说明定位与边界。所有 `pub` API 用中文 `///` 说明调用者需要知道的行为，按需交代错误、副作用、取消和资源生命周期。容易误用的接口可用最小示例演示正确调用。
- 源码内用中文 `//` 解释约束与设计原因，避免逐行复述。以简洁、足以核查为准。复杂算法可展开关键步骤和不变量，`// SAFETY:` 必须完整论证安全前提。
- 行为、接口或结构变化时，同步更新受影响的文档与示例。对照源码、配置和实际调用方核实内容。Rustdoc 示例优先可运行，依赖外部环境或会产生实际副作用时用 `no_run` 验证编译。示例不放真实凭据。

---

## 4. 顶层宿主层与 22 个垂直业务模块拓扑索引

### 4.1 顶层宿主与协议入口 crate（`crates/pagent` 与 `crates/app-server`）

| Crate（目录） | 允许的直接依赖方 | 一句话定位 | 模块规范 |
|---|---|---|---|
| `pagent`（`crates/pagent`） | 仅 `pagent-app-server`（及外部嵌入式 Rust 调用方） | 全仓唯一 `std::env::var*` + `config.yaml` 宿主配置装载、`stderr` 观测、唯一业务组合根与进程内 Rust SDK（零 HTTP 入站框架） | [crates/pagent/README.md](crates/pagent/README.md) |
| `pagent-app-server`（`crates/app-server`） | 无（唯一二进制 `pagent` 入口，工作区依赖仅限 `pagent`） | 本地回环 HTTP/SSE 服务端、wire DTO、`ApiError`、`server.lock` 与 `server.json` 单守护租约（零业务 crate 直依赖） | [crates/app-server/README.md](crates/app-server/README.md) |

### 4.2 下层垂直划分模块集（22 个纯领域/能力 crate，零 `std::env::var*`、零 HTTP，生产与测试同准入）

| Crate | 允许的直接依赖方 | 一句话定位 | 模块规范 |
|---|---|---|---|
| `process-sandbox` | 仅 `sandbox` | 跨平台纯 Rust OS 进程隔离（Linux `bwrap` / macOS Seatbelt / Windows 受限令牌 + Low IL + 能力 SID + Job Object） | [crates/process-sandbox/README.md](crates/process-sandbox/README.md) |
| `sandbox` | `approval` / `tool` / `hook` / `tools-fs` / `tools-shell` / `tools-web` / `tools-browser` / `mcp` / `turn-loop` | 单次执行的文件与网络边界、工作区与临时目录可写根、写目标规范化与复检、统一 SSRF 字面 IP/DNS 校验与进程沙箱分流 | [crates/sandbox/README.md](crates/sandbox/README.md) |
| `approval` | `turn-loop` / `agent` / `pagent` | 工作区绑定的执行授权与文件、Shell、网络、外部变更的单次批准 `AllowedOnce` 准入判定（无缓存，无在线交互即 `Unavailable`） | [crates/approval/README.md](crates/approval/README.md) |
| `tool` | `tools-*` / `subagent` / `skill` / `mcp` / `turn-loop` / `pagent`（`agent` 仅 dev-dep） | 零 `session` 依赖的工具稳定契约（`Tool`、`ToolSpec`、`PreparedCall`、`ToolContext` 与 `ToolRegistry`） | [crates/tool/README.md](crates/tool/README.md) |
| `hook` | `agent` / `turn-loop` / `pagent` | 生命周期钩子运行器，独占 `<data_dir>/hooks.yaml` 加载、事件匹配和脚本协议，在当前策略快照下经 `sandbox` 执行（无提权） | [crates/hook/README.md](crates/hook/README.md) |
| `checkpoint` | 仅 `pagent` | Shadow Git 裸仓库快照管理（回合起止 `git add` + `git diff` 判定落盘、列表、diff 预览、排除 `.git` 的安全恢复与会话仓库回收） | [crates/checkpoint/README.md](crates/checkpoint/README.md) |
| `tools-fs` | 仅 `pagent` | 无限制只读工具（`read_file`/`list_dir`/`glob_files`/`grep_search`）与结构化预检原子写入（含私有 V4A `apply_patch`） | [crates/tools-fs/README.md](crates/tools-fs/README.md) |
| `tools-shell` | 仅 `pagent` | 零正则扫描沙箱化 Shell 工具（自管 `<data_dir>/jobs`、`execute_command`/`read_job_output`/`stop_job`、提权重试、`256 KiB -> 16 KiB` 缓冲与整树回收） | [crates/tools-shell/README.md](crates/tools-shell/README.md) |
| `tools-web` | 仅 `pagent` | SSRF 防护 Web 工具（`fetch_url` / `web_search`，DNS 预解析、手工重定向校验与 1 MiB 限流） | [crates/tools-web/README.md](crates/tools-web/README.md) |
| `tools-browser` | 仅 `pagent` | 回环 CDP 浏览器工具（`browser_navigate` / `browser_snapshot` / `browser_click` / `browser_type`、域名白名单与原子 IIFE 校验） | [crates/tools-browser/README.md](crates/tools-browser/README.md) |
| `tools-ask-user` | 仅 `pagent` | `ask_user` 结构化提问工具（严格校验单选/多选/自由文本不变式） | [crates/tools-ask-user/README.md](crates/tools-ask-user/README.md) |
| `tools-todo` | 仅 `pagent` | `todo_write` / `todo_read` 工具（独占 `TodoStatus` 格式，从最后一次有效回合转录读取） | [crates/tools-todo/README.md](crates/tools-todo/README.md) |
| `subagent` | 仅 `pagent` | 多智能体协作工具（`spawn_agent` / `send_message` / `wait_agent` / `list_agents` / `interrupt_agent`，经 `agent` 端口操作） | [crates/subagent/README.md](crates/subagent/README.md) |
| `skill` | 仅 `pagent` | `SKILL.md` 全局/项目覆盖发现、frontmatter 解析与 `use_skill` 工具 | [crates/skill/README.md](crates/skill/README.md) |
| `mcp` | 仅 `pagent` | MCP 单飞懒连接池、沙箱化 Stdio、SSRF 防护 HTTP 与 `manage_mcp`/`mcp_search`/`mcp_call` | [crates/mcp/README.md](crates/mcp/README.md) |
| `transcription` | 仅 `pagent` | 音频格式校验、转写配置解析与按需取凭据，支持 OpenAI 兼容、DeepSeek 和 MiMo 转写协议 | [crates/transcription/README.md](crates/transcription/README.md) |
| `scheduler` | 仅 `pagent` | 标准 5 段 UTC Cron（Vixie OR 语义）、持久化定时自动化任务管理与触发驱动 | [crates/scheduler/README.md](crates/scheduler/README.md) |
| `session` | `context` / `checkpoint` / `tools-todo` / `subagent` / `scheduler` / `turn-loop` / `agent` / `pagent` | 顶层与子会话树 JSONL 转录、内容寻址媒体资产、UI 历史折叠与回合期旁路排他写句柄 | [crates/session/README.md](crates/session/README.md) |
| `llm` | `context` / `turn-loop` / `pagent` | 中立模型消息、内置 `models.json` 目录与模型选择、单名凭据加载及多协议 SSE 客户端 | [crates/llm/README.md](crates/llm/README.md) |
| `context` | `turn-loop` / `agent` | 唯一 `TranscriptRecord ↔ ModelMessage` 投影翻译、旧回合微压缩与 Tier-2 摘要压缩 | [crates/context/README.md](crates/context/README.md) |
| `turn-loop` | 仅 `agent` | 单回合 ReAct 主循环、项目规则装载与提示词和工具目录冻结、保序工具波次、统一审批调度与钩子 | [crates/turn-loop/README.md](crates/turn-loop/README.md) |
| `agent` | `subagent` / `scheduler` / `pagent` | `SessionHub` + 每会话 `SessionActor`、多智能体树/收件箱/自动唤醒、热更新权限 `watch`、交互收敛、检查点恢复与帧广播 | [crates/agent/README.md](crates/agent/README.md) |

---

## 5. 测试、门禁、Git 与双层独立复核

- **四道本地硬门禁**（汇报前全绿必过）：
  1. `cargo +nightly fmt --all -- --check`
  2. `cargo clippy --workspace --all-targets -- -D warnings`
  3. `cargo test --workspace`
  4. `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
- **双层独立只读复核（硬性）**：每个 crate 完成后派独立只读子智能体按 [docs/review.md](docs/review.md) 执行 9 项探针复核；每个里程碑结束时再派独立只读子智能体执行全局 DAG 与扇入复核；`0 Blocker / 0 Major` 方可放行。
- **测试规范**
  - 修改生产逻辑时，必须用测试覆盖改动的行为并实际运行，优先复用已有用例。仅修改不影响行为的文案或格式时不新增测试。模块单测放同级 `tests.rs`（`#[cfg(test)] mod tests;`），黑盒契约测试放 `tests/`。
  - **一次性回归验证**仅用于确认本次修改没有破坏既有行为。临时用例实跑通过后，在本轮交付前删除，并清理随之失去用途的测试夹具、辅助函数和测试依赖。不得通过删除失败用例让门禁通过。
  - **长期保留的测试**必须独立验证现行业务规则、公开契约或关键不变量。已有用例覆盖同一行为时，优先合并重复场景。若某条用例是权限隔离、取消安全或数据一致性等关键行为的唯一保障，必须保留。
  - 严禁文案断言、类型形状断言、存在性/导出断言、常量钉死、测试内重写算法、源码正则扫描、恒真占位、重复用例 8 类无效测试。
- **Git 边界**：仅用户当前轮显式要求时执行 `git add` / `commit` / `push` / `reset` 等写操作；只读查询可自主执行。
