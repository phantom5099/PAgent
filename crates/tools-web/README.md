# 网页抓取与网络搜索（`tools-web`）

## 模块职责

`fetch_url` 抓取指定公网网页，`web_search` 向用户选定的服务提交查询。两个工具共享网络访问约束。宿主提供配置和按名称查找环境变量的函数，回合循环负责审批。

### 文件职责

| 文件 | 职责 |
|---|---|
| `src/lib.rs` | 共享连接池，按配置注册工具，序列化工具结果 |
| `src/config.rs` | 解析服务地址、密钥变量名和调用顺序 |
| `src/http.rs` | 检查 URL 与 DNS 结果，处理公网 GET 跳转，限制响应体大小 |
| `src/fetch.rs`、`src/html.rs` | 前者执行网页抓取，后者提取正文、还原 HTML 实体 |
| `src/search.rs` | 解析查询，按顺序尝试服务，控制总时限，区分列表和带引用的回答 |
| `src/search/openai.rs` | 通过 Responses 调用托管搜索，保留回答和行内引用 |
| `src/search/deepseek.rs`、`src/search/brave.rs`、`src/search/tavily.rs` | 各自完成认证、请求编码和搜索结果映射 |
| `src/search/duckduckgo.rs` | 从轻量网页中提取标题、链接和摘要 |
| `src/tests.rs`、`src/http/tests.rs`、`src/search/duckduckgo/tests.rs` | 分别验证配置和 URL 约束、本地模拟服务交互、网页结果提取 |
| `Cargo.toml` | 声明 HTTP、异步读取、工具契约和沙箱依赖。 |

## 类型定义诠释

- `WebConfig` 通过反序列化构造。内部的 `Provider` 数组按尝试顺序排列，空数组表示关闭搜索。驱动与它使用的参数放在同一个枚举变体中。
- `CheckedWebUrl` 保存已通过协议、凭据、端口和字面 IP 检查的 HTTP 或 HTTPS 目标。域名在实际连接时还要经过 `SsrfSafeResolver` 检查。
- `Query` 保存非空查询和结果数量。`SearchOutput::Results` 返回标题、链接、摘要列表。`SearchOutput::Answer` 返回原文与包含起止位置的链接引用。
- `Failure::Next` 允许尝试配置中的下一项，`Failure::Stop` 结束本次搜索。

## 对外提供入口

### 注册签名

```text
pub fn register_web_tools(
    builder: &mut ToolRegistryBuilder,
    config: &WebConfig,
    lookup: fn(&str) -> Option<String>,
)
```

### 宿主调用

`pagent` 把 `config.yaml` 的 `web` 节反序列化为 `WebConfig`，在装配工具时调用 `register_web_tools(&mut builder, web, read_env_value)`。`read_env_value` 按变量名查询单个值。下面演示没有搜索配置的宿主如何注册抓取工具。

```rust
use tool::ToolRegistry;
use tools_web::{WebConfig, register_web_tools};

let mut builder = ToolRegistry::builder();
register_web_tools(&mut builder, &WebConfig::default(), |_| None);
let tools = builder.build();
```

### 模型调用

- `fetch_url` 接收 `{"url":"https://example.org/","max_bytes":131072,"timeout_ms":20000}`。后两项可省略，示例为默认值。字节预算限制在 1024 至 1048576，总时限限制在 1000 至 60000 毫秒。结果包含最终 `url`、HTTP `status`、`content_type`、`truncated` 和 `content`。HTML 提取为可读文本。即使返回 404 也可能成功读取正文，调用方需检查 `status`。
- `web_search` 只接受 `{"query":"Rust async","max_results":5}` 这样的具名参数。查询去除首尾空白后不能为空。`max_results` 默认为 5，超出 1 至 10 时拒绝请求。结果保留 `query`，列表模式返回 `results`，每项含 `title`、`url`、`snippet`。OpenAI 返回 `text` 和 `citations`，引用含标题、链接及按字符计的 `start_index`、`end_index`。列表上限不裁剪引用。

## 核心能力设计

### 启用搜索

省略 `web`、省略 `web.search` 或设置 `web.search: disabled`，都只提供网页抓取。只想使用一家服务时，写到 `primary` 即可。

```yaml
web:
  search:
    primary: deepseek
    fallbacks: [brave, duckduckgo]
    providers:
      brave:
        apiKeyEnv: MY_BRAVE_KEY
```

每次从首选服务开始，仅按 `fallbacks` 顺序切换，每家最多一次。上例允许将同一条查询发给三家服务，可能产生多笔费用。`providers` 只配置参数，排列顺序不影响调用顺序。服务的协议、主机或有效端口与默认地址不同时，须显式填写 `apiKeyEnv`。自定义 `baseUrl` 不能含查询串或片段。`apiKeyEnv` 只能包含 ASCII 字母、数字和下划线，不能以数字开头。密钥值只放在环境变量里。

| 服务 | 默认 `baseUrl` | 默认密钥变量 | 调用方式 |
|---|---|---|---|
| `deepseek` | `https://api.deepseek.com/v1/tools` | `DEEPSEEK_API_KEY` | POST `/search`，查询最多 128 个 Unicode 字符 |
| `brave` | `https://api.search.brave.com/res/v1` | `BRAVE_SEARCH_API_KEY` | GET `/web/search`，查询最多 600 个 Unicode 字符、75 个以空白分隔的词 |
| `tavily` | `https://api.tavily.com` | `TAVILY_API_KEY` | POST `/search`，把命中内容映射为摘要 |
| `openai` | `https://api.openai.com/v1` | `OPENAI_API_KEY` | POST `/responses`，上游 `model` 默认 `gpt-6.3-astra` |
| `duckduckgo` | 固定访问 `https://html.duckduckgo.com/html/` | 无 | GET 轻量搜索页，无配置项 |

OpenAI 搜索只提交查询和托管搜索配置，不携带会话、系统提示词或工作区。搜索结果中的链接不会自动抓取。

### 访问与停止条件

1. 两项工具可并行，都声明联网能力。回合引擎放行后才初始化 HTTP 客户端，读取当前尝试所需的凭据。客户端构造失败不会缓存，下次尝试可重新初始化。
2. 客户端禁用代理和自动跳转，检查字面 IP 和 DNS 返回的全部地址。网页抓取和 DuckDuckGo 最多手动跟随五次跳转，每一跳都重新检查。带认证的请求禁止跳转。
3. 网页抓取到达字节上限后以 `truncated` 指示是否还有内容。搜索 JSON 超过 1 MiB 时终止，DuckDuckGo 只解析轻量页面前 128 KiB。
4. 一次搜索的所有尝试共用 20 秒。凭据缺失或无效、查询超过驱动限制、连接失败、HTTP 401、402、403、429、503 或 Tavily 的 432、433 允许尝试下一家。没有显式备用或全部尝试失败时返回工具错误。
5. 空列表是成功结果，立即返回。取消、总时限耗尽、请求发出后执行状态不明、响应中断、JSON 无法解析或回答未完成时停止并返回错误。此时不会把同一条查询再交给备用服务。

## 数据所有权

- 注册函数短暂借用配置和注册表，工具各持有一份 `Arc<WebClient>`，以便跨调用复用同一个连接池。搜索工具共享配置中不可变的服务数组，各次调用独立遍历。
- 准备阶段借用参数文本，执行闭包接管解析后的查询或 URL，避免审批等待期间依赖调用方的缓冲区。一次搜索借用同一份查询，每次尝试独立取得密钥。请求结束后释放密钥，连接池不保存默认认证头。
- 读取响应时把有限的字节移入缓冲区。驱动将解析后的标题、链接、回答等字符串移入结果，序列化时临时借用查询词，最终由工具结果持有 JSON 文本。

## 决策记录

1. 将联网工具独立成包，只依赖工作区内的 `tool` 和 `sandbox`，复用公网地址判定。
2. 禁用代理和自动重定向，逐跳检查实际连接目标。读取受总时限约束，错误剥离原始请求地址。
3. 联网准入交给回合循环统一判定。工具只声明能力。
4. 搜索默认关闭，须显式选择首选和可接收查询的备用服务，避免隐式向第三方转发。仅在可切换故障时按序尝试备用，空结果、取消或发送后状态不明即停；获准执行后按需创建客户端并读取凭据，跨源地址须显式指定 `apiKeyEnv`，只缓存成功初始化的客户端以便失败后重试。
