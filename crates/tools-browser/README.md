# 通过本机 CDP 操作浏览器（`tools-browser`）

## 模块职责

模型通过 Chrome DevTools Protocol（CDP）连接已运行的浏览器，导航、读取页面文本、点击元素或填写表单。宿主需提供能执行 `Page.navigate` 和 `Runtime.evaluate` 的本机 WebSocket 端点。工具不启动浏览器，也不为会话分配独立标签页。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开浏览器工具的统一注册入口。 |
| `src/tools.rs` | 实现导航、页面快照、点击和输入，准备导航目标并在执行页面操作时检查当前域名。 |
| `src/cdp.rs` | 校验本机调试地址与导航目标，按会话维护允许访问的域名，通过 WebSocket 发送浏览器调试命令。 |
| `src/tests.rs` | 验证调试端点限制、导航目标检查和会话间域名隔离，确认导航 URL 解析错误不回显密码和查询参数中的令牌。 |
| `Cargo.toml` | 声明 WebSocket 通信、地址解析和沙箱检查所需的依赖。 |

## 类型定义诠释

- `LoopbackCdpUrl` 表示调试端点。只接受 `ws://`，主机限 `127.0.0.1`、`[::1]` 或 `localhost`。省略或留空 `cdp_url` 时使用 `ws://127.0.0.1:9222/devtools/browser`。
- `NavTargetUrl` 表示准备访问的 HTTP 或 HTTPS 地址。导航目标和调试端点都拒绝内嵌凭据与零端口。导航目标另需通过公网地址检查。
- `DomainWhitelistStore` 按当前会话 ID 保存已登记的主机名。匹配时忽略主机名大小写，子域名须单独登记。端口、标签页和 CDP 端点不参与这个键。三个类型均在包内使用。

## 对外提供入口

### 注册签名与调用

```text
pub fn register_browser_tools(builder: &mut ToolRegistryBuilder)
```

```rust
let mut builder = tool::ToolRegistry::builder();
tools_browser::register_browser_tools(&mut builder);
let tools = builder.build();
```

### 模型调用

以下调用都可另传 `cdp_url`。使用自定义端点时，每次调用都应传入目标页面的调试地址。连接失败时工具错误可能包含完整地址，请勿在 `cdp_url` 中携带密钥。

| 工具 | 输入示例 | 成功结果 |
| --- | --- | --- |
| `browser_navigate` | `{"url":"https://example.org/"}` | 规范化的请求 `url`、登记的 `allowed_domain` 和 `frame_id`。返回只说明导航命令成功，页面可能仍在加载。 |
| `browser_snapshot` | `{}` | 当前 `url`、`document.body.innerText` 提取的 `text` 和 `truncated`。最多保留 32768 个 UTF-16 代码单元。 |
| `browser_click` | `{"selector":"button.submit"}` | 点击第一个匹配的元素后返回 `{"ok":true}`。 |
| `browser_type` | `{"selector":"input[name=q]","text":"Rust"}` | 聚焦元素、设置 `value` 并触发 `input` 和 `change` 后返回 `{"ok":true}`。 |

## 核心能力设计

1. 四项工具均按串行调用调度。只有导航声明联网能力。准备时校验地址和字面 IP，回合引擎放行后再检查 DNS 结果并发送 `Page.navigate`。成功后登记请求中的主机，跨域重定向不会自动登记新主机。
2. 其余操作要求本会话已有登记。工具在同一次 `Runtime.evaluate` 中检查当前页面协议和主机，然后读取或操作 DOM，减少检查与执行之间页面变化的风险。快照返回后还会复查 URL。页面触发的跳转或子资源请求仍由浏览器自身处理。
3. 空白选择器、元素未找到、页面主机未登记、调试命令失败、取消或超时都返回工具错误。导航 DNS 检查单独限时 20 秒。单条 CDP 命令的连接、发送和收包共用另一个 20 秒时限，最多检查 256 帧。

## 数据所有权

- 四个工具共享 `Arc<DomainWhitelistStore>`。每次调用借用当前会话 ID，短暂加锁登记或复制主机列表，随后释放锁再等待网络。会话关闭时导航工具移除该 ID 的记录，浏览器中的页面仍然存在。
- 导航计划接管目标和调试地址。每条命令独占一条短连接，借用取消令牌。命令结束或取消后释放连接，已发出的页面操作可能已经生效。

## 决策记录

1. 将浏览器操作独立成包，通过 `sandbox` 复用公网地址检查。
2. 把主机检查和 DOM 操作合入一次页面求值，避免分两条命令时在检查后切换页面。
3. 将导航的联网准入交给回合引擎，保留会话内的主机登记和页面复检。
4. 按运行时共享工具组。调用时读取会话 ID，按会话清理主机记录。
