# 模型目录、按需鉴权与流式推理（`llm`）

## 模块职责

加载内嵌的 `models.json`，校验默认模型和压缩模型，按模型能力检查图片与音频输入。推理时选择供应商协议，读取本次调用的凭据，并将不同协议的流式响应还原为统一的消息和工具调用。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开模型目录、通用消息和流式推理接口，隐藏供应商协议实现。 |
| `models.json` | 保存随程序发布的供应商端点、凭据变量名、上游模型 ID、供应商默认项和能力参数。 |
| `src/catalog.rs` | 解析内置目录，选择默认模型和压缩模型，检查输入是否符合模型能力。 |
| `src/client.rs` | 按模型选择协议，为每次请求取得凭据，按需创建并复用 HTTP 客户端。 |
| `src/types.rs` | 定义各协议共用的消息、内容片段、工具调用、流式增量和用量结构。 |
| `src/openai_chat.rs` | 构造 Chat Completions 请求，将分散在多个响应片段中的文本和工具参数合并起来。 |
| `src/openai_responses.rs` | 构造 Responses 请求，按事件类型和输出项标识还原文本与工具调用。 |
| `src/transport.rs` | 发送 HTTP 请求，消费 SSE 数据流，处理取消并限制错误响应的读取范围。 |
| `src/secret.rs` | 校验并封装 API 密钥，格式化输出时隐藏明文。 |
| `src/error.rs` | 将目录解析、凭据、请求、协议与取消错误统一为模型调用错误。 |
| `src/tests.rs` | 验证流式响应合并、凭据脱敏与错误摘要。 |
| `src/catalog/tests.rs` | 验证同名模型路由、默认与压缩选型、非法目录和多模态输入限制。 |
| `src/openai_chat/tests.rs`、`src/openai_responses/tests.rs` | 验证 Chat、DeepSeek 和 Responses 请求体使用各供应商的原始模型 ID。 |
| `src/client/tests.rs` | 验证取消和协议拒绝时不读取凭据、无有效密钥时不创建客户端，以及并发请求共享连接池并隔离凭据。 |
| `Cargo.toml` | 声明 HTTP、SSE 和 JSON 依赖，模型客户端独立处理出站请求。 |

## 类型定义诠释

- `ModelCatalog` 按完整 ID 索引模型和供应商配置。`ModelEntry.id` 是 `供应商/上游模型 ID`，例如 `openai/gpt-5.4`。`name` 仅供展示，`provider` 标识供应商。条目还提供上下文窗口、输出上限和 `ModelCapabilities` 声明的图像、音频与推理能力。
- `ModelSelection` 保存校验过的默认模型和可选压缩模型。选择失败时，`ModelSelectionError` 区分目录没有默认值、默认模型未知和压缩模型未知。
- `CompletionRequest` 携带模型 ID、系统指令、消息历史和工具定义。`StreamDelta` 逐段传出正文或推理内容，`CompletionResponse` 汇总文本、推理结果、工具调用和用量。
- `ModelClient` 定义流式推理接口，`HttpModelClient` 实现真实网络请求。测试可以注入遵循同一接口的模型。`LlmError` 区分取消、目录、凭据、媒体、协议、HTTP 和流解析错误。

## 对外提供入口

### 加载目录、选择模型与检查媒体

以下摘录目录查询和媒体检查的公开签名。

```text
impl ModelCatalog {
    pub fn load_builtin() -> Result<Self, LlmError>;
    pub fn list_models(&self) -> &[ModelEntry];
    pub fn select_models(
        &self,
        default_override: Option<&str>,
        compaction_override: Option<&str>,
    ) -> Result<ModelSelection, ModelSelectionError>;
    pub fn resolve_model(&self, model_id: &str) -> Result<&ModelEntry, LlmError>;
}

impl ModelEntry {
    pub fn assert_media_allowed(&self, mime_type: &str) -> Result<(), LlmError>;
}
```

`models.json` 编译时嵌入程序。宿主装配时在本地解析目录并检查默认模型和压缩模型。省略默认模型时，采用首个供应商在目录中声明的 `default_model`，返回对应条目的完整 ID。显式选型和查找都精确匹配完整 ID，裸名、展示名和大小写不符的 ID 均无法命中。

**目录记录模型身份和能力声明。** `GET /api/models` 列出全部条目，创建会话时按 ID 检查模型是否在目录中，二者都无需凭据。即使 Gemini 条目声明支持图像和音频，当前客户端也会在推理时返回 `UnsupportedProtocol`。对于已接入的协议，调用方仍需等到实际请求才能知道凭据和上游服务是否可用。

会话先把附件保存为工作区媒体资产，再由 `turn-loop` 用同一份 `&ModelEntry` 逐项检查。`assert_media_allowed` 按 `image/` 和 `audio/` 前缀核对目录声明，不解析字节。即使能力检查通过，具体协议仍可能拒绝某种编码。

### 创建客户端与执行推理

以下摘录客户端构造和流式调用的公开签名。

```text
impl HttpModelClient {
    pub fn new(catalog: Arc<ModelCatalog>, lookup: fn(&str) -> Option<String>) -> Self
}

pub type DeltaSink<'a> = &'a mut (dyn FnMut(StreamDelta) + Send);

pub trait ModelClient: Send + Sync {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>>;
}
```

`pagent/src/runtime.rs` 把模型目录同时交给客户端和运行时，构造客户端时尚未查询凭据。

```rust
let catalog = load_model_catalog()?;
let model_client = Arc::new(HttpModelClient::new(Arc::clone(&catalog), read_env_value));
assemble_runtime_inner(app_config, catalog, model_client)
```

回合引擎通过同步回调 `on_delta` 接收正文和推理增量。摘要压缩只需要完整结果，因此 `context/src/window/compact.rs` 传入空回调并单独处理取消。

```rust
let resp = match model.stream_completion(&req, &mut |_| {}, cancel).await {
    Ok(resp) => resp,
    Err(llm::LlmError::Cancelled) => return Err(ContextError::Cancelled),
    Err(err) => return Err(ContextError::Llm(err)),
};
```

回调收到增量后，流仍可能中断或被取消。只有成功返回的 `CompletionResponse` 才能用来提交完整回复和调度工具。取消会停止本地等待，无法撤回上游已收到的请求或已交给回调的增量。

## 核心能力设计

每个供应商的 `name` 必须全局唯一且不能包含 `/`。模型的 `id` 只需在该供应商内唯一，可以包含 `/`。这两个标识均须非空且无首尾空白。各供应商的 `default_model` 必须匹配自身的原始模型 ID。目录加载时生成完整 ID，例如两家供应商都提供 `family/chat` 时，分别以 `a/family/chat` 和 `b/family/chat` 选取。

1. **选择协议。** 已取消的请求立即返回。按完整 ID 查一次目录，取得模型、供应商和原始模型 ID。OpenAI Chat 与 DeepSeek 使用 Chat Completions，OpenAI Responses 使用独立的 SSE 解析器。协议驱动把原始 ID 写入上游请求的 `model`，日志和媒体错误保留完整 ID。未知模型返回 `ModelNotFound`，尚未接入的 Gemini 返回 `UnsupportedProtocol`。这些失败均发生在读取凭据之前。
2. **获取本次凭据。** 每次推理只查询当前供应商的 `api_key_env`。宿主没有提供值时返回 `MissingApiKey`。取得字符串后，`ApiKey` 去除首尾空白，拒绝空值和含非可见 ASCII 字符的密钥，返回 `InvalidApiKey`。密钥明文仅在构造鉴权头时借出。
3. **复用连接池。** 首次取得有效凭据时，通过 `OnceCell::get_or_try_init` 创建连接超时为 30 秒的 HTTP 客户端。同一实例的并发请求共享成功创建的客户端。构造失败时当前调用返回 `LlmError::Http`，后续请求可以重新初始化。
4. **消费响应。** 发送与流读取优先响应取消。非 2xx 响应最多保留 8 KiB 错误体用于脱敏分类。Chat 需要 `[DONE]` 或非空白 `finish_reason`，Responses 需要 `response.completed`。流结束时缺少对应标记会返回 `LlmError::Stream`。

## 数据所有权

- **目录**由宿主、回合依赖和模型客户端通过 `Arc<ModelCatalog>` 共享。原始模型 ID 移入私有路由索引，协议驱动从目录借用该值、模型条目和供应商配置。
- **凭据**由宿主查询函数按值返回。格式正确且无首尾空白时，原 `String` 直接移入 `ApiKey`。协议驱动借用该密钥，本次调用结束或被丢弃时释放。客户端仅保存查询函数，不保存密钥表。
- **连接池**归 `HttpModelClient` 实例所有。协议驱动只借用 `&Client`，各会话通过 `Arc<dyn ModelClient>` 复用同一实例。最后一个持有者释放实例时，客户端随之释放。
- **请求和响应**的生命周期由调用方控制。流式任务只读借用 `CompletionRequest` 与 `CancellationToken`，独占借用回调，避免复制历史和媒体数据。每个增量和最终结果按值移交调用方。

## 决策记录

1. **独立模型消息与推理层** 将模型消息与流式推理接口归入 `llm`，使协议驱动可以独立于会话存储和对外 HTTP 格式演进。
2. **流式推理接口** 使用统一的 `ModelClient` 接口，校验 SSE 完成信号并对密钥和上游错误脱敏。
3. **模块内路由与凭据解析** 将供应商路由、凭据解析与脱敏收回模块内部，宿主只提供按变量名读取凭据的能力，领域错误不携带宿主配置键名。
4. **按需获取凭据与创建客户端** 每次推理只读取目标供应商凭据并在请求结束时释放，首次获得有效凭据时创建独立 HTTP 客户端并由并发请求共享。未使用的供应商密钥无需常驻内存，客户端构造失败只影响当前调用，后续可重试。
5. **按供应商区分同名模型** 目录以 `provider/upstream_id` 精确索引（供应商名不含 `/`，上游 `/` 与 `models.json` 原始名保留），SDK、HTTP、配置、会话、子智能体、自动化与压缩统一传递完整 ID，路由保留上游原始值供请求使用；旧裸名直接拒绝，不自动改写既有数据。
