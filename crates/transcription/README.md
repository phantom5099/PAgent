# 音频校验与语音转写（`transcription`）

## 模块职责

校验音频字节，按用户指定的协议上传音频，返回转写文本、模型和检测信息。宿主传入配置和凭据查询函数。HTTP 路由负责解码入站 Base64、转换响应和错误。

`POST /api/audio/transcribe` 无需会话，音频只发给配置的转写服务，不写入项目媒体库。要让智能体处理转写结果，调用方需另发一条文本消息。直接给会话发送音频附件时，`session` 先保存媒体资产，`turn-loop` 再按会话模型检查能力，推理时由 `llm` 传递音频。这条路径不经过转写服务，关闭转写仍可发送附件。

### 文件职责

| 文件 | 职责 |
| --- | --- |
| `src/lib.rs` | 公开校验后的音频、转写配置、服务、请求、结果和领域错误。 |
| `src/audio.rs` | 检查音频大小，按文件头识别容器，提供上传所需的媒体类型和文件名。 |
| `src/service.rs` | 处理取消、查询一次请求所需的凭据，按需创建和共享 HTTP 客户端。 |
| `src/service/config.rs` | 解析转写配置，确定驱动、目标地址、凭据变量名及识别参数。 |
| `src/service/protocol.rs` | 按驱动限制音频格式与大小，组装上传请求并解析响应。 |
| `src/error.rs` | 区分输入无效、体积超限、格式不支持、转写关闭、缺少凭据、取消和上游失败。 |
| `src/tests.rs` | 验证音频大小限制与格式识别。 |
| `src/service/tests.rs` | 验证凭据隔离、地址选择、驱动准入、取消和克隆后共享客户端。 |
| `src/service/protocol/tests.rs` | 验证 MiMo 音频编码、语言选择和分段文本合并。 |
| `Cargo.toml` | 声明上传音频、解析响应和异步取消所需的依赖。 |

## 类型定义诠释

- `ValidatedAudio` 持有通过大小和格式校验的字节及识别出的 `AudioFormat`。私有字段确保构造转写请求前必须完成校验。
- `TranscriptionConfig` 表达关闭或已选定的单个服务。私有枚举 `Driver` 定义可用协议及其默认参数。
- `TranscriptionService` 是可克隆的服务句柄。它共享配置、凭据查询函数和 HTTP 客户端。
- `TranscriptionRequest` 携带已校验的音频、可选语言提示和模型名。在驱动支持的范围内，单次请求的非空参数优先于配置。
- `TranscriptionResult` 包含文本、驱动标识 `provider`、模型名及可选的检测语言与音频时长。
- `TranscriptionError` 区分 `InvalidInput`、`PayloadTooLarge`、`UnsupportedFormat`、`Disabled`、`NotConfigured`、`Cancelled` 与 `Upstream`。
- 私有类型 `ProviderApiKey` 封装单次请求使用的密钥，`Debug` 和 `Display` 均只输出 `[REDACTED]`。

## 对外提供入口

宿主构造服务时传入已解析的配置和按名称查询单个凭据的函数。构造函数不会读取密钥或创建 HTTP 客户端。

音频校验、服务构造和转写的公开签名如下。

```text
impl ValidatedAudio {
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, TranscriptionError>;
}

impl TranscriptionService {
    pub fn new(config: TranscriptionConfig, lookup: fn(&str) -> Option<String>) -> Self;
    pub async fn transcribe(
        &self,
        request: TranscriptionRequest,
        cancel: &CancellationToken,
    ) -> Result<TranscriptionResult, TranscriptionError>;
}
```

运行时只装配一次服务。`app-server/src/routes/transcription.rs` 解码 Base64 后，先处理字节校验错误，再将音频移入请求。服务端传入停机令牌，因此同一个停机信号可以取消多次在途转写。

```rust
let audio = ValidatedAudio::from_bytes(bytes)
    .map_err(|err| ApiError::from_transcription(&err, req_id.clone()))?;
let outcome = deps
    .transcription()
    .transcribe(
        TranscriptionRequest {
            audio,
            language: req.language,
            model: req.model,
        },
        &shutdown,
    )
    .await
    .map_err(|err| ApiError::from_transcription(&err, req_id))?;
```

成功时，文本会去除首尾空白。响应没有预期的文本字段时返回 `Upstream`，其余元数据按驱动能力提供。只有 OpenAI 兼容协议读取响应中的语言。DeepSeek 返回空模型名，MiMo 不返回音频时长。

## 核心能力设计

### 音频构造与校验

1. 输入空音频返回 `InvalidInput`，超过 25 MiB 返回 `PayloadTooLarge`，无法识别文件头返回 `UnsupportedFormat`。
2. 根据文件头识别 WAV、Ogg、FLAC、WebM、MP3 或 MP4/M4A。ISO-BMFF 容器还要检查首盒长度和主品牌，避免将 HEIC 图片识别为音频。
3. 将识别出的格式与原始字节封装到同一个 `ValidatedAudio`。此处不解码音轨，文件头通过检查后仍可能因驱动限制或内容损坏而失败。上传时由模块生成文件名和媒体类型。

### 选择驱动

省略 `transcription` 时使用 OpenAI。驱动决定请求和响应的格式，`baseUrl` 决定接收方，`model` 使用该服务接受的原始名称。比如使用 Groq 时，返回的 `provider` 仍为 `openai-compatible`。在数据目录的 `config.yaml` 中可这样配置。

```yaml
transcription:
  enabled: true
  driver: openai-compatible
  baseUrl: https://api.groq.com/openai/v1
  apiKeyEnv: GROQ_API_KEY
  model: whisper-large-v3-turbo
  language: zh
```

| 驱动 | 默认请求地址 | 默认密钥变量 | 默认模型 |
| --- | --- | --- | --- |
| `openai-compatible` | `https://api.openai.com/v1/audio/transcriptions` | `OPENAI_API_KEY` | `whisper-1` |
| `deepseek` | `https://api.deepseek.com/v1/tools/asr` | `DEEPSEEK_API_KEY` | 固定服务，留空 |
| `mimo` | `https://api.xiaomimimo.com/v1/chat/completions` | `MIMO_API_KEY` | `mimo-v2.5-asr` |

1. 地址仅接受 HTTP 或 HTTPS，禁止内嵌凭据、查询串和片段。协议、主机、有效端口中任一项与默认地址不同，都必须显式指定 `apiKeyEnv`。变量名限 ASCII 字母、数字和下划线，首字符不能是数字。
2. OpenAI 兼容服务接收含音频、模型名和可选语言提示的表单。DeepSeek 只接收音频表单，自动识别语言，结果的 `model` 为空，时长从毫秒换算为秒。本地只允许不超过 8 MiB 的 WAV 或 Ogg，具体编码与时长由上游校验。
3. MiMo 通过 `input_audio` 接收 WAV 或 MP3。编码前先计算含前缀的 Base64 数据长度，超过 10 MiB 即拒绝。中英文语言提示分别映射为 `zh`、`en`，其他语言交由服务自动识别。返回多个文本片段时按顺序拼接。

### 凭据与请求

1. 配置解析先校验地址与凭据变量名，关闭时也会拒绝非法配置。转写时若已关闭，返回 `Disabled`。通过驱动格式与大小检查后才读取指定变量，凭据缺失或格式非法时返回 `NotConfigured`，不创建客户端。
2. 首次发送时通过 `OnceCell::get_or_try_init` 创建超时 60 秒的 HTTP 客户端。后续请求复用连接池。构造失败时本次请求返回 `Upstream`，后续请求可以重新尝试。
3. 等待客户端、发送音频和读取响应时优先处理取消。已取消的请求在查询凭据前返回 `Cancelled`。发送后观察到取消时，停止本地等待，无法撤回已上传的音频。客户端禁用代理和重定向，失败后不会切换服务。

## 数据所有权

- **音频字节**由调用方按值移入 `ValidatedAudio::from_bytes`。识别文件头只借用 `&[u8]`。`transcribe` 消费请求，借用音频读取格式，再将原始 `Vec<u8>` 移入表单或交给 MiMo 编码器。MiMo 将编码后的字符串直接移入请求体，避免额外复制整段 Base64。
- **凭据**由宿主按值返回 `String`。解析时借用字符串检查格式。无首尾空白时直接将原字符串移入 `ProviderApiKey`，需要修剪时保留修剪后的值。构造鉴权头时短暂借用 `&str`。密钥仅属于这次发送，服务不缓存凭据。
- **配置与客户端**由 `Arc<Service>` 共享，所有克隆使用同一个 `OnceCell<Client>`，避免重复创建连接池。每个请求借用 `&self`、`&Client` 和调用方的 `&CancellationToken`，若要单独取消某次调用，应为它提供独立令牌。
- **转写结果**持有自己的文本、驱动标识、模型名和可选元数据。组装请求时只借用配置和单次覆盖参数，返回结果可独立于两者和响应体使用。

## 决策记录

1. 将转写放入独立的能力模块，入站协议和 Base64 解码由服务端处理。
2. 在构造 `ValidatedAudio` 时统一校验大小和文件头，上传逻辑只接收已校验的音频。没有可用凭据时在转写请求中报告错误，避免影响其他能力。
3. 由本模块管理转写配置、凭据解析与脱敏，宿主只提供单名查询函数，领域错误不携带宿主配置键名。目标服务由用户配置显式指定，跨源地址须指定 `apiKeyEnv`，避免将默认服务的密钥误发给其他接收方。
4. 凭据查询推迟到每次转写并在请求结束时释放，独立 HTTP 客户端在首次发送时创建并由并发请求和克隆副本复用。这样未使用转写时无需读取密钥，构造失败只影响当前调用，后续可重试。
