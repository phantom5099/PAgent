# PAgent 后端配置

后端启动时读取数据目录中的 `config.yaml`。默认位置是用户主目录下的 `.pagent/config.yaml`，设置 `PAGENT_HOME` 可以更改数据目录。配置文件可以省略，修改后重启后端生效。

本机服务就绪后，将 `PAGENT_SERVER_READY:<port>` 中的端口号代入 `http://127.0.0.1:<port>` 即可访问服务。`GET /api/health` 返回 `{"status":"ok"}` 只说明本机服务能响应请求。健康检查不会验证供应商凭据。

各节的配置可以合并到同一个 `config.yaml` 中。每项只需选用一种写法。密钥值放在后端进程的环境变量中，`apiKeyEnv` 填环境变量名。自定义搜索或转写的 `baseUrl` 时，若协议、主机或有效端口与默认地址不同，必须同时指定 `apiKeyEnv`，以免把默认密钥发给其他服务。

## 选择模型

同名模型可能来自不同供应商。会话、自动化任务、`defaultModel` 和 `compactionModel` 都使用 `供应商/上游模型名`，例如 `openai/gpt-5.4`。请从 `GET /api/models` 返回的 `models` 列表中复制完整的 `id`。目录列出内置模型及其能力声明，Gemini 暂时只列入目录，尚不能用于推理。

通过 HTTP 创建会话时，`model` 必填。已有会话可以通过 `PUT /api/sessions/{id}/model` 切换模型，下一回合生效。未单独指定模型的自动化任务使用后端的 `defaultModel`。内置默认模型来自 OpenAI，读取 `OPENAI_API_KEY`。要让这些任务改用 DeepSeek，请设置 `DEEPSEEK_API_KEY`，并在配置文件中写入以下内容。

```yaml
defaultModel: deepseek/deepseek-flash
```

修改默认值不会切换已有会话的模型，也不会覆盖自动化任务中显式指定的模型。

可选的 `compactionModel` 指定为旧回合生成摘要的模型，省略时沿用当前会话模型。**如果另选供应商，该供应商会收到参与摘要的对话文本、工具调用参数和工具输出**，其中可能有源码和命令结果。图片和音频附件只用媒体类型占位，例如 `[media:audio/wav]`。

| 阶段 | 后端检查什么 |
| --- | --- |
| 启动 | 在内置目录中查找 `defaultModel` 和 `compactionModel`。配置的 ID 不存在时，守护进程以退出码 `78` 退出。 |
| 创建会话或切换模型 | 检查 ID 是否在目录中。自动化任务显式指定的 ID 到触发任务、创建会话时才查目录，保存成功仍可能在触发时失败。 |
| 请求推理或摘要 | 检查供应商协议，按请求读取对应的密钥，首次取得格式有效的凭据后创建 HTTP 客户端。若回合在 SSE 建立后失败，结束帧的 `body.outcome.kind` 为 `error`，原因见 `body.outcome.message`。 |

## 网络搜索

搜索默认关闭，也可用 `web: { search: disabled }` 显式关闭，仍可读取指定网页。更换会话模型不会改变搜索服务。只用一家服务时，填写 `primary` 即可。

```yaml
web:
  search:
    primary: deepseek
```

| 服务名 | 默认密钥环境变量 |
| --- | --- |
| `openai` | `OPENAI_API_KEY` |
| `deepseek` | `DEEPSEEK_API_KEY` |
| `brave` | `BRAVE_SEARCH_API_KEY` |
| `tavily` | `TAVILY_API_KEY` |
| `duckduckgo` | 无需密钥 |

如需备用服务，可用下面的配置替换上例。`providers` 只设置参数，只有 `primary` 和 `fallbacks` 选中的服务才可能收到查询。只有 OpenAI 搜索接受 `model`，该值直接传给上游，请填写原始模型名，省去 `openai/` 前缀。

```yaml
web:
  search:
    primary: openai
    fallbacks: [brave, duckduckgo]
    providers:
      openai:
        baseUrl: https://api.openai.com/v1
        apiKeyEnv: OPENAI_API_KEY
        model: gpt-6.3-astra
```

每次从首选服务开始。缺少密钥、连接失败或限流等情况允许按顺序尝试备用服务，每家最多一次。结果为空、请求取消或发送后无法确定是否已执行时停止。启用备用服务可能把同一条查询发给多家服务并产生额外费用。

## 语音转写

**`transcription` 只控制语音转写。** 如果希望智能体只收到文字，先转写，再把返回的文字作为消息发送。

| 发送方式 | 音频去向 |
| --- | --- |
| `POST /api/audio/transcribe` | 音频只发给选定的转写服务。接口直接返回文字，不保存为项目附件，也不自动投递到会话。 |
| `POST /api/sessions/{id}/messages` 的 `input` 数组中 `type` 为 `media` 的附件 | 后端先将识别出的音频保存为项目媒体资产，再检查会话模型的音频能力。即使检查失败，本地也可能已有文件。模型支持时，推理请求可将音频发给会话模型供应商，关闭转写不影响这条路径。 |

省略 `transcription` 时使用 OpenAI。要关闭转写，设置 `transcription: { enabled: false }`。要使用 DeepSeek，只需指定驱动。

```yaml
transcription:
  driver: deepseek
```

| 驱动 | 默认服务地址 | 默认密钥环境变量 | 默认模型 |
| --- | --- | --- | --- |
| `openai-compatible` | `https://api.openai.com/v1` | `OPENAI_API_KEY` | `whisper-1` |
| `deepseek` | `https://api.deepseek.com/v1/tools` | `DEEPSEEK_API_KEY` | 由服务决定 |
| `mimo` | `https://api.xiaomimimo.com/v1` | `MIMO_API_KEY` | `mimo-v2.5-asr` |

若使用兼容 OpenAI 接口的 Groq，可将上面的转写配置替换为以下内容。

```yaml
transcription:
  driver: openai-compatible
  baseUrl: https://api.groq.com/openai/v1
  apiKeyEnv: GROQ_API_KEY
  model: whisper-large-v3-turbo
  language: zh
```

`model` 使用转写服务接受的原始名称，`language` 可省略。请求中的非空值可覆盖配置，不能更改接收地址或密钥来源。DeepSeek 使用固定服务、自动识别语言，忽略这两项。转写服务即使关闭也会在启动时校验配置，只有实际转写才会读取密钥。

## 回合结束与日志

`maxStopContinuations` 限制每回合采纳 `stop` 钩子续跑要求的次数，默认两次。额度用完后（包括设为 `0`），若仍需按钩子要求续跑，本轮以错误结束。工具调用、追加输入和压缩都不占额度，回合也没有统一的推理步数上限。

模型给出回答后，后端先处理本轮待吸收的输入，再决定是否运行 `stop` 钩子。脚本执行期间若有本轮新的有效输入，后端会优先处理输入，丢弃针对旧回复的钩子决定。这次检查不消耗续跑额度。

`logLevel` 设置日志过滤级别，例如 `info`。非空的环境变量 `PAGENT_LOG` 优先。日志写入标准错误。
