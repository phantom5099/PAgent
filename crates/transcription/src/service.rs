//! 转写服务管理单次请求凭据、连接池和取消，协议差异收敛在驱动中。

mod config;
mod protocol;
#[cfg(test)]
mod tests;

use std::{fmt, sync::Arc, time::Duration};

pub use config::TranscriptionConfig;
use config::{Driver, Provider};
use reqwest::{Client, RequestBuilder, redirect::Policy};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

use crate::{TranscriptionError, ValidatedAudio};

/// 脱敏语音转写供应商 API 密钥（严禁派生 `Debug` 与 `Serialize`，日志固定输出 `"[REDACTED]"`）。
struct ProviderApiKey(String);

impl ProviderApiKey {
    fn parse(raw: String) -> Result<Self, TranscriptionError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(TranscriptionError::NotConfigured);
        }
        Ok(Self(if trimmed.len() == raw.len() {
            raw
        } else {
            trimmed.to_owned()
        }))
    }

    fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ProviderApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for ProviderApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// 语音转写请求参数。
#[derive(Clone, Debug)]
pub struct TranscriptionRequest {
    /// 经大小和文件头检查的原始音频，由请求接管。
    pub audio: ValidatedAudio,
    /// 可选语言提示。空白值沿用配置，MiMo 只采用中英文提示，DeepSeek 忽略此项。
    pub language: Option<String>,
    /// 本次调用的模型名。空白值沿用配置，DeepSeek 使用固定服务并忽略此项。
    pub model: Option<String>,
}

/// 语音转写成功结果。
#[derive(Clone, Debug, PartialEq)]
pub struct TranscriptionResult {
    /// 转写后的纯文本。
    pub text: String,
    /// 实际执行转写的驱动标识。
    pub provider: String,
    /// 实际使用的模型名。固定识别服务不接受模型参数时为空。
    pub model: String,
    /// 可选检测到的语言代码。
    pub language: Option<String>,
    /// 可选音频时长（秒）。
    pub duration_secs: Option<f64>,
}

/// 可克隆的语音转写服务。多个句柄共享同一配置和连接池。
#[derive(Clone)]
pub struct TranscriptionService(Arc<Service>);

struct Service {
    provider: Option<Provider>,
    lookup: fn(&str) -> Option<String>,
    http: OnceCell<Client>,
}

impl TranscriptionService {
    /// 保存已解析的配置和凭据查询函数，不读取密钥或创建客户端。
    #[must_use]
    pub fn new(config: TranscriptionConfig, lookup: fn(&str) -> Option<String>) -> Self {
        Self(Arc::new(Service {
            provider: config.0,
            lookup,
            http: OnceCell::new(),
        }))
    }

    /// 消费请求并仅向配置的服务发送音频。驱动检查格式和大小后才查询凭据。
    ///
    /// 服务关闭时返回 [`TranscriptionError::Disabled`]，凭据缺失或无效时返回
    /// [`TranscriptionError::NotConfigured`]。网络、HTTP 或响应解析失败返回 [`TranscriptionError::Upstream`]。
    /// 观察到取消时优先返回 [`TranscriptionError::Cancelled`]，不重发，也无法撤回已发送的音频。
    ///
    /// 以下示例用 Ogg 文件头演示请求构造。令牌已取消，无需凭据或网络连接。
    ///
    /// ```
    /// use tokio_util::sync::CancellationToken;
    /// use transcription::{
    ///     TranscriptionConfig, TranscriptionError, TranscriptionRequest, TranscriptionService,
    ///     ValidatedAudio,
    /// };
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), TranscriptionError> {
    /// let service = TranscriptionService::new(TranscriptionConfig::default(), |_| None);
    /// let request = TranscriptionRequest {
    ///     audio: ValidatedAudio::from_bytes(b"OggS".to_vec())?,
    ///     language: Some("zh".to_owned()),
    ///     model: None,
    /// };
    /// let cancel = CancellationToken::new();
    /// cancel.cancel();
    /// let result = service.transcribe(request, &cancel).await;
    /// assert!(matches!(result, Err(TranscriptionError::Cancelled)));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn transcribe(
        &self,
        request: TranscriptionRequest,
        cancel: &CancellationToken,
    ) -> Result<TranscriptionResult, TranscriptionError> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(TranscriptionError::Cancelled),
            result = self.0.transcribe(request) => result,
        }
    }
}

impl Service {
    async fn request(&self, provider: &Provider) -> Result<RequestBuilder, TranscriptionError> {
        let raw = (self.lookup)(&provider.api_key_env).ok_or(TranscriptionError::NotConfigured)?;
        let key = ProviderApiKey::parse(raw)?;
        let http = self
            .http
            .get_or_try_init(|| async {
                Client::builder()
                    .no_proxy()
                    .redirect(Policy::none())
                    .timeout(Duration::from_secs(60))
                    .build()
                    .map_err(upstream)
            })
            .await?;
        Ok(http
            .post(&provider.endpoint)
            .bearer_auth(key.expose_secret()))
    }
}

fn upstream(err: reqwest::Error) -> TranscriptionError {
    TranscriptionError::Upstream {
        message: "transcription request failed".to_owned(),
        source: Some(Box::new(err.without_url())),
    }
}
