//! 按目录路由选择协议，逐次取得凭据并复用客户端的 HTTP 连接池。

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use reqwest::Client;
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

use crate::{
    catalog::{ModelCatalog, ProviderConfig, ProviderProtocol, ResolvedModel},
    error::LlmError,
    openai_chat::stream_chat_completion,
    openai_responses::stream_responses_completion,
    secret::ApiKey,
    types::{CompletionRequest, CompletionResponse, StreamDelta},
};

#[cfg(test)]
mod tests;

/// 按到达顺序同步接收增量的回调。耗时处理会推迟后续流读取和取消检查。
pub type DeltaSink<'a> = &'a mut (dyn FnMut(StreamDelta) + Send);

/// 以同一套消息和增量类型调用不同协议的流式模型。
pub trait ModelClient: Send + Sync {
    /// 借用请求和取消令牌，执行期间独占借用回调。完成后返回完整回复、工具调用和可选用量。
    ///
    /// 收到增量不代表调用已成功。[`HttpModelClient`] 观察到取消时返回 [`LlmError::Cancelled`]，
    /// 缺少协议完成标记时返回 [`LlmError::Stream`]。先前已交付的增量不会撤回。
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>>;
}

/// 根据模型目录选择协议，每次推理单独获取凭据，同一实例共享 HTTP 连接池。
pub struct HttpModelClient {
    catalog: Arc<ModelCatalog>,
    lookup: fn(&str) -> Option<String>,
    http: OnceCell<Client>,
}

impl HttpModelClient {
    /// 保存共享目录和宿主提供的单名凭据查询函数。首次请求取得有效凭据后再创建 HTTP 客户端。
    #[must_use]
    pub fn new(catalog: Arc<ModelCatalog>, lookup: fn(&str) -> Option<String>) -> Self {
        Self {
            catalog,
            lookup,
            http: OnceCell::new(),
        }
    }

    async fn prepare_request(
        &self,
        provider: &ProviderConfig,
    ) -> Result<(&Client, ApiKey), LlmError> {
        let raw = (self.lookup)(&provider.api_key_env).ok_or_else(|| LlmError::MissingApiKey {
            provider: provider.name.clone(),
            api_key_env: provider.api_key_env.clone(),
        })?;
        let key = ApiKey::parse(raw)?;
        let http = self
            .http
            .get_or_try_init(|| async {
                Client::builder()
                    .connect_timeout(Duration::from_secs(30))
                    .build()
                    .map_err(|err| LlmError::Http {
                        status: None,
                        message: "failed to construct HTTP client".to_owned(),
                        source: Some(Box::new(err)),
                    })
            })
            .await?;
        Ok((http, key))
    }

    async fn stream(
        &self,
        route: &ResolvedModel<'_>,
        request: &CompletionRequest,
        on_delta: DeltaSink<'_>,
        cancel: &CancellationToken,
    ) -> Result<CompletionResponse, LlmError> {
        let provider = route.provider;
        match provider.protocol {
            ProviderProtocol::OpenAiChat | ProviderProtocol::DeepSeekChat => {
                let (http, key) = self.prepare_request(provider).await?;
                stream_chat_completion(http, route, &key, request, on_delta, cancel).await
            }
            ProviderProtocol::OpenAiResponses => {
                let (http, key) = self.prepare_request(provider).await?;
                stream_responses_completion(http, route, &key, request, on_delta, cancel).await
            }
            ProviderProtocol::Gemini => Err(LlmError::UnsupportedProtocol {
                protocol: provider.protocol.as_str(),
                model_id: request.model_id.clone(),
            }),
        }
    }
}

impl ModelClient for HttpModelClient {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            let resolved = self.catalog.resolve_route(&request.model_id)?;

            tracing::info!(
                module = "llm",
                provider = %resolved.provider.name,
                model = %resolved.model.id,
                protocol = resolved.provider.protocol.as_str(),
                message_count = request.messages.len(),
                tool_count = request.tools.len(),
                "starting model completion request"
            );

            let outcome = self.stream(&resolved, request, on_delta, cancel).await;

            match &outcome {
                Ok(resp) => {
                    tracing::info!(
                        module = "llm",
                        provider = %resolved.provider.name,
                        model = %resolved.model.id,
                        tool_calls = resp.tool_calls.len(),
                        "model completion finished"
                    );
                }
                Err(LlmError::Cancelled) => {
                    tracing::info!(
                        module = "llm",
                        provider = %resolved.provider.name,
                        model = %resolved.model.id,
                        "model completion cancelled"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        module = "llm",
                        provider = %resolved.provider.name,
                        model = %resolved.model.id,
                        error = %err,
                        "model completion failed"
                    );
                }
            }

            outcome
        })
    }
}
