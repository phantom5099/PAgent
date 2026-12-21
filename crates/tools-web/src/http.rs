//! HTTP 客户端禁用代理和自动跳转。逐跳校验地址，所有跳转和正文读取共用一次请求的时限。

use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use reqwest::{
    Client, StatusCode, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::LOCATION,
};
use sandbox::{SsrfError, check_literal_ip_host, resolve_and_verify_host};
use tokio_util::sync::CancellationToken;

use crate::Failure;

impl From<reqwest::Error> for Failure {
    fn from(err: reqwest::Error) -> Self {
        if err.is_connect() {
            Self::Next(format_reqwest_error(err))
        } else {
            Self::Stop(format_reqwest_error(err))
        }
    }
}

const MAX_REDIRECTS: usize = 5;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

struct SsrfSafeResolver;

impl Resolve for SsrfSafeResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs = resolve_and_verify_host(&host, 0).await.map_err(|err| {
                let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(err);
                boxed
            })?;
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

/// 已校验协议、凭据、端口和字面 IP 的 URL。域名对应的地址由连接时的解析器检查。
#[derive(Debug)]
pub(super) struct CheckedWebUrl(Url);

impl CheckedWebUrl {
    pub(super) fn with_query(mut self, key: &str, value: &str) -> Self {
        self.0.query_pairs_mut().append_pair(key, value);
        self
    }

    pub(super) fn into_url(self) -> Url {
        self.0
    }

    pub(super) fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        let url = Url::parse(trimmed).map_err(|err| format!("invalid URL: {err}"))?;
        validate_web_url(&url)?;
        Ok(Self(url))
    }
}

fn validate_web_url(url: &Url) -> Result<(), String> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("only HTTP and HTTPS URLs allowed".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("URLs with embedded credentials are not allowed".to_owned());
    }
    if url.port() == Some(0) {
        return Err("URL port must not be 0".to_owned());
    }
    let Some(host) = url.host_str() else {
        return Err("URL is missing host".to_owned());
    };
    check_literal_ip_host(host).map_err(|err| err.to_string())?;
    Ok(())
}

pub(super) struct FetchedPayload {
    pub(super) final_url: String,
    pub(super) status: u16,
    pub(super) content_type: String,
    pub(super) body: String,
    pub(super) truncated: bool,
}

/// 只保留已成功建立的共享 HTTP 客户端。
#[derive(Default)]
pub(super) struct WebClient(tokio::sync::OnceCell<Client>);

impl WebClient {
    pub(super) async fn client(&self) -> Result<&Client, String> {
        self.0
            .get_or_try_init(|| async {
                Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .dns_resolver(Arc::new(SsrfSafeResolver))
                    .connect_timeout(CONNECT_TIMEOUT)
                    .user_agent("PAgent/0.1")
                    .build()
                    .map_err(format_reqwest_error)
            })
            .await
    }

    pub(super) async fn get_text(
        &self,
        initial: CheckedWebUrl,
        max_bytes: usize,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<FetchedPayload, String> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err("request cancelled".into()),
            result = tokio::time::timeout(timeout, async {
                fetch_public(self.client().await?, initial, max_bytes).await.map_err(|err| match err {
                    Failure::Next(msg) | Failure::Stop(msg) => msg,
                })
            }) =>
                result.map_err(|_| "request timed out")?,
        }
    }
}

pub(super) async fn fetch_public(
    client: &Client,
    initial: CheckedWebUrl,
    max_bytes: usize,
) -> Result<FetchedPayload, Failure> {
    let mut current = initial.0;

    let mut redirects = 0;
    loop {
        let resp = client.get(current.clone()).send().await?;
        let status = resp.status();
        if is_redirect(status) {
            if redirects == MAX_REDIRECTS {
                return Err(Failure::Stop(format!(
                    "exceeded maximum redirect hops ({MAX_REDIRECTS})"
                )));
            }
            redirects += 1;
            let loc = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| {
                    Failure::Stop("redirect response missing valid Location header".to_owned())
                })?;
            current = current
                .join(loc)
                .map_err(|err| Failure::Stop(format!("invalid redirect Location: {err}")))?;
            validate_web_url(&current).map_err(Failure::Stop)?;
            continue;
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let (bytes, truncated) = read_bounded_body(resp, max_bytes).await?;
        let text = String::from_utf8_lossy(&bytes).into_owned();
        return Ok(FetchedPayload {
            final_url: current.to_string(),
            status: status.as_u16(),
            content_type,
            body: text,
            truncated,
        });
    }
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

pub(super) async fn read_bounded_body(
    resp: reqwest::Response,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool), reqwest::Error> {
    let mut stream = resp.bytes_stream();
    let mut buf = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let room = max_bytes - buf.len();
        if chunk.len() > room {
            buf.extend(chunk.iter().take(room));
            return Ok((buf, true));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok((buf, false))
}

pub(super) fn format_reqwest_error(err: reqwest::Error) -> String {
    let mut cursor: Option<&(dyn std::error::Error + 'static)> = Some(&err);
    while let Some(cur) = cursor {
        if let Some(ssrf) = cur.downcast_ref::<SsrfError>() {
            return ssrf.to_string();
        }
        cursor = cur.source();
    }
    if err.is_timeout() {
        "request timed out".to_owned()
    } else {
        format!("HTTP request failed: {}", err.without_url())
    }
}

#[cfg(test)]
mod tests;
