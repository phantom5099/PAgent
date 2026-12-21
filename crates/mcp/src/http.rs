//! 带禁用代理、解析后 IP SSRF 拦截、跨源最小头策略与全链路统一超时的 MCP Streamable HTTP 客户端。

use std::{
    collections::BTreeMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use reqwest::{
    Client, Method, StatusCode, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, LOCATION},
};
use sandbox::{SsrfError, check_literal_ip_host, resolve_and_verify_host};
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    error::McpError,
    jsonrpc::{
        build_notification, build_request, extract_call_tool_text, initialize_params,
        parse_tools_page, unwrap_rpc_result,
    },
    types::{McpRemoteTool, McpServerName, McpUrl},
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
const CALL_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_REDIRECTS: usize = 5;
const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_TOOL_PAGES: usize = 16;

/// 自定义 DNS 解析器：委托 `sandbox::resolve_and_verify_host` 校验全部解析地址。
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

/// 校验 URL 字面主机是否为直接 IP 并在发包前经 `sandbox::check_literal_ip_host` 拦截。
pub(crate) fn precheck_url_literal_ip(url: &Url) -> Result<(), McpError> {
    let Some(host) = url.host_str() else {
        return Err(McpError::InvalidUrl {
            reason: "URL missing host".to_owned(),
        });
    };
    check_literal_ip_host(host).map_err(|err| McpError::SsrfBlocked {
        reason: err.to_string(),
    })
}

/// Streamable HTTP MCP 客户端（禁用代理、每跳重验 SSRF、全链路共享 deadline 超时）。
pub(crate) struct HttpMcpClient {
    server_name: McpServerName,
    url: McpUrl,
    headers: BTreeMap<String, String>,
    client: Client,
    next_id: AtomicU64,
    session_header: RwLock<Option<String>>,
}

impl HttpMcpClient {
    pub(crate) fn new(
        server_name: McpServerName,
        url: McpUrl,
        headers: BTreeMap<String, String>,
    ) -> Result<Self, McpError> {
        precheck_url_literal_ip(url.as_url())?;

        // 显式禁用环境代理，杜绝经 HTTP_PROXY / HTTPS_PROXY 绕过本地 SsrfSafeResolver
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(SsrfSafeResolver))
            .connect_timeout(Duration::from_secs(15))
            .build()
            .map_err(|err| McpError::Transport {
                server: server_name.as_str().to_owned(),
                message: "failed to construct MCP HTTP client".to_owned(),
                source: Some(Box::new(err)),
            })?;

        Ok(Self {
            server_name,
            url,
            headers,
            client,
            next_id: AtomicU64::new(1),
            session_header: RwLock::new(None),
        })
    }

    /// 取得本次网络授权后建立 Streamable HTTP 会话并拉取远端工具清单。
    pub(crate) async fn connect(
        server_name: McpServerName,
        url: McpUrl,
        headers: BTreeMap<String, String>,
        cancel: &CancellationToken,
    ) -> Result<(Arc<Self>, Vec<McpRemoteTool>), McpError> {
        let this = Arc::new(Self::new(server_name, url, headers)?);

        let _init = this
            .rpc_request("initialize", initialize_params(), HANDSHAKE_TIMEOUT, cancel)
            .await?;
        if let Err(err) = this
            .send_json(
                &build_notification("notifications/initialized", &json!({})),
                HANDSHAKE_TIMEOUT,
                cancel,
            )
            .await
        {
            match err {
                McpError::Cancelled | McpError::SsrfBlocked { .. } => return Err(err),
                McpError::InvalidName { .. }
                | McpError::InvalidUrl { .. }
                | McpError::InvalidConfig { .. }
                | McpError::AlreadyExists { .. }
                | McpError::NotFound { .. }
                | McpError::Disabled { .. }
                | McpError::SandboxUnavailable { .. }
                | McpError::Transport { .. }
                | McpError::Protocol { .. }
                | McpError::Timeout { .. }
                | McpError::Io { .. } => {
                    tracing::debug!(
                        module = "mcp",
                        server = %this.server_name,
                        error = %err,
                        "notifications/initialized returned non-fatal error"
                    );
                }
            }
        }
        let tools = this.fetch_all_tools(cancel).await?;
        Ok((this, tools))
    }

    pub(crate) async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        cancel: &CancellationToken,
    ) -> Result<String, McpError> {
        let params = json!({
            "name": tool_name,
            "arguments": arguments,
        });
        let result = self
            .rpc_request("tools/call", params, CALL_TIMEOUT, cancel)
            .await?;
        extract_call_tool_text(self.server_name.as_str(), &result)
    }

    async fn fetch_all_tools(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<McpRemoteTool>, McpError> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_TOOL_PAGES {
            let params = match &cursor {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let result = self
                .rpc_request("tools/list", params, HANDSHAKE_TIMEOUT, cancel)
                .await?;
            let (page, next) = parse_tools_page(&self.server_name, &result)?;
            all.extend(page);
            match next {
                Some(next_cursor) => cursor = Some(next_cursor),
                None => break,
            }
        }
        all.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(all)
    }

    async fn rpc_request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<Value, McpError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = build_request(id, method, &params);
        let envelope = self.send_json(&payload, timeout, cancel).await?;
        unwrap_rpc_result(self.server_name.as_str(), &envelope)
    }

    async fn send_json(
        &self,
        payload: &Value,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<Value, McpError> {
        if cancel.is_cancelled() {
            return Err(McpError::Cancelled);
        }
        let body = serde_json::to_vec(payload).map_err(|err| McpError::Protocol {
            server: self.server_name.as_str().to_owned(),
            message: format!("failed to serialize JSON-RPC request: {err}"),
        })?;
        let deadline = Instant::now() + timeout;
        let mut current_url = std::borrow::Cow::Borrowed(&self.url);
        let initial_origin = self.url.as_url().origin();

        for hop in 0..=MAX_REDIRECTS {
            let url = current_url.as_url();
            precheck_url_literal_ip(url)?;
            let same_origin = url.origin() == initial_origin;
            let resp = self
                .send_single_hop(url, same_origin, body.clone(), deadline, cancel)
                .await?;

            if is_redirect(resp.status()) {
                current_url =
                    std::borrow::Cow::Owned(self.resolve_redirect_target(url, &resp, hop)?);
                continue;
            }
            return self.decode_final_response(resp, deadline, cancel).await;
        }

        Err(McpError::Transport {
            server: self.server_name.as_str().to_owned(),
            message: "exceeded maximum redirect hops".to_owned(),
            source: None,
        })
    }

    async fn send_single_hop(
        &self,
        url: &Url,
        same_origin: bool,
        body: Vec<u8>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<reqwest::Response, McpError> {
        let headers = self.build_headers(same_origin)?;
        let req = self
            .client
            .request(Method::POST, url.clone())
            .headers(headers)
            .body(body);
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(McpError::Cancelled),
            () = tokio::time::sleep_until(deadline) => Err(McpError::Timeout {
                server: self.server_name.as_str().to_owned(),
            }),
            res = req.send() => res.map_err(|err| map_reqwest_error(&self.server_name, err)),
        }
    }

    fn resolve_redirect_target(
        &self,
        current_url: &Url,
        resp: &reqwest::Response,
        hop: usize,
    ) -> Result<McpUrl, McpError> {
        if hop == MAX_REDIRECTS {
            return Err(McpError::Transport {
                server: self.server_name.as_str().to_owned(),
                message: "exceeded maximum redirect hops".to_owned(),
                source: None,
            });
        }
        let loc = resp
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| McpError::Transport {
                server: self.server_name.as_str().to_owned(),
                message: "redirect response missing valid Location header".to_owned(),
                source: None,
            })?;
        let next = current_url.join(loc).map_err(|err| McpError::InvalidUrl {
            reason: format!("invalid redirect target: {err}"),
        })?;
        McpUrl::from_url(next)
    }

    async fn decode_final_response(
        &self,
        resp: reqwest::Response,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<Value, McpError> {
        if let Some(sid) = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mut guard = self
                .session_header
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = Some(sid.to_owned());
        }

        let status = resp.status();
        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let raw_bytes = read_bounded_body(resp, &self.server_name, deadline, cancel).await?;
        if !status.is_success() {
            return Err(McpError::Transport {
                server: self.server_name.as_str().to_owned(),
                message: format!("HTTP status {}", status.as_u16()),
                source: None,
            });
        }
        if raw_bytes.is_empty() {
            return Ok(json!({ "result": {} }));
        }
        parse_http_rpc_body(&self.server_name, &content_type, &raw_bytes)
    }

    /// 跨源重定向时遵循最小权限策略：剥离 `mcp-session-id` 与全部用户自定义头，仅保留 `Content-Type` / `Accept`。
    fn build_headers(&self, same_origin: bool) -> Result<HeaderMap, McpError> {
        let mut map = HeaderMap::new();
        map.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        map.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        if !same_origin {
            return Ok(map);
        }
        if let Some(sid) = self
            .session_header
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_deref()
            && let Ok(val) = HeaderValue::from_str(sid)
        {
            map.insert(HeaderName::from_static("mcp-session-id"), val);
        }
        for (k, v) in &self.headers {
            let name =
                HeaderName::from_bytes(k.as_bytes()).map_err(|err| McpError::InvalidConfig {
                    reason: format!("invalid HTTP header name '{k}': {err}"),
                })?;
            let val = HeaderValue::from_str(v).map_err(|err| McpError::InvalidConfig {
                reason: format!("invalid HTTP header value for '{k}': {err}"),
            })?;
            map.insert(name, val);
        }
        Ok(map)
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

fn map_reqwest_error(server: &McpServerName, err: reqwest::Error) -> McpError {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(&err);
    while let Some(source) = current {
        if let Some(ssrf) = source.downcast_ref::<SsrfError>()
            && ssrf.is_policy_block()
        {
            return McpError::SsrfBlocked {
                reason: ssrf.to_string(),
            };
        }
        current = source.source();
    }
    McpError::Transport {
        server: server.as_str().to_owned(),
        message: "HTTP request failed".to_owned(),
        source: Some(Box::new(err)),
    }
}

async fn read_bounded_body(
    mut resp: reqwest::Response,
    server: &McpServerName,
    deadline: Instant,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, McpError> {
    let mut out = Vec::new();
    loop {
        let next_chunk = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(McpError::Cancelled),
            () = tokio::time::sleep_until(deadline) => {
                return Err(McpError::Timeout {
                    server: server.as_str().to_owned(),
                });
            }
            chunk = resp.chunk() => chunk.map_err(|err| map_reqwest_error(server, err))?,
        };
        let Some(chunk) = next_chunk else {
            break;
        };
        if out.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(McpError::Protocol {
                server: server.as_str().to_owned(),
                message: format!("HTTP response exceeded {MAX_RESPONSE_BYTES} bytes"),
            });
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn parse_http_rpc_body(
    server: &McpServerName,
    content_type: &str,
    raw: &[u8],
) -> Result<Value, McpError> {
    if content_type.contains("text/event-stream") {
        let text = String::from_utf8_lossy(raw);
        let mut last_json: Option<Value> = None;
        for line in text.lines() {
            if let Some(data) = line.strip_prefix("data:") {
                let trimmed = data.trim();
                if let Ok(val) = serde_json::from_str::<Value>(trimmed)
                    && (val.get("result").is_some() || val.get("error").is_some())
                {
                    last_json = Some(val);
                }
            }
        }
        return last_json.ok_or_else(|| McpError::Protocol {
            server: server.as_str().to_owned(),
            message: "SSE response contained no JSON-RPC result".to_owned(),
        });
    }
    serde_json::from_slice(raw).map_err(|err| McpError::Protocol {
        server: server.as_str().to_owned(),
        message: format!("invalid JSON-RPC response body: {err}"),
    })
}
