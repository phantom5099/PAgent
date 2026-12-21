//! 导航登记目标主机。页面操作在同一次求值中检查当前主机并访问 DOM，避免跨命令切换页面。

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tool::{
    Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistryBuilder,
    ToolSpec,
};

use crate::cdp::{
    DomainWhitelistStore, LoopbackCdpUrl, NavTargetUrl, extract_http_host, send_cdp_command,
};

const MAX_SNAPSHOT_CHARS: usize = 32_768;

const NAVIGATE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["url"],
  "properties": {
    "url": { "type": "string", "description": "HTTP/HTTPS URL to navigate to (validated against SSRF before navigation)." },
    "cdp_url": { "type": "string", "description": "Optional loopback CDP WebSocket URL (default ws://127.0.0.1:9222/devtools/browser)." }
  }
}"#;

const SNAPSHOT_SCHEMA: &str = r#"{
  "type": "object",
  "properties": {
    "cdp_url": { "type": "string", "description": "Optional loopback CDP WebSocket URL." }
  }
}"#;

const CLICK_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["selector"],
  "properties": {
    "selector": { "type": "string", "description": "CSS selector of the element to click." },
    "cdp_url": { "type": "string", "description": "Optional loopback CDP WebSocket URL." }
  }
}"#;

const TYPE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["selector", "text"],
  "properties": {
    "selector": { "type": "string", "description": "CSS selector of the input/textarea element." },
    "text": { "type": "string", "description": "Text to type into the element." },
    "cdp_url": { "type": "string", "description": "Optional loopback CDP WebSocket URL." }
  }
}"#;

/// 注册四个串行工具并共享按会话区分的主机集合。注册时不连接浏览器。
///
/// 导航获准后检查目标地址。快照、点击和输入要求当前页面主机已由本会话登记。
/// 会话关闭时清除该会话的记录，不关闭浏览器。
pub fn register_browser_tools(builder: &mut ToolRegistryBuilder) {
    let whitelist = Arc::new(DomainWhitelistStore::default());
    builder
        .register(BrowserNavigateTool {
            whitelist: Arc::clone(&whitelist),
        })
        .register(BrowserSnapshotTool {
            whitelist: Arc::clone(&whitelist),
        })
        .register(BrowserClickTool {
            whitelist: Arc::clone(&whitelist),
        })
        .register(BrowserTypeTool { whitelist });
}

fn require_non_empty_whitelist(
    whitelist: &DomainWhitelistStore,
    session_id: &str,
) -> Result<String, String> {
    let hosts = whitelist.snapshot_hosts(session_id);
    if hosts.is_empty() {
        return Err(
            "session browser domain whitelist is empty; call browser_navigate first".to_owned(),
        );
    }
    serde_json::to_string(&hosts)
        .map_err(|err| format!("failed to encode session domain whitelist: {err}"))
}

async fn eval_js_string(
    cdp_url: &LoopbackCdpUrl,
    expression: &str,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<String, String> {
    let result = send_cdp_command(
        cdp_url,
        "Runtime.evaluate",
        json!({
            "expression": expression,
            "returnByValue": true,
            "awaitPromise": true,
        }),
        cancel,
    )
    .await?;
    if let Some(exc) = result.get("exceptionDetails") {
        let text = exc
            .get("exception")
            .and_then(|e| e.get("description"))
            .and_then(Value::as_str)
            .or_else(|| exc.get("text").and_then(Value::as_str))
            .unwrap_or("JavaScript evaluation threw an exception");
        return Err(text.to_owned());
    }
    let val = result
        .get("result")
        .and_then(|r| r.get("value"))
        .and_then(Value::as_str)
        .unwrap_or("");
    Ok(val.to_owned())
}

fn encode_json<T: Serialize>(value: &T) -> ToolOutcome {
    match serde_json::to_string(value) {
        Ok(json) => ToolOutcome::ok(json),
        Err(err) => ToolOutcome::err(format!("failed to serialize browser tool response: {err}")),
    }
}

#[derive(Deserialize)]
struct NavigateArgs {
    url: String,
    cdp_url: Option<String>,
}

#[derive(Serialize)]
struct NavigateResponse {
    url: String,
    allowed_domain: String,
    frame_id: String,
}

struct BrowserNavigateTool {
    whitelist: Arc<DomainWhitelistStore>,
}

impl Tool for BrowserNavigateTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "browser_navigate",
            description: "Navigate the browser to an HTTP/HTTPS URL after SSRF DNS check and add its domain to the session whitelist.",
            parameters_schema_json: NAVIGATE_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: true,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: NavigateArgs = serde_json::from_str(arguments_json).map_err(|err| {
                ToolOutcome::err(format!("invalid browser_navigate arguments: {err}"))
            })?;
            let target = NavTargetUrl::parse(&args.url).map_err(ToolOutcome::err)?;
            let cdp_url =
                LoopbackCdpUrl::parse(args.cdp_url.as_deref()).map_err(ToolOutcome::err)?;
            Ok(PreparedCall::new(Access::Plain, move |ctx| async move {
                if let Err(msg) = target.verify_dns_ssrf(ctx.cancel()).await {
                    return ToolOutcome::err(msg);
                }

                let res = match send_cdp_command(
                    &cdp_url,
                    "Page.navigate",
                    json!({ "url": target.as_str() }),
                    ctx.cancel(),
                )
                .await
                {
                    Ok(v) => v,
                    Err(msg) => return ToolOutcome::err(msg),
                };
                if let Some(err_text) = res.get("errorText").and_then(Value::as_str) {
                    return ToolOutcome::err(format!("browser navigation error: {err_text}"));
                }
                // 仅 browser_navigate 可向当前会话域名白名单新增域名
                self.whitelist
                    .allow_from_navigate(ctx.session_id(), target.host());
                let frame_id = res
                    .get("frameId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                encode_json(&NavigateResponse {
                    url: target.as_str().to_owned(),
                    allowed_domain: target.host().to_owned(),
                    frame_id,
                })
            }))
        })
    }

    fn on_session_closed(&self, session_id: &str) {
        self.whitelist.clear_session(session_id);
    }
}

#[derive(Deserialize)]
struct SnapshotArgs {
    cdp_url: Option<String>,
}

#[derive(Deserialize)]
struct RawSnapshotPayload {
    href: String,
    text: String,
    truncated: bool,
}

#[derive(Serialize)]
struct SnapshotResponse {
    url: String,
    text: String,
    truncated: bool,
}

struct BrowserSnapshotTool {
    whitelist: Arc<DomainWhitelistStore>,
}

impl Tool for BrowserSnapshotTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "browser_snapshot",
            description: "Capture a bounded readable text snapshot of the current whitelisted browser page.",
            parameters_schema_json: SNAPSHOT_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("browser_snapshot cancelled");
            }
            let args: SnapshotArgs = if arguments_json.trim().is_empty() {
                SnapshotArgs { cdp_url: None }
            } else {
                match serde_json::from_str(arguments_json) {
                    Ok(v) => v,
                    Err(err) => {
                        return ToolOutcome::err(format!(
                            "invalid browser_snapshot arguments: {err}"
                        ));
                    }
                }
            };
            let cdp_url = match LoopbackCdpUrl::parse(args.cdp_url.as_deref()) {
                Ok(u) => u,
                Err(msg) => return ToolOutcome::err(msg),
            };
            let allowed_json = match require_non_empty_whitelist(&self.whitelist, ctx.session_id())
            {
                Ok(j) => j,
                Err(msg) => return ToolOutcome::err(msg),
            };
            // 在页面内先截断文本，以免大页面全文穿过调试连接。
            let expr = format!(
                "(() => {{ const allowed = {allowed_json}; const proto = location.protocol; const host = location.hostname.toLowerCase(); if ((proto !== 'http:' && proto !== 'https:') || !allowed.includes(host)) throw new Error('current page domain is not in session whitelist'); const raw = document.body ? document.body.innerText : ''; const max = {MAX_SNAPSHOT_CHARS}; const truncated = raw.length > max; const text = truncated ? raw.slice(0, max) : raw; return JSON.stringify({{ href: location.href, text, truncated }}); }})()"
            );
            let encoded = match eval_js_string(&cdp_url, &expr, ctx.cancel()).await {
                Ok(s) => s,
                Err(msg) => return ToolOutcome::err(msg),
            };
            let parsed: RawSnapshotPayload = match serde_json::from_str(&encoded) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("failed to decode snapshot payload: {err}"));
                }
            };
            let Some(host) = extract_http_host(&parsed.href) else {
                return ToolOutcome::err("current browser page is not a valid http/https origin");
            };
            if !self.whitelist.is_allowed(ctx.session_id(), &host) {
                return ToolOutcome::err(format!(
                    "current page domain '{host}' is not in session whitelist"
                ));
            }
            encode_json(&SnapshotResponse {
                url: parsed.href,
                text: parsed.text,
                truncated: parsed.truncated,
            })
        })
    }
}

#[derive(Deserialize)]
struct ClickArgs {
    selector: String,
    cdp_url: Option<String>,
}

struct BrowserClickTool {
    whitelist: Arc<DomainWhitelistStore>,
}

impl Tool for BrowserClickTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "browser_click",
            description: "Click a DOM element matching a CSS selector on the current whitelisted page.",
            parameters_schema_json: CLICK_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("browser_click cancelled");
            }
            let args: ClickArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid browser_click arguments: {err}"));
                }
            };
            if args.selector.trim().is_empty() {
                return ToolOutcome::err("selector must be non-empty");
            }
            let cdp_url = match LoopbackCdpUrl::parse(args.cdp_url.as_deref()) {
                Ok(u) => u,
                Err(msg) => return ToolOutcome::err(msg),
            };
            let allowed_json = match require_non_empty_whitelist(&self.whitelist, ctx.session_id())
            {
                Ok(j) => j,
                Err(msg) => return ToolOutcome::err(msg),
            };
            let escaped = match serde_json::to_string(&args.selector) {
                Ok(s) => s,
                Err(err) => return ToolOutcome::err(format!("failed to encode selector: {err}")),
            };
            let expr = format!(
                "(() => {{ const allowed = {allowed_json}; const proto = location.protocol; const host = location.hostname.toLowerCase(); if ((proto !== 'http:' && proto !== 'https:') || !allowed.includes(host)) throw new Error('current page domain is not in session whitelist'); const el = document.querySelector({escaped}); if (!el) throw new Error('element not found'); el.click(); return 'clicked'; }})()"
            );
            match eval_js_string(&cdp_url, &expr, ctx.cancel()).await {
                Ok(_) => ToolOutcome::ok(r#"{"ok":true}"#),
                Err(msg) => ToolOutcome::err(msg),
            }
        })
    }
}

#[derive(Deserialize)]
struct TypeArgs {
    selector: String,
    text: String,
    cdp_url: Option<String>,
}

struct BrowserTypeTool {
    whitelist: Arc<DomainWhitelistStore>,
}

impl Tool for BrowserTypeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "browser_type",
            description: "Set input value and dispatch input/change events on a DOM element on the current whitelisted page.",
            parameters_schema_json: TYPE_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            if ctx.cancel().is_cancelled() {
                return ToolOutcome::err("browser_type cancelled");
            }
            let args: TypeArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid browser_type arguments: {err}"));
                }
            };
            if args.selector.trim().is_empty() {
                return ToolOutcome::err("selector must be non-empty");
            }
            let cdp_url = match LoopbackCdpUrl::parse(args.cdp_url.as_deref()) {
                Ok(u) => u,
                Err(msg) => return ToolOutcome::err(msg),
            };
            let allowed_json = match require_non_empty_whitelist(&self.whitelist, ctx.session_id())
            {
                Ok(j) => j,
                Err(msg) => return ToolOutcome::err(msg),
            };
            let escaped_sel = match serde_json::to_string(&args.selector) {
                Ok(s) => s,
                Err(err) => return ToolOutcome::err(format!("failed to encode selector: {err}")),
            };
            let escaped_text = match serde_json::to_string(&args.text) {
                Ok(s) => s,
                Err(err) => return ToolOutcome::err(format!("failed to encode text: {err}")),
            };
            let expr = format!(
                "(() => {{ const allowed = {allowed_json}; const proto = location.protocol; const host = location.hostname.toLowerCase(); if ((proto !== 'http:' && proto !== 'https:') || !allowed.includes(host)) throw new Error('current page domain is not in session whitelist'); const el = document.querySelector({escaped_sel}); if (!el) throw new Error('element not found'); el.focus(); el.value = {escaped_text}; el.dispatchEvent(new Event('input', {{ bubbles: true }})); el.dispatchEvent(new Event('change', {{ bubbles: true }})); return 'typed'; }})()"
            );
            match eval_js_string(&cdp_url, &expr, ctx.cancel()).await {
                Ok(_) => ToolOutcome::ok(r#"{"ok":true}"#),
                Err(msg) => ToolOutcome::err(msg),
            }
        })
    }
}
