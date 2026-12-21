//! 校验本机调试端点和公网导航目标，维护会话主机集合，并为每条 CDP 命令限制等待时间。

use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, Ipv6Addr},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use sandbox::{check_literal_ip_host, resolve_and_verify_host};
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

const DEFAULT_CDP_URL: &str = "ws://127.0.0.1:9222/devtools/browser";
const CDP_IO_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_CDP_FRAMES: usize = 256;

/// 限定到本机回环主机的 CDP WebSocket 地址。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LoopbackCdpUrl(String);

impl LoopbackCdpUrl {
    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, String> {
        let candidate = raw
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_CDP_URL);
        let parsed = Url::parse(candidate).map_err(|err| format!("invalid CDP URL: {err}"))?;
        if parsed.scheme() != "ws" {
            return Err(
                "CDP endpoint must use ws:// on loopback (127.0.0.1 / [::1] / localhost)"
                    .to_owned(),
            );
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err("CDP endpoint must not contain credentials".to_owned());
        }
        if parsed.port() == Some(0) {
            return Err("CDP endpoint port must not be 0".to_owned());
        }
        let is_loopback = match parsed.host() {
            Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
            Some(Host::Ipv4(v4)) => v4 == Ipv4Addr::LOCALHOST,
            Some(Host::Ipv6(v6)) => v6 == Ipv6Addr::LOCALHOST,
            None => false,
        };
        if !is_loopback {
            return Err(
                "CDP endpoint host is not loopback; only 127.0.0.1, ::1, and localhost are permitted"
                    .to_owned(),
            );
        }
        Ok(Self(parsed.into()))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// 经 WHATWG [`Url`] 规范化与字面 IP 预检的浏览器导航目标（防止八进制/十进制 IP 表达绕过与解析器分歧）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NavTargetUrl {
    canonical: Url,
    host: String,
    port: u16,
}

impl NavTargetUrl {
    pub(crate) fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        let parsed = Url::parse(trimmed).map_err(|err| format!("invalid navigation URL: {err}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("browser_navigate only allows http:// or https:// URLs".to_owned());
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err("navigation URL must not contain embedded credentials".to_owned());
        }
        if parsed.port() == Some(0) {
            return Err("navigation URL port must not be 0".to_owned());
        }
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| "navigation URL missing port".to_owned())?;

        let host = match parsed.host() {
            Some(Host::Ipv4(v4)) => {
                let s = v4.to_string();
                check_literal_ip_host(&s).map_err(|err| err.to_string())?;
                s
            }
            Some(Host::Ipv6(v6)) => {
                let s = format!("[{v6}]");
                check_literal_ip_host(&s).map_err(|err| err.to_string())?;
                s
            }
            Some(Host::Domain(dom)) => {
                if dom.is_empty() || dom.ends_with('.') || dom.contains('%') {
                    return Err("invalid navigation domain".to_owned());
                }
                dom.to_ascii_lowercase()
            }
            None => return Err("navigation URL missing host".to_owned()),
        };

        Ok(Self {
            canonical: parsed,
            host,
            port,
        })
    }

    pub(crate) fn as_str(&self) -> &str {
        self.canonical.as_str()
    }

    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    /// 对规范化目标主机执行 DNS 解析并校验全部返回 IP 均通过 `sandbox::resolve_and_verify_host`。
    pub(crate) async fn verify_dns_ssrf(&self, cancel: &CancellationToken) -> Result<(), String> {
        let lookup_fut = resolve_and_verify_host(&self.host, self.port);
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err("navigation DNS lookup cancelled".to_owned()),
            res = tokio::time::timeout(CDP_IO_TIMEOUT, lookup_fut) => match res {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(err)) => Err(err.to_string()),
                Err(_) => Err(format!("DNS lookup timed out for '{}'", self.host)),
            },
        }
    }
}

/// 经 WHATWG [`Url`] 提取规范化小写主机名（供白名单二次校验当前页域名）。
pub(crate) fn extract_http_host(raw: &str) -> Option<String> {
    let parsed = Url::parse(raw.trim()).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    match parsed.host()? {
        Host::Domain(d) if !d.is_empty() => Some(d.to_ascii_lowercase()),
        Host::Ipv4(v4) => Some(v4.to_string()),
        Host::Ipv6(v6) => Some(format!("[{v6}]")),
        Host::Domain(_) => None,
    }
}

/// 每会话域名白名单存储（仅允许 `browser_navigate` 写入，`on_session_closed` 自动回收）。
#[derive(Default)]
pub(crate) struct DomainWhitelistStore {
    by_session: Mutex<HashMap<String, HashSet<String>>>,
}

impl DomainWhitelistStore {
    pub(crate) fn allow_from_navigate(&self, session_id: &str, host: &str) {
        let mut map = self
            .by_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.entry(session_id.to_owned())
            .or_default()
            .insert(host.to_ascii_lowercase());
    }

    pub(crate) fn is_allowed(&self, session_id: &str, host: &str) -> bool {
        let map = self
            .by_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(session_id)
            .is_some_and(|set| set.contains(&host.to_ascii_lowercase()))
    }

    pub(crate) fn snapshot_hosts(&self, session_id: &str) -> Vec<String> {
        let map = self
            .by_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(session_id)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub(crate) fn clear_session(&self, session_id: &str) {
        let mut map = self
            .by_session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.remove(session_id);
    }
}

static NEXT_CDP_ID: AtomicU64 = AtomicU64::new(1);

fn remaining_budget(deadline: Instant, context: &str) -> Result<Duration, String> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| format!("CDP {context} timed out"))
}

/// 经本地回环 CDP WebSocket 发送单条 JSON-RPC 命令并返回对应 `result`（全链路共享唯一 deadline）。
pub(crate) async fn send_cdp_command(
    cdp_url: &LoopbackCdpUrl,
    method: &str,
    params: Value,
    cancel: &CancellationToken,
) -> Result<Value, String> {
    let deadline = Instant::now() + CDP_IO_TIMEOUT;
    let connect_budget = remaining_budget(deadline, "connect")?;
    let connect_fut = connect_async(cdp_url.as_str());
    let (mut ws, _) = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err("CDP connect cancelled".to_owned()),
        res = tokio::time::timeout(connect_budget, connect_fut) => match res {
            Ok(Ok(pair)) => pair,
            Ok(Err(err)) => return Err(format!("failed to connect CDP '{}': {err}", cdp_url.as_str())),
            Err(_) => return Err("CDP connect timed out".to_owned()),
        },
    };

    let req_id = NEXT_CDP_ID.fetch_add(1, Ordering::Relaxed);
    let payload = json!({
        "id": req_id,
        "method": method,
        "params": params,
    })
    .to_string();

    let send_budget = remaining_budget(deadline, method)?;
    let send_fut = ws.send(Message::Text(payload.into()));
    tokio::select! {
        biased;
        () = cancel.cancelled() => return Err("CDP command cancelled".to_owned()),
        res = tokio::time::timeout(send_budget, send_fut) => match res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(format!("failed to send CDP command '{method}': {err}")),
            Err(_) => return Err(format!("CDP send timed out for '{method}'")),
        },
    }

    for _ in 0..MAX_CDP_FRAMES {
        let frame_budget = remaining_budget(deadline, method)?;
        let next_msg = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err("CDP wait cancelled".to_owned()),
            res = tokio::time::timeout(frame_budget, ws.next()) => match res {
                Ok(Some(Ok(msg))) => msg,
                Ok(Some(Err(err))) => return Err(format!("CDP WebSocket error: {err}")),
                Ok(None) => return Err("CDP WebSocket closed before response".to_owned()),
                Err(_) => return Err(format!("CDP command '{method}' timed out")),
            },
        };
        let Message::Text(text) = next_msg else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(text.as_str()) else {
            continue;
        };
        if val.get("id").and_then(Value::as_u64) != Some(req_id) {
            continue;
        }
        if let Some(err_obj) = val.get("error") {
            let msg = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown CDP error");
            return Err(format!("CDP '{method}' failed: {msg}"));
        }
        return Ok(val.get("result").cloned().unwrap_or(Value::Null));
    }
    Err(format!(
        "exceeded max CDP frames ({MAX_CDP_FRAMES}) waiting for '{method}'"
    ))
}
