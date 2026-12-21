//! 网页参数与正文提取，下载内容受单次请求的时间和字节上限约束。

use std::{sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use tool::{Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolSpec};

use crate::{CheckedWebUrl, WebClient, encode_json, html_to_readable_text};

const DEFAULT_MAX_BYTES: usize = 128 * 1024;
const MIN_MAX_BYTES: usize = 1024;
const MAX_MAX_BYTES: usize = 1024 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 20_000;
const MIN_TIMEOUT_MS: u64 = 1_000;
const MAX_TIMEOUT_MS: u64 = 60_000;

const FETCH_URL_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["url"],
  "properties": {
    "url": { "type": "string", "description": "HTTP or HTTPS URL to fetch." },
    "max_bytes": { "type": "integer", "minimum": 1024, "maximum": 1048576, "description": "Maximum response bytes to read (default 131072)." },
    "timeout_ms": { "type": "integer", "minimum": 1000, "maximum": 60000, "description": "Total timeout in milliseconds across all redirect hops (default 20000)." }
  }
}"#;

#[derive(Deserialize)]
struct FetchUrlArgs {
    url: String,
    max_bytes: Option<usize>,
    timeout_ms: Option<u64>,
}

#[derive(Serialize)]
struct Page {
    url: String,
    status: u16,
    content_type: String,
    truncated: bool,
    content: String,
}

pub(super) struct FetchUrlTool(pub(super) Arc<WebClient>);

impl Tool for FetchUrlTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "fetch_url",
            description: "Fetch content from an HTTP/HTTPS URL with post-DNS SSRF protection and bounded readable text extraction.",
            parameters_schema_json: FETCH_URL_SCHEMA,
            parallel_safe: true,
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
            let args: FetchUrlArgs = serde_json::from_str(arguments_json)
                .map_err(|_| ToolOutcome::err("invalid fetch_url arguments"))?;
            let checked = CheckedWebUrl::parse(&args.url).map_err(ToolOutcome::err)?;
            Ok(PreparedCall::new(Access::Plain, move |ctx| async move {
                let max_bytes = args
                    .max_bytes
                    .unwrap_or(DEFAULT_MAX_BYTES)
                    .clamp(MIN_MAX_BYTES, MAX_MAX_BYTES);
                let timeout_ms = args
                    .timeout_ms
                    .unwrap_or(DEFAULT_TIMEOUT_MS)
                    .clamp(MIN_TIMEOUT_MS, MAX_TIMEOUT_MS);

                let payload = match self
                    .0
                    .get_text(
                        checked,
                        max_bytes,
                        Duration::from_millis(timeout_ms),
                        ctx.cancel(),
                    )
                    .await
                {
                    Ok(payload) => payload,
                    Err(msg) => return ToolOutcome::err(msg),
                };

                let content = if payload
                    .content_type
                    .to_ascii_lowercase()
                    .contains("text/html")
                {
                    html_to_readable_text(&payload.body)
                } else {
                    payload.body
                };
                encode_json(&Page {
                    url: payload.final_url,
                    status: payload.status,
                    content_type: payload.content_type,
                    truncated: payload.truncated,
                    content,
                })
            }))
        })
    }
}
