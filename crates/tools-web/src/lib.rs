//! [`register_web_tools`] 默认提供 `fetch_url`。在 [`WebConfig`] 中指定首选服务才启用 `web_search`。
//! 两项工具都先申请网络准入，执行时检查公网地址。搜索只按显式配置的顺序切换服务。

mod config;
mod fetch;
mod html;
mod http;
mod search;

#[cfg(test)]
mod tests;

use std::sync::Arc;

pub use config::WebConfig;
use config::{Provider, Service};
use fetch::FetchUrlTool;
use html::{decode_basic_entities, html_to_readable_text};
use http::{CheckedWebUrl, WebClient, fetch_public, read_bounded_body};
use search::WebSearchTool;
use serde::Serialize;
use tool::{ToolOutcome, ToolRegistryBuilder};

/// 注册抓取和可选搜索。注册时只借用配置，不发起请求，也不读取凭据。
///
/// `lookup` 按变量名提供单个密钥。每次搜索都从首选服务开始，
/// 仅在允许切换的故障下尝试显式备用服务。空列表会直接返回，取消也会停止尝试。
pub fn register_web_tools(
    builder: &mut ToolRegistryBuilder,
    config: &WebConfig,
    lookup: fn(&str) -> Option<String>,
) {
    let http = Arc::new(WebClient::default());
    builder.register(FetchUrlTool(Arc::clone(&http)));
    if !config.providers.is_empty() {
        builder.register(WebSearchTool {
            http,
            providers: Arc::clone(&config.providers),
            lookup,
        });
    }
}

enum Failure {
    Next(String),
    Stop(String),
}

fn encode_json<T: Serialize>(value: &T) -> ToolOutcome {
    match serde_json::to_string(value) {
        Ok(json) => ToolOutcome::ok(json),
        Err(err) => ToolOutcome::err(format!("failed to serialize web tool response: {err}")),
    }
}
