//! 统一搜索输入、按显式顺序调度和区分可切换的故障。

mod brave;
mod deepseek;
mod duckduckgo;
mod openai;
mod tavily;

use std::{fmt, sync::Arc, time::Duration};

use reqwest::RequestBuilder;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_util::sync::CancellationToken;
use tool::{Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolSpec};

use crate::{Failure, Provider, Service, WebClient, encode_json, read_bounded_body};

const WEB_SEARCH_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["query"],
  "additionalProperties": false,
  "properties": {
    "query": { "type": "string", "description": "Search query string." },
    "max_results": { "type": "integer", "minimum": 1, "maximum": 10, "description": "Maximum list results, not a limit on answer citations (default 5)." }
  }
}"#;

// 工具契约只接受具名参数。普通结构体的反序列化还会接受按位置传参的数组。
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum RawQuery {
    Object {
        query: String,
        #[serde(default = "default_limit")]
        max_results: usize,
    },
}

const fn default_limit() -> usize {
    5
}

#[derive(Deserialize)]
#[serde(try_from = "RawQuery")]
struct Query {
    text: String,
    limit: usize,
}

impl TryFrom<RawQuery> for Query {
    type Error = &'static str;
    fn try_from(RawQuery::Object { query, max_results }: RawQuery) -> Result<Self, Self::Error> {
        let text = query.trim();
        if text.is_empty() || !(1..=10).contains(&max_results) {
            return Err("expected non-empty query and max_results between 1 and 10");
        }
        Ok(Self {
            text: if text.len() == query.len() {
                query
            } else {
                text.to_owned()
            },
            limit: max_results,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct SearchResult {
    title: String,
    url: String,
    snippet: String,
}

#[derive(Deserialize, Serialize)]
struct Citation {
    title: String,
    url: String,
    start_index: usize,
    end_index: usize,
}

#[derive(Serialize)]
#[serde(untagged)]
enum SearchOutput {
    Results {
        results: Vec<SearchResult>,
    },
    Answer {
        text: String,
        citations: Vec<Citation>,
    },
}

#[derive(Serialize)]
struct SearchReport<'a> {
    query: &'a str,
    #[serde(flatten)]
    output: SearchOutput,
}

struct ApiKey(String);

impl ApiKey {
    fn load(service: &Service, lookup: fn(&str) -> Option<String>) -> Result<Self, Failure> {
        match lookup(&service.key_env) {
            Some(key) if !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic()) => {
                Ok(Self(key))
            }
            _ => Err(Failure::Next(
                "missing or invalid search credentials".into(),
            )),
        }
    }

    fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

pub(super) struct WebSearchTool {
    pub(super) http: Arc<WebClient>,
    pub(super) providers: Arc<[Provider]>,
    pub(super) lookup: fn(&str) -> Option<String>,
}

impl Tool for WebSearchTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "web_search",
            description: "Search the public web. Returns a list of titles, URLs and snippets or an answer with inline URL citations.",
            parameters_schema_json: WEB_SEARCH_SCHEMA,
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
            let query: Query = serde_json::from_str(arguments_json).map_err(|_| {
                ToolOutcome::err("expected non-empty query and optional max_results from 1 to 10")
            })?;
            Ok(PreparedCall::new(Access::Plain, move |ctx| async move {
                self.search(&query, ctx.cancel()).await
            }))
        })
    }
}

impl WebSearchTool {
    async fn search(&self, query: &Query, cancel: &CancellationToken) -> ToolOutcome {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut failures = Vec::new();
        for service in &*self.providers {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return ToolOutcome::err("search cancelled"),
                () = tokio::time::sleep_until(deadline) => return ToolOutcome::err("search timed out"),
                result = self.attempt(service, query) => result,
            };
            match result {
                Ok(output) => {
                    return encode_json(&SearchReport {
                        query: &query.text,
                        output,
                    });
                }
                Err(Failure::Stop(reason)) => return ToolOutcome::err(reason),
                Err(Failure::Next(reason)) => failures.push(reason),
            }
        }
        ToolOutcome::err(format!("search unavailable: {}", failures.join("; ")))
    }

    async fn attempt(&self, provider: &Provider, query: &Query) -> Result<SearchOutput, Failure> {
        let client = self.http.client().await.map_err(Failure::Next)?;
        let key = |service| ApiKey::load(service, self.lookup);
        let mut results = match provider {
            Provider::OpenAi { service, model } => {
                return openai::search(client, service, &key(service)?, query, model).await;
            }
            Provider::DeepSeek(service) => {
                deepseek::search(client, service, self.lookup, query).await?
            }
            Provider::Brave(service) => brave::search(client, service, self.lookup, query).await?,
            Provider::Tavily(service) => {
                tavily::search(client, service, &key(service)?, query).await?
            }
            Provider::DuckDuckGo => duckduckgo::search(client, query).await?,
        };
        results.truncate(query.limit);
        Ok(SearchOutput::Results { results })
    }
}

async fn send<T: DeserializeOwned>(
    request: RequestBuilder,
    check_status: fn(u16) -> Result<(), Failure>,
) -> Result<T, Failure> {
    let response = request.send().await?;
    check_status(response.status().as_u16())?;
    let (bytes, truncated) = read_bounded_body(response, 1024 * 1024)
        .await
        .map_err(|_| Failure::Stop("search response interrupted".into()))?;
    if truncated {
        return Err(Failure::Stop("search response exceeds 1 MiB".into()));
    }
    serde_json::from_slice(&bytes).map_err(|_| Failure::Stop("invalid search response".into()))
}

fn classify_status(status: u16) -> Result<(), Failure> {
    match status {
        200..=299 => Ok(()),
        401 | 402 | 403 | 429 | 503 => Err(Failure::Next(format!("search HTTP {status}"))),
        _ => Err(Failure::Stop(format!("search HTTP {status}"))),
    }
}
