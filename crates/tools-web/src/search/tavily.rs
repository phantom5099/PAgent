//! Tavily 通过 `max_results` 限制条数，摘取 `content` 字段。

use reqwest::Client;
use serde::Deserialize;

use super::{ApiKey, Failure, Query, SearchResult, Service, classify_status, send};

#[derive(Deserialize)]
struct Results {
    results: Vec<Hit>,
}

#[derive(Deserialize)]
struct Hit {
    title: String,
    url: String,
    content: String,
}

pub(super) async fn search(
    client: &Client,
    service: &Service,
    key: &ApiKey,
    query: &Query,
) -> Result<Vec<SearchResult>, Failure> {
    let request = client
        .post(service.endpoint.clone())
        .bearer_auth(key.expose_secret())
        .json(&serde_json::json!({"query":query.text,"max_results":query.limit}));
    let hits = send::<Results>(request, |status| match status {
        432 | 433 => Err(Failure::Next("Tavily usage limit exceeded".into())),
        _ => classify_status(status),
    })
    .await?
    .results;
    Ok(hits
        .into_iter()
        .map(|hit| SearchResult {
            title: hit.title,
            url: hit.url,
            snippet: hit.content,
        })
        .collect())
}
