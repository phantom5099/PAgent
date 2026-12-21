//! `DeepSeek` 搜索使用短摘要，查询长度按 Unicode 字符计算。

use reqwest::Client;
use serde::Deserialize;

use super::{ApiKey, Failure, Query, SearchResult, Service, classify_status, send};

#[derive(Deserialize)]
struct Hits {
    results: Vec<SearchResult>,
}

pub(super) async fn search(
    client: &Client,
    service: &Service,
    lookup: fn(&str) -> Option<String>,
    query: &Query,
) -> Result<Vec<SearchResult>, Failure> {
    if query.text.chars().count() > 128 {
        return Err(Failure::Next(
            "DeepSeek search query exceeds 128 characters".into(),
        ));
    }
    let key = ApiKey::load(service, lookup)?;
    let request = client
        .post(service.endpoint.clone())
        .bearer_auth(key.expose_secret())
        .json(&serde_json::json!({"query":query.text,"count":query.limit}));
    Ok(send::<Hits>(request, classify_status).await?.results)
}
