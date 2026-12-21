//! Brave Search 只取网页结果，使用独立的订阅令牌头。

use reqwest::Client;
use serde::Deserialize;

use super::{ApiKey, Failure, Query, SearchResult, Service, classify_status, send};

#[derive(Deserialize)]
struct Results {
    web: Option<Web>,
}

#[derive(Deserialize)]
struct Web {
    results: Vec<Hit>,
}

#[derive(Deserialize)]
struct Hit {
    title: String,
    url: String,
    description: String,
}

pub(super) async fn search(
    client: &Client,
    service: &Service,
    lookup: fn(&str) -> Option<String>,
    query: &Query,
) -> Result<Vec<SearchResult>, Failure> {
    if query.text.chars().count() > 600 || query.text.split_whitespace().count() > 75 {
        return Err(Failure::Next(
            "Brave search query exceeds 600 characters or 75 words".into(),
        ));
    }
    let key = ApiKey::load(service, lookup)?;
    let mut token = reqwest::header::HeaderValue::from_str(key.expose_secret())
        .map_err(|_| Failure::Next("invalid Brave credential".into()))?;
    token.set_sensitive(true);
    let request = client
        .get(service.endpoint.clone())
        .header("X-Subscription-Token", token)
        .query(&[
            ("q", query.text.as_str()),
            ("count", &query.limit.to_string()),
        ]);
    let web = send::<Results>(request, classify_status).await?.web;
    Ok(web
        .into_iter()
        .flat_map(|web| web.results)
        .map(|hit| SearchResult {
            title: hit.title,
            url: hit.url,
            snippet: hit.description,
        })
        .collect())
}
