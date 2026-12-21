//! `DuckDuckGo` 轻量网页的搜索结果解析。

use reqwest::Client;

use super::{Failure, Query, SearchResult, classify_status};
use crate::{CheckedWebUrl, decode_basic_entities, fetch_public, html_to_readable_text};

pub(super) async fn search(client: &Client, query: &Query) -> Result<Vec<SearchResult>, Failure> {
    let target = CheckedWebUrl::parse("https://html.duckduckgo.com/html/")
        .map_err(Failure::Stop)?
        .with_query("q", &query.text);
    let page = fetch_public(client, target, 128 * 1024).await?;
    classify_status(page.status)?;
    Ok(parse(&page.body, query.limit))
}

/// 从 `DuckDuckGo` HTML 轻量页解析搜索条目。
fn parse(html: &str, limit: usize) -> Vec<SearchResult> {
    let mut out = Vec::new();
    let mut cursor = 0usize;
    let marker = "class=\"result__a\"";

    while out.len() < limit {
        let Some(rel) = html.get(cursor..).and_then(|s| s.find(marker)) else {
            break;
        };
        let pos = cursor + rel;
        let tag_start = html
            .get(..pos)
            .and_then(|prefix| prefix.rfind("<a "))
            .unwrap_or(pos);
        let Some(tag_end_rel) = html.get(pos..).and_then(|s| s.find('>')) else {
            break;
        };
        let tag_end = pos + tag_end_rel;
        let Some(close_rel) = html.get(tag_end..).and_then(|s| s.find("</a>")) else {
            break;
        };
        let close_pos = tag_end + close_rel;

        let tag_slice = html.get(tag_start..tag_end).unwrap_or("");
        let url = extract_href(tag_slice).unwrap_or_default();
        let title_raw = html.get((tag_end + 1)..close_pos).unwrap_or("");
        let title = html_to_readable_text(title_raw);

        let chunk_end = html.floor_char_boundary(close_pos.saturating_add(1024).min(html.len()));
        let next_chunk = html.get(close_pos..chunk_end).unwrap_or("");
        let snippet = extract_snippet(next_chunk);

        if !title.is_empty() && !url.is_empty() {
            out.push(SearchResult {
                title,
                url,
                snippet,
            });
        }
        cursor = close_pos + 4;
    }
    out
}

fn extract_href(tag: &str) -> Option<String> {
    let start = tag.find("href=\"")? + 6;
    let rest = tag.get(start..)?;
    let end = rest.find('"')?;
    Some(decode_basic_entities(rest.get(..end)?))
}

fn extract_snippet(chunk: &str) -> String {
    let Some(pos) = chunk.find("result__snippet") else {
        return String::new();
    };
    let Some(gt_rel) = chunk.get(pos..).and_then(|s| s.find('>')) else {
        return String::new();
    };
    let body_start = pos + gt_rel + 1;
    let body = chunk.get(body_start..).unwrap_or("");
    let end = body
        .find("</a>")
        .or_else(|| body.find("</div>"))
        .unwrap_or(body.len());
    html_to_readable_text(body.get(..end).unwrap_or(""))
}

#[cfg(test)]
mod tests;
