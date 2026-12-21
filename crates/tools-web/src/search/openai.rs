//! Responses 托管搜索保留回答和内联引用。检索过的页面不自动成为引用。

use reqwest::Client;
use serde::Deserialize;

use super::{ApiKey, Citation, Failure, Query, SearchOutput, Service, classify_status, send};

#[derive(Deserialize)]
struct Answer {
    status: String,
    output: Vec<Item>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Item {
    WebSearchCall {
        status: String,
    },
    Message {
        content: Vec<Content>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Content {
    OutputText {
        text: String,
        annotations: Vec<Annotation>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Annotation {
    UrlCitation(Citation),
    #[serde(other)]
    Other,
}

pub(super) async fn search(
    client: &Client,
    service: &Service,
    key: &ApiKey,
    query: &Query,
    model: &str,
) -> Result<SearchOutput, Failure> {
    let request = client
        .post(service.endpoint.clone())
        .bearer_auth(key.expose_secret())
        .json(&serde_json::json!({
            "model":model, "input":query.text, "tools":[{"type":"web_search"}],
            "tool_choice":"required", "max_tool_calls":1, "store":false
        }));
    let answer: Answer = send(request, classify_status).await?;
    answer.into_output()
}

impl Answer {
    fn into_output(self) -> Result<SearchOutput, Failure> {
        let mut completed = false;
        let mut text = String::new();
        let mut citations = Vec::new();
        let mut offset: usize = 0;
        for item in self.output {
            let content = match item {
                Item::WebSearchCall { status } => {
                    completed = status == "completed";
                    continue;
                }
                Item::Message { content } => content,
                Item::Other => continue,
            };
            for part in content {
                let (part, annotations) = match part {
                    Content::OutputText { text, annotations } => (text, annotations),
                    Content::Other => continue,
                };
                let length = part.chars().count();
                for annotation in annotations {
                    let mut citation = match annotation {
                        Annotation::UrlCitation(citation) => citation,
                        Annotation::Other => continue,
                    };
                    if citation.start_index > citation.end_index || citation.end_index > length {
                        return Err(Failure::Stop("invalid citation range".into()));
                    }
                    citation.start_index += offset;
                    citation.end_index += offset;
                    citations.push(citation);
                }
                offset += length;
                text.push_str(&part);
            }
        }
        if self.status != "completed" || !completed || text.trim().is_empty() {
            return Err(Failure::Stop("OpenAI search did not complete".into()));
        }
        Ok(SearchOutput::Answer { text, citations })
    }
}
