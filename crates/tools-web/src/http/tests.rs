use std::{borrow::Cow, path::Path, sync::Arc, time::Duration};

use reqwest::Client;
use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::OnceCell,
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use tool::{CallProgress, Tool, ToolContext, ToolOutcome};

use super::WebClient;
use crate::{WebConfig, WebSearchTool};

async fn fixture(primary: &str, fallbacks: &[&str]) -> (TcpListener, WebSearchTool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let root = format!("http://search.test:{}", addr.port());
    let cfg: WebConfig = serde_json::from_value(json!({"search":{
        "primary":primary,"fallbacks":fallbacks,"providers":{
            "tavily":{"baseUrl":format!("{root}/tv"),"apiKeyEnv":"TAVILY"},
            "brave":{"baseUrl":format!("{root}/br"),"apiKeyEnv":"BRAVE"},
            "deepseek":{"baseUrl":format!("{root}/ds"),"apiKeyEnv":"DEEPSEEK"},
            "openai":{"baseUrl":format!("{root}/oa"),"apiKeyEnv":"OPENAI","model":"web-example"}
        }
    }}))
    .unwrap();
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .resolve("search.test", addr)
        .build()
        .unwrap();
    let http = Arc::new(WebClient(OnceCell::new_with(Some(client))));
    (
        listener,
        WebSearchTool {
            http,
            providers: cfg.providers,
            lookup: |key| Some(key.to_owned()),
        },
    )
}

async fn respond(listener: &TcpListener, status: &str, data: &str) -> (String, Value) {
    let (stream, _) = timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut socket = BufReader::new(stream);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(socket.read_line(&mut headers).await.unwrap(), 0);
    }
    let size = headers
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .map_or(0, |v| v.parse().unwrap());
    let mut bytes = vec![0; size];
    socket.read_exact(&mut bytes).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{data}",
        data.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
    (headers, body)
}

async fn execute(tool: &WebSearchTool, query: &str) -> ToolOutcome {
    let token = CancellationToken::new();
    let ctx = context(&token);
    let args = json!({"query": query, "max_results": 1}).to_string();
    let plan = tool.prepare(&args, &ctx).await.unwrap();
    let CallProgress::Complete(output) = plan.execute(ctx.clone()).await else {
        unreachable!()
    };
    output
}

async fn call(tool: &WebSearchTool) -> Value {
    let output = execute(tool, "red fox").await;
    assert!(!output.is_error, "{}", output.text);
    serde_json::from_str(&output.text).unwrap()
}

fn context(token: &CancellationToken) -> ToolContext<'_> {
    let policy = ExecutionPolicy::new(
        Path::new("."),
        SandboxMode::ReadOnly,
        NetworkAccess::Disabled,
    );
    ToolContext::new("a", "a", "c", Cow::Owned(policy), token)
}

#[tokio::test]
async fn explicit_fallbacks_run_once_and_restart_from_primary() {
    let (listener, tool) = fixture("deepseek", &["brave", "deepseek", "tavily"]).await;
    let serve = async {
        let (head, body) = respond(&listener, "429 Too Many Requests", "").await;
        assert!(head.starts_with("POST /ds/search "));
        assert!(head.contains("authorization: Bearer DEEPSEEK"));
        assert_eq!(body, json!({"query":"red fox","count":1}));
        let (head, _) = respond(&listener, "401 Unauthorized", "").await;
        assert!(head.starts_with("GET /br/web/search?q=red+fox&count=1 "));
        assert!(head.contains("x-subscription-token: BRAVE"));
        assert!(!head.contains("authorization:"));
        let (head, body) = respond(
            &listener,
            "200 OK",
            r#"{"results":[{"title":"sample","url":"https://a.test","content":"fox"}]}"#,
        )
        .await;
        assert!(head.starts_with("POST /tv/search "));
        assert!(head.contains("authorization: Bearer TAVILY"));
        assert_eq!(body, json!({"query":"red fox","max_results":1}));
        let (head, _) = respond(&listener, "200 OK", r#"{"results":[]}"#).await;
        assert!(head.starts_with("POST /ds/search "));
    };
    let calls = async {
        assert_eq!(call(&tool).await["results"][0]["snippet"], "fox");
        assert_eq!(call(&tool).await["results"], json!([]));
    };
    tokio::join!(serve, calls);
}

#[tokio::test]
async fn driver_limits_skip_credentials_and_send_only_to_explicit_fallback() {
    let (listener, mut tool) = fixture("brave", &["deepseek", "tavily"]).await;
    tool.lookup = |name| {
        assert_eq!(name, "TAVILY");
        Some("synthetic-key".into())
    };
    for query in ["字".repeat(601), vec!["a"; 76].join("\t")] {
        let ((head, body), output) = tokio::join!(
            respond(&listener, "200 OK", r#"{"results":[]}"#),
            execute(&tool, &query)
        );
        assert!(!output.is_error);
        assert!(head.starts_with("POST /tv/search "));
        assert_eq!(body["query"], query);
    }
}

#[tokio::test]
async fn openai_preserves_inline_citations_and_only_sends_the_search_query() {
    let (listener, tool) = fixture("openai", &[]).await;
    let reply=json!({"status":"completed","output":[
        {"type":"web_search_call","status":"completed"},
        {"type":"message","content":[{"type":"output_text","text":"red fox","annotations":[
            {"type":"url_citation","title":"fox","url":"https://fox.test","start_index":4,"end_index":7}
        ]}]}
    ]}).to_string();
    let ((head, body), result) = tokio::join!(respond(&listener, "200 OK", &reply), call(&tool));
    assert!(head.starts_with("POST /oa/responses "));
    assert!(head.contains("authorization: Bearer OPENAI"));
    assert_eq!(
        body,
        json!({"model":"web-example","input":"red fox","store":false,
        "tools":[{"type":"web_search"}],"tool_choice":"required","max_tool_calls":1})
    );
    assert_eq!(result["text"], "red fox");
    assert_eq!(result["citations"][0]["url"], "https://fox.test");
    assert_eq!(result["citations"][0]["start_index"], 4);
}

#[tokio::test]
async fn preflight_and_cancel_keep_credentials_unread() {
    let (_listener, mut tool) = fixture("openai", &["brave"]).await;
    tool.lookup = |_| unreachable!();
    let token = CancellationToken::new();
    let ctx = context(&token);
    for bad in [
        r#"["red fox",1]"#,
        r#"{"query":" "}"#,
        r#"{"query":"x","max_results":0}"#,
        r#"{"query":"x","max_results":11}"#,
        r#"{"query":"x","primary":"brave"}"#,
    ] {
        assert!(tool.prepare(bad, &ctx).await.is_err());
    }
    let plan = tool.prepare(r#"{"query":"test"}"#, &ctx).await.unwrap();
    token.cancel();
    let CallProgress::Complete(output) = plan.execute(ctx.clone()).await else {
        unreachable!()
    };
    assert!(output.is_error);
}

#[tokio::test]
async fn uncertain_execution_never_forwards_the_query_or_credentials() {
    let (listener, mut tool) = fixture("brave", &["tavily"]).await;
    tool.lookup = |name| {
        assert_eq!(name, "BRAVE");
        Some("brave-private-key".into())
    };
    for (status, body) in [
        ("302 Found\r\nLocation: /elsewhere", ""),
        ("502 Bad Gateway", ""),
        ("504 Gateway Timeout", ""),
        ("200 OK", "not JSON"),
    ] {
        let (_, output) = timeout(Duration::from_secs(2), async {
            tokio::join!(respond(&listener, status, body), execute(&tool, "red fox"))
        })
        .await
        .unwrap();
        assert!(output.is_error);
        assert!(!output.text.contains("brave-private-key"));
        assert!(!output.text.contains("red fox"));
    }
}
