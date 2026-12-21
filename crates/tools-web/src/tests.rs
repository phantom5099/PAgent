use serde_json::json;

use crate::{
    WebConfig, html_to_readable_text,
    http::{CheckedWebUrl, format_reqwest_error},
};

#[test]
fn checked_web_url_blocks_private_ips_non_http_schemes_and_embedded_credentials() {
    assert!(CheckedWebUrl::parse("http://127.0.0.1:8080/secret").is_err());
    assert!(CheckedWebUrl::parse("http://169.254.169.254/latest/meta-data").is_err());
    assert!(CheckedWebUrl::parse("http://[::ffff:127.0.0.1]/").is_err());
    assert!(CheckedWebUrl::parse("file:///etc/passwd").is_err());
    assert!(CheckedWebUrl::parse("https://user:pass@example.com/").is_err());
    assert!(CheckedWebUrl::parse("https://93.184.216.34/doc").is_ok());

    let err =
        CheckedWebUrl::parse("https://admin:top-secret-pw@[::1/path?api_key=sensitive-token-123")
            .unwrap_err();
    assert!(!err.contains("top-secret-pw"));
    assert!(!err.contains("sensitive-token-123"));
}

#[test]
fn html_extractor_strips_scripts_styles() {
    let html = "<html><head><style>body{color:red}</style></head><body><script>evil()</script><h1>Hello &amp; World</h1><p>Rust</p></body></html>";
    assert_eq!(html_to_readable_text(html), "Hello & World Rust");
}

#[test]
fn format_reqwest_error_strips_attached_url_path_and_query_tokens() {
    let tagged_url =
        reqwest::Url::parse("https://example.com/oauth/callback?api_key=query-secret-789").unwrap();
    let raw_err = reqwest::Client::new()
        .get("http://[::1]:bad")
        .build()
        .unwrap_err()
        .with_url(tagged_url);
    assert!(raw_err.to_string().contains("query-secret-789"));

    let formatted = format_reqwest_error(raw_err);
    assert!(!formatted.contains("example.com"));
    assert!(!formatted.contains("/oauth/callback"));
    assert!(!formatted.contains("query-secret-789"));
}
#[test]
fn search_keys_are_scoped_to_origin_and_provider_options() {
    let parse = |url: &str| {
        serde_json::from_value::<WebConfig>(json!({"search":{
            "primary":"openai", "providers":{"openai":{"baseUrl":url}}
        }}))
    };
    assert!(parse("https://api.openai.com:443/other").is_ok());
    for url in [
        "http://api.openai.com",
        "https://api.openai.com:444",
        "https://api.openai.com.example.org/v1",
        "https://api.openai.com/v1?api_key=abc",
    ] {
        assert!(parse(url).is_err());
    }
    for search in [
        json!({"primary":"brave","providers":{"duckduckgo":{"apiKeyEnv":"KEY"}}}),
        json!({"primary":"tavily","providers":{"tavily":{"model":"abc"}}}),
        json!({"primary":"deepseek","providers":{"brave":{"apiKeyEnv":"0LEGACY"}}}),
        json!({"primary":"deepseek","providers":{"deepseek":{"baseUrl":"https://127.0.0.1","apiKeyEnv":"KEY"}}}),
        json!({"fallbacks":["deepseek"]}),
    ] {
        assert!(serde_json::from_value::<WebConfig>(json!({"search":search})).is_err());
    }
}
