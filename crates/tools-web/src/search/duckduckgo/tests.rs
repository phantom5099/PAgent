use super::parse;

#[test]
fn parse_search_results() {
    let ddg = r#"<div><a class="result__a" href="https://rust-lang.org">Rust <b>Lang</b></a><a class="result__snippet">Systems programming language</a></div>"#;
    let parsed = parse(ddg, 5);
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].title, "Rust Lang");
    assert_eq!(parsed[0].url, "https://rust-lang.org");
    assert_eq!(parsed[0].snippet, "Systems programming language");

    // 确认多字节 UTF-8 字符恰好跨越 +1024 字节偏移时不会丢失摘要
    let padding = "中".repeat(400);
    let cjk_ddg = format!(
        r#"<div><a class="result__a" href="https://example.org">中文标题</a><a class="result__snippet">中文摘要内容</a>{padding}</div>"#
    );
    let cjk_parsed = parse(&cjk_ddg, 5);
    assert_eq!(cjk_parsed.len(), 1);
    assert_eq!(cjk_parsed[0].snippet, "中文摘要内容");
}
