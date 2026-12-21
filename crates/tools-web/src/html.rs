//! 网页正文与搜索摘要共用的 HTML 片段提取。

/// 将 HTML 剥离 `<script>`/`<style>` 与标签并压缩连续空白为可读文本。
pub(super) fn html_to_readable_text(html: &str) -> String {
    let without_blocks = strip_tag_blocks(&strip_tag_blocks(html, "script"), "style");
    let mut plain = String::with_capacity(without_blocks.len());
    let mut in_tag = false;
    for ch in without_blocks.chars() {
        match ch {
            '<' => {
                in_tag = true;
                plain.push(' ');
            }
            '>' => in_tag = false,
            _ if !in_tag => plain.push(ch),
            _ => {}
        }
    }
    let decoded = decode_basic_entities(&plain);
    decoded.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn strip_tag_blocks(input: &str, tag: &str) -> String {
    let open_pat = format!("<{tag}");
    let close_pat = format!("</{tag}>");
    let lower = input.to_ascii_lowercase();
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;

    while let Some(rel_start) = lower.get(cursor..).and_then(|s| s.find(&open_pat)) {
        let start = cursor + rel_start;
        if let Some(before) = input.get(cursor..start) {
            out.push_str(before);
        }
        if let Some(rel_end) = lower.get(start..).and_then(|s| s.find(&close_pat)) {
            cursor = start + rel_end + close_pat.len();
        } else {
            return out;
        }
    }
    if let Some(rest) = input.get(cursor..) {
        out.push_str(rest);
    }
    out
}

pub(super) fn decode_basic_entities(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&nbsp;", " ")
}
