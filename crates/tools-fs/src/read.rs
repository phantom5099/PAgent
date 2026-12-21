//! 读取文本与遍历目录。读取范围不受写入策略约束，遍历时跳过遇到的符号链接。

use std::{
    borrow::Cow,
    fs::{self, File},
    io::{BufRead, BufReader},
    ops::ControlFlow,
    path::{Path, PathBuf},
};

use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use tool::{PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolSpec};

use crate::{resolve_path, run_blocking_outcome};

const MAX_READ_BYTES: usize = 128 * 1024;
const DEFAULT_READ_LIMIT: usize = 2000;
const MAX_LIST_ENTRIES: usize = 500;
const MAX_GLOB_MATCHES: usize = 500;
const MAX_GREP_MATCHES: usize = 200;
const MAX_GREP_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_WALK_DEPTH: usize = 64;

const READ_FILE_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["path"],
  "properties": {
    "path": { "type": "string" },
    "offset": { "type": "integer", "minimum": 1 },
    "limit": { "type": "integer", "minimum": 1, "maximum": 5000 }
  }
}"#;

const LIST_DIR_SCHEMA: &str = r#"{
  "type": "object",
  "properties": {
    "path": { "type": "string" },
    "depth": { "type": "integer", "minimum": 1, "maximum": 3 }
  }
}"#;

const GLOB_FILES_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["pattern"],
  "properties": {
    "pattern": { "type": "string" },
    "path": { "type": "string" }
  }
}"#;

const GREP_SEARCH_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["query"],
  "properties": {
    "query": { "type": "string" },
    "path": { "type": "string" },
    "caseSensitive": { "type": "boolean" }
  }
}"#;

#[derive(Deserialize)]
struct ReadFileArgs {
    path: String,
    #[serde(default)]
    offset: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct ListDirArgs {
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    depth: Option<usize>,
}

#[derive(Deserialize)]
struct GlobFilesArgs {
    pattern: String,
    #[serde(default)]
    path: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GrepSearchArgs {
    query: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default = "default_true")]
    case_sensitive: bool,
}

const fn default_true() -> bool {
    true
}

/// 按行读取 UTF-8 文本，以行数与格式化字节数限制输出。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReadFileTool;

impl Tool for ReadFileTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read_file",
            description: "Read UTF-8 text lines from a file with optional 1-based line offset and limit.",
            parameters_schema_json: READ_FILE_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: ReadFileArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => return ToolOutcome::err(format!("invalid read_file arguments: {err}")),
            };
            if args.path.trim().is_empty() {
                return ToolOutcome::err("read_file path must be non-empty");
            }
            let target = resolve_path(ctx.cwd(), &args.path);
            let offset = args.offset.unwrap_or(1).max(1);
            let limit = args.limit.unwrap_or(DEFAULT_READ_LIMIT).clamp(1, 5000);
            let cancel = ctx.cancel().clone();
            run_blocking_outcome(move || read_file_sync(&target, offset, limit, &cancel)).await
        })
    }
}

/// 列出目录条目（按路径确定性排序，不跟随软链环，不受写入沙箱限制）。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ListDirTool;

impl Tool for ListDirTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "list_dir",
            description: "List files and subdirectories in a directory up to depth 3.",
            parameters_schema_json: LIST_DIR_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: ListDirArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => return ToolOutcome::err(format!("invalid list_dir arguments: {err}")),
            };
            let root = args
                .path
                .as_deref()
                .filter(|p| !p.trim().is_empty())
                .map_or_else(|| ctx.cwd().to_path_buf(), |p| resolve_path(ctx.cwd(), p));
            let depth = args.depth.unwrap_or(1).clamp(1, 3);
            let cancel = ctx.cancel().clone();
            run_blocking_outcome(move || list_dir_sync(&root, depth, &cancel)).await
        })
    }
}

/// 按通配符递归搜索文件路径（支持 `*` / `**` / `?`，不跟随软链、达上限或取消即早停）。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct GlobFilesTool;

impl Tool for GlobFilesTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "glob_files",
            description: "Find files matching a glob pattern (*, **, ?) under a directory.",
            parameters_schema_json: GLOB_FILES_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: GlobFilesArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid glob_files arguments: {err}"));
                }
            };
            let root = args
                .path
                .as_deref()
                .filter(|p| !p.trim().is_empty())
                .map_or_else(|| ctx.cwd().to_path_buf(), |p| resolve_path(ctx.cwd(), p));
            let pattern = args.pattern;
            let cancel = ctx.cancel().clone();
            run_blocking_outcome(move || glob_files_sync(&root, &pattern, &cancel)).await
        })
    }
}

/// 在文件或目录中执行字面量子串搜索（支持大小写开关，不跟随软链、达上限或取消即早停）。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct GrepSearchTool;

impl Tool for GrepSearchTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "grep_search",
            description: "Search for a literal substring across a file or directory tree.",
            parameters_schema_json: GREP_SEARCH_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: GrepSearchArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid grep_search arguments: {err}"));
                }
            };
            if args.query.is_empty() {
                return ToolOutcome::err("grep_search query must be non-empty");
            }
            let root = args
                .path
                .as_deref()
                .filter(|p| !p.trim().is_empty())
                .map_or_else(|| ctx.cwd().to_path_buf(), |p| resolve_path(ctx.cwd(), p));
            let query = args.query;
            let case_sensitive = args.case_sensitive;
            let cancel = ctx.cancel().clone();
            run_blocking_outcome(move || grep_search_sync(&root, &query, case_sensitive, &cancel))
                .await
        })
    }
}

fn read_file_sync(
    path: &Path,
    offset: usize,
    limit: usize,
    cancel: &CancellationToken,
) -> Result<String, String> {
    let file =
        File::open(path).map_err(|err| format!("failed to open '{}': {err}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut raw_line = Vec::new();
    let mut out = String::new();
    let mut line_no = 0usize;
    let mut emitted = 0usize;
    let mut truncated = false;

    loop {
        if cancel.is_cancelled() {
            return Err("read_file cancelled".to_owned());
        }
        raw_line.clear();
        let n = reader
            .read_until(b'\n', &mut raw_line)
            .map_err(|err| format!("failed to read '{}': {err}", path.display()))?;
        if n == 0 {
            break;
        }
        if raw_line.contains(&0) {
            return Err(format!("refusing to read binary file '{}'", path.display()));
        }
        line_no += 1;
        if line_no < offset {
            continue;
        }
        if emitted >= limit {
            truncated = true;
            break;
        }
        let text_line = std::str::from_utf8(&raw_line)
            .map_err(|_| format!("file '{}' is not valid UTF-8", path.display()))?
            .trim_end_matches(['\r', '\n']);
        let formatted = format!("{line_no}: {text_line}\n");
        if out.len() + formatted.len() > MAX_READ_BYTES {
            truncated = true;
            break;
        }
        out.push_str(&formatted);
        emitted += 1;
    }
    if truncated {
        out.push_str("... [output truncated]\n");
    }
    Ok(out)
}

fn list_dir_sync(
    root: &Path,
    max_depth: usize,
    cancel: &CancellationToken,
) -> Result<String, String> {
    let mut entries = Vec::new();
    collect_dir_entries(root, root, 1, max_depth, cancel, &mut entries)?;
    entries.sort();
    let truncated = entries.len() > MAX_LIST_ENTRIES;
    entries.truncate(MAX_LIST_ENTRIES);
    let mut out = entries.join("\n");
    if truncated {
        out.push_str("\n... [listing truncated]");
    }
    Ok(out)
}

fn collect_dir_entries(
    base: &Path,
    current: &Path,
    depth: usize,
    max_depth: usize,
    cancel: &CancellationToken,
    out: &mut Vec<String>,
) -> Result<(), String> {
    if cancel.is_cancelled() {
        return Err("list_dir cancelled".to_owned());
    }
    let rd = fs::read_dir(current)
        .map_err(|err| format!("failed to list '{}': {err}", current.display()))?;
    let mut children = Vec::new();
    for entry in rd.flatten() {
        children.push((entry.path(), entry.file_type().ok()));
    }
    children.sort_by(|a, b| a.0.cmp(&b.0));

    for (path, file_type) in children {
        if out.len() > MAX_LIST_ENTRIES || cancel.is_cancelled() {
            break;
        }
        let rel = path
            .strip_prefix(base)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let is_symlink = file_type.is_some_and(|ft| ft.is_symlink());
        let is_dir = !is_symlink && file_type.is_some_and(|ft| ft.is_dir());
        if is_dir {
            out.push(format!("{rel}/"));
            if depth < max_depth && !should_skip_dir(&path) {
                drop(collect_dir_entries(
                    base,
                    &path,
                    depth + 1,
                    max_depth,
                    cancel,
                    out,
                ));
            }
        } else {
            let size = fs::symlink_metadata(&path).map_or(0, |m| m.len());
            out.push(format!("{rel} ({size}B)"));
        }
    }
    Ok(())
}

fn glob_files_sync(
    root: &Path,
    pattern: &str,
    cancel: &CancellationToken,
) -> Result<String, String> {
    if !root.exists() {
        return Err(format!("directory '{}' does not exist", root.display()));
    }
    let normalized_pat = pattern.replace('\\', "/");
    let mut matches = Vec::new();
    let _flow = walk_files(root, root, 0, cancel, &mut |rel, _full| {
        if glob_match(&normalized_pat, rel) {
            matches.push(rel.to_owned());
            if matches.len() >= MAX_GLOB_MATCHES {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    if cancel.is_cancelled() {
        return Err("glob_files cancelled".to_owned());
    }
    matches.sort();
    Ok(matches.join("\n"))
}

fn grep_search_sync(
    root: &Path,
    query: &str,
    case_sensitive: bool,
    cancel: &CancellationToken,
) -> Result<String, String> {
    if !root.exists() {
        return Err(format!("path '{}' does not exist", root.display()));
    }
    let needle: Cow<'_, str> = if case_sensitive {
        Cow::Borrowed(query)
    } else {
        Cow::Owned(query.to_lowercase())
    };
    let mut hits = Vec::new();
    if root.is_file() {
        search_single_file(
            root,
            &root.to_string_lossy(),
            &needle,
            case_sensitive,
            &mut hits,
        );
    } else {
        let _flow = walk_files(root, root, 0, cancel, &mut |rel, full| {
            search_single_file(full, rel, &needle, case_sensitive, &mut hits);
            if hits.len() >= MAX_GREP_MATCHES {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
    }
    if cancel.is_cancelled() {
        return Err("grep_search cancelled".to_owned());
    }
    Ok(hits.join("\n"))
}

fn search_single_file(
    path: &Path,
    display_path: &str,
    needle: &str,
    case_sensitive: bool,
    hits: &mut Vec<String>,
) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.len() > MAX_GREP_FILE_BYTES {
        return;
    }
    let Ok(bytes) = fs::read(path) else {
        return;
    };
    if bytes.iter().take(4096).any(|&b| b == 0) {
        return;
    }
    let Ok(text) = String::from_utf8(bytes) else {
        return;
    };
    for (idx, line) in text.lines().enumerate() {
        if hits.len() >= MAX_GREP_MATCHES {
            break;
        }
        let matched = if case_sensitive {
            line.contains(needle)
        } else {
            line.to_lowercase().contains(needle)
        };
        if matched {
            hits.push(format!("{display_path}:{}: {}", idx + 1, line));
        }
    }
}

fn walk_files(
    base: &Path,
    current: &Path,
    depth: usize,
    cancel: &CancellationToken,
    visit: &mut impl FnMut(&str, &Path) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if cancel.is_cancelled() {
        return ControlFlow::Break(());
    }
    let Ok(rd) = fs::read_dir(current) else {
        return ControlFlow::Continue(());
    };
    let mut entries: Vec<(PathBuf, Option<fs::FileType>)> = rd
        .flatten()
        .map(|e| (e.path(), e.file_type().ok()))
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    for (path, file_type) in entries {
        if cancel.is_cancelled() {
            return ControlFlow::Break(());
        }
        let Some(ft) = file_type else {
            continue;
        };
        // 避免沿目录链接回到已访问的祖先。
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            if depth < MAX_WALK_DEPTH && !should_skip_dir(&path) {
                walk_files(base, &path, depth + 1, cancel, visit)?;
            }
        } else if ft.is_file() {
            let rel = path
                .strip_prefix(base)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            visit(&rel, &path)?;
        }
    }
    ControlFlow::Continue(())
}

fn should_skip_dir(path: &Path) -> bool {
    matches!(
        path.file_name().and_then(|n| n.to_str()),
        Some(".git" | "node_modules" | "target")
    )
}

fn glob_match(pattern: &str, text: &str) -> bool {
    // 折叠连续 `**` 片段，消除 `**/**/...` 退化导致的指数回溯
    let mut pat_segs: Vec<&str> = Vec::new();
    for seg in pattern.split('/').filter(|s| !s.is_empty()) {
        if seg == "**" && pat_segs.last() == Some(&"**") {
            continue;
        }
        pat_segs.push(seg);
    }
    let txt_segs: Vec<&str> = text.split('/').filter(|s| !s.is_empty()).collect();
    match_segments_dp(&pat_segs, &txt_segs)
}

fn match_segments_dp(pat: &[&str], txt: &[&str]) -> bool {
    let cols = txt.len() + 1;
    let mut prev = vec![false; cols];
    let mut curr = vec![false; cols];
    if let Some(first) = prev.first_mut() {
        *first = true;
    }
    for &p in pat {
        curr.fill(false);
        if p == "**" {
            let mut matched_any = false;
            for c in 0..cols {
                if prev.get(c).copied().unwrap_or(false) {
                    matched_any = true;
                }
                if let Some(slot) = curr.get_mut(c) {
                    *slot = matched_any;
                }
            }
        } else {
            for c in 1..cols {
                let diag = prev.get(c - 1).copied().unwrap_or(false);
                if diag
                    && txt.get(c - 1).is_some_and(|t| wildcard_match(p, t))
                    && let Some(slot) = curr.get_mut(c)
                {
                    *slot = true;
                }
            }
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev.last().copied().unwrap_or(false)
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);
    while ti < t.len() {
        if p.get(pi) == Some(&'*') {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if p.get(pi) == Some(&'?') || p.get(pi) == t.get(ti) {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while p.get(pi) == Some(&'*') {
        pi += 1;
    }
    pi == p.len()
}
