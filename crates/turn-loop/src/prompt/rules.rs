//! 读取工作区根目录的项目规则，按 UTF-8 字符边界截断至 128 KiB。

use std::{
    fs::File,
    io::{ErrorKind, Read},
};

use session::WorkspacePath;

const PROJECT_RULES_FILE: &str = "AGENTS.md";
const MAX_RULE_FILE_BYTES: usize = 128 * 1024;
const OBSERVATION_WINDOW_BYTES: usize = MAX_RULE_FILE_BYTES + 4;
const MAX_UTF8_CHAR_TAIL_BYTES: usize = 3;
const READ_BOUND_BYTES: usize = OBSERVATION_WINDOW_BYTES + MAX_UTF8_CHAR_TAIL_BYTES;

pub(super) fn load_project_rules(cwd: &WorkspacePath) -> Option<String> {
    let file = match File::open(cwd.as_path().join(PROJECT_RULES_FILE)) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return None,
        Err(err) => {
            tracing::warn!(
                module = "turn_loop",
                error_kind = ?err.kind(),
                "failed to open rules file; skipping"
            );
            return None;
        }
    };

    let mut buf = Vec::new();
    if let Err(err) = file.take(READ_BOUND_BYTES as u64).read_to_end(&mut buf) {
        tracing::warn!(
            module = "turn_loop",
            error_kind = ?err.kind(),
            "failed to read rules file; skipping"
        );
        return None;
    }

    // 一个 UTF-8 字符最多占四个字节。多读三个字节，避免把跨过观察窗口末尾的字符误判为损坏。
    let first_chunk = buf.utf8_chunks().next()?;
    let valid = first_chunk.valid();
    if !first_chunk.invalid().is_empty() && valid.len() < OBSERVATION_WINDOW_BYTES {
        tracing::warn!(
            module = "turn_loop",
            "rules file contains invalid UTF-8 bytes; skipping"
        );
        return None;
    }

    let capped = if valid.len() > MAX_RULE_FILE_BYTES {
        let end = valid.floor_char_boundary(MAX_RULE_FILE_BYTES);
        valid.get(..end)?
    } else {
        valid
    };

    let trimmed = capped.trim();
    (!trimmed.is_empty()).then(|| format!("## Project-level Rules\n\n{trimmed}"))
}
