//! 预演 V4A 补丁并检查路径冲突。逐项提交一旦开始就不再响应取消，失败时不会回滚已写项目。

use std::{
    ffi::{OsStr, OsString},
    fs,
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};

use sandbox::{canonicalize_for_write, recheck_write_target_before_write, required_write_mode};
use serde::Deserialize;
use tool::{Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolSpec};

use crate::{atomic_write_file, resolve_path, run_blocking_outcome};

const APPLY_PATCH_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["patch"],
  "properties": {
    "patch": { "type": "string" }
  }
}"#;

#[derive(Deserialize)]
struct ApplyPatchArgs {
    patch: String,
}

#[derive(Debug)]
enum PatchOp {
    Add {
        path: String,
        content: String,
    },
    Delete {
        path: String,
    },
    Update {
        path: String,
        move_to: Option<String>,
        chunks: Vec<PatchChunk>,
    },
}

#[derive(Debug)]
enum HunkLine {
    Context(String),
    Remove(String),
    Add(String),
}

#[derive(Debug)]
struct PatchChunk {
    lines: Vec<HunkLine>,
    anchor_to_eof: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum MoveDestSnapshot {
    Absent,
    RegularFile(Vec<u8>),
}

enum PlannedMutation {
    Write {
        path: PathBuf,
        content: String,
        /// 当目标位于同批次前序已确认删除的普通文件之下时，记录该前序被删文件规范路径：
        /// 删前越界预检先校验该锚点，真正落盘时待前序 `remove_file` 完成后再对 `path` 复检写入（消除 Unix 删前 `ENOTDIR`）。
        pre_unlink_anchor: Option<PathBuf>,
    },
    Delete {
        path: PathBuf,
    },
}

/// 应用 V4A 格式多文件补丁（全部 hunk 内存校验通过并统一越界审批后再落盘）。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ApplyPatchTool;

impl Tool for ApplyPatchTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "apply_patch",
            description: "Apply a multi-file V4A patch (*** Begin Patch ... *** End Patch). Validates all hunks before writing.",
            parameters_schema_json: APPLY_PATCH_SCHEMA,
            parallel_safe: false,
            modifies_files: true,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: ApplyPatchArgs = serde_json::from_str(arguments_json)
                .map_err(|err| ToolOutcome::err(format!("invalid apply_patch arguments: {err}")))?;
            let ops = parse_v4a_patch(&args.patch).map_err(ToolOutcome::err)?;
            let cwd = ctx.cwd().to_path_buf();
            let (cwd, ops, targets, snapshots, required) = tokio::task::spawn_blocking(move || {
                let (planned, snapshots) = plan_mutations(&cwd, &ops, None)?;
                let targets = planned
                    .into_iter()
                    .map(|item| match item {
                        PlannedMutation::Write { path, .. } | PlannedMutation::Delete { path } => {
                            path
                        }
                    })
                    .collect::<Vec<_>>();
                let required =
                    required_write_mode(&cwd, &targets).map_err(|err| err.to_string())?;
                Ok::<_, String>((cwd, ops, targets, snapshots, required))
            })
            .await
            .map_err(|err| ToolOutcome::err(format!("patch planner failed: {err}")))?
            .map_err(ToolOutcome::err)?;

            Ok(PreparedCall::new(
                Access::Write { required },
                move |ctx| async move {
                    let cancel = ctx.cancel().clone();
                    let policy = ctx.into_policy();
                    run_blocking_outcome(move || {
                        if cancel.is_cancelled() {
                            return Err("apply_patch cancelled".to_owned());
                        }
                        let (planned, _) = plan_mutations(&cwd, &ops, Some(&snapshots))?;
                        if !planned
                            .iter()
                            .map(PlannedMutation::target)
                            .eq(targets.iter().map(PathBuf::as_path))
                        {
                            return Err("patch targets changed after planning".to_owned());
                        }
                        commit_mutations(&policy, planned, &cancel)
                    })
                    .await
                },
            ))
        })
    }
}

fn parse_v4a_patch(raw: &str) -> Result<Vec<PatchOp>, String> {
    let lines: Vec<&str> = raw.lines().collect();
    let mut idx = 0usize;
    while lines.get(idx).is_some_and(|l| l.trim().is_empty()) {
        idx += 1;
    }
    if lines.get(idx).map(|l| l.trim_end()) != Some("*** Begin Patch") {
        return Err("patch must start with '*** Begin Patch'".to_owned());
    }
    idx += 1;

    let mut ops = Vec::new();
    while let Some(&line) = lines.get(idx) {
        if line.trim_end() == "*** End Patch" {
            if ops.is_empty() {
                return Err("patch contains no file operations".to_owned());
            }
            return Ok(ops);
        }
        if let Some(raw_path) = line.strip_prefix("*** Add File: ") {
            let path = require_non_empty_patch_path(raw_path, "Add File")?;
            idx += 1;
            let content = parse_added_content(&lines, &mut idx)?;
            ops.push(PatchOp::Add { path, content });
        } else if let Some(raw_path) = line.strip_prefix("*** Delete File: ") {
            let path = require_non_empty_patch_path(raw_path, "Delete File")?;
            idx += 1;
            ops.push(PatchOp::Delete { path });
        } else if let Some(raw_path) = line.strip_prefix("*** Update File: ") {
            let path = require_non_empty_patch_path(raw_path, "Update File")?;
            idx += 1;
            let move_to =
                if let Some(dest) = lines.get(idx).and_then(|l| l.strip_prefix("*** Move to: ")) {
                    idx += 1;
                    Some(require_non_empty_patch_path(dest, "Move to")?)
                } else {
                    None
                };
            let chunks = parse_update_chunks(&lines, &mut idx)?;
            ops.push(PatchOp::Update {
                path,
                move_to,
                chunks,
            });
        } else {
            return Err(format!("unexpected patch directive: '{line}'"));
        }
    }
    Err("patch missing closing '*** End Patch'".to_owned())
}

fn require_non_empty_patch_path(raw: &str, directive: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!(
            "patch directive '{directive}' requires a non-empty path"
        ));
    }
    Ok(trimmed.to_owned())
}

fn parse_added_content(lines: &[&str], idx: &mut usize) -> Result<String, String> {
    let mut out = Vec::new();
    while let Some(&line) = lines.get(*idx) {
        if line.trim_end() == "*** End of File" {
            *idx += 1;
            break;
        }
        if line.starts_with("*** ") {
            break;
        }
        let body = line
            .strip_prefix('+')
            .ok_or_else(|| format!("added file line must start with '+': '{line}'"))?;
        out.push(body);
        *idx += 1;
    }
    if out.is_empty() {
        Ok(String::new())
    } else {
        Ok(format!("{}\n", out.join("\n")))
    }
}

fn parse_update_chunks(lines: &[&str], idx: &mut usize) -> Result<Vec<PatchChunk>, String> {
    let mut chunks = Vec::new();
    let mut current: Option<PatchChunk> = None;
    while let Some(&line) = lines.get(*idx) {
        if line.trim_end() == "*** End of File" {
            let Some(mut chunk) = current.take() else {
                return Err("unexpected '*** End of File' without active update hunk".to_owned());
            };
            chunk.anchor_to_eof = true;
            chunks.push(chunk);
            *idx += 1;
            break;
        }
        if line.starts_with("*** ") {
            break;
        }
        if line.starts_with("@@") {
            if let Some(chunk) = current.take() {
                chunks.push(chunk);
            }
            current = Some(PatchChunk {
                lines: Vec::new(),
                anchor_to_eof: false,
            });
            *idx += 1;
            continue;
        }
        let chunk = current.get_or_insert_with(|| PatchChunk {
            lines: Vec::new(),
            anchor_to_eof: false,
        });
        if let Some(rest) = line.strip_prefix(' ') {
            chunk.lines.push(HunkLine::Context(rest.to_owned()));
        } else if let Some(rest) = line.strip_prefix('-') {
            chunk.lines.push(HunkLine::Remove(rest.to_owned()));
        } else if let Some(rest) = line.strip_prefix('+') {
            chunk.lines.push(HunkLine::Add(rest.to_owned()));
        } else {
            return Err(format!("invalid diff line in update hunk: '{line}'"));
        }
        *idx += 1;
    }
    if let Some(chunk) = current {
        chunks.push(chunk);
    }
    if chunks.is_empty() {
        return Err("update file operation has no hunks".to_owned());
    }
    Ok(chunks)
}

/// 未落盘尾部路径组件的平台比较包装：
/// - 非 Windows 按 `OsString` 精确字节比较；
/// - Windows 委托安全包装 `win_text_sys::compare_string_ordinal(..., Case::Insensitive)` 比较，若底层 API 报错则显式传播错误而非静默回退到另一套序关系。
#[derive(Clone, Debug)]
struct MissingSegment {
    #[cfg(not(windows))]
    raw: OsString,
    #[cfg(windows)]
    wide: Vec<u16>,
}

impl MissingSegment {
    fn new(seg: &OsStr) -> Self {
        #[cfg(not(windows))]
        {
            Self {
                raw: seg.to_os_string(),
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            Self {
                wide: seg.encode_wide().collect(),
            }
        }
    }

    fn same_as(&self, other: &Self) -> Result<bool, String> {
        #[cfg(not(windows))]
        {
            Ok(self.raw == other.raw)
        }
        #[cfg(windows)]
        {
            win_text_sys::compare_string_ordinal(
                &self.wide,
                &other.wide,
                win_text_sys::Case::Insensitive,
            )
            .map(|ord| ord == std::cmp::Ordering::Equal)
            .map_err(|err| format!("Windows ordinal path comparison failed: {err}"))
        }
    }
}

/// `apply_patch` 内部私有的目标路径判重与层级比较键：
/// 1. 已存在于磁盘的最深前缀经 `fs::canonicalize` 向操作系统查询真实目录/文件条目规范路径，并按精确 `OsString` 比较
///    （既将大小写不敏感目录中的别名折叠至唯一在盘拼写，也保留启用了 Windows 每目录大小写敏感目录中已并存的 `Foo`/`foo` 独立身份）；
/// 2. 尚未创建的尾部缺失组件由 [`MissingSegment::same_as`] 按默认卷新建冲突规则可失败比较。
#[derive(Clone, Debug)]
struct PatchTargetKey {
    existing_prefix: Vec<OsString>,
    missing_tail: Vec<MissingSegment>,
}

impl PatchTargetKey {
    fn from_path(path: &Path) -> Self {
        let mut missing_rev: Vec<MissingSegment> = Vec::new();
        let mut cursor = path;
        let canon_prefix = loop {
            if let Ok(canon) = fs::canonicalize(cursor) {
                break strip_windows_verbatim_prefix(canon);
            }
            match (cursor.file_name(), cursor.parent()) {
                (Some(name), Some(parent)) if !parent.as_os_str().is_empty() => {
                    missing_rev.push(MissingSegment::new(name));
                    cursor = parent;
                }
                _ => break cursor.to_path_buf(),
            }
        };

        let existing_prefix: Vec<OsString> = canon_prefix
            .components()
            .map(|c| c.as_os_str().to_os_string())
            .collect();
        missing_rev.reverse();
        Self {
            existing_prefix,
            missing_tail: missing_rev,
        }
    }

    fn same_target(&self, other: &Self) -> Result<bool, String> {
        if self.existing_prefix != other.existing_prefix
            || self.missing_tail.len() != other.missing_tail.len()
        {
            return Ok(false);
        }
        for (a, b) in self.missing_tail.iter().zip(&other.missing_tail) {
            if !a.same_as(b)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn is_strict_descendant_of(&self, ancestor: &Self) -> Result<bool, String> {
        if self.existing_prefix.len() < ancestor.existing_prefix.len()
            || !self.existing_prefix.starts_with(&ancestor.existing_prefix)
        {
            return Ok(false);
        }
        if self.existing_prefix.len() > ancestor.existing_prefix.len() {
            return Ok(ancestor.missing_tail.is_empty());
        }
        if self.missing_tail.len() <= ancestor.missing_tail.len() {
            return Ok(false);
        }
        for (a, b) in self.missing_tail.iter().zip(&ancestor.missing_tail) {
            if !a.same_as(b)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn strip_windows_verbatim_prefix(path: PathBuf) -> PathBuf {
    if !cfg!(windows) {
        return path;
    }
    let text = path.to_string_lossy();
    if let Some(stripped) = text.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{stripped}"));
    }
    if let Some(stripped) = text.strip_prefix(r"\\?\") {
        return PathBuf::from(stripped);
    }
    path
}

/// 单批次补丁路径状态唯一拥有者：统一维护全批去重占用、按提交序生效的前序普通文件删除与目录层级约束。
struct BatchPathTracker {
    claimed: Vec<PatchTargetKey>,
    written_files: Vec<(PatchTargetKey, PathBuf)>,
    deleted_files: Vec<(PathBuf, PatchTargetKey)>,
}

impl BatchPathTracker {
    fn with_capacity(cap: usize) -> Self {
        Self {
            claimed: Vec::with_capacity(cap),
            written_files: Vec::with_capacity(cap),
            deleted_files: Vec::new(),
        }
    }

    fn claim_unique(&mut self, path: &Path) -> Result<PatchTargetKey, String> {
        let key = PatchTargetKey::from_path(path);
        for existing in &self.claimed {
            if existing.same_target(&key)? {
                return Err(format!(
                    "patch references '{}' multiple times in conflicting operations",
                    path.display()
                ));
            }
        }
        self.claimed.push(key.clone());
        Ok(key)
    }

    fn is_deleted(&self, needle: &PatchTargetKey) -> Result<bool, String> {
        for (_, del_key) in &self.deleted_files {
            if del_key.same_target(needle)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn record_write(&mut self, path: &Path, key: PatchTargetKey) -> Result<(), String> {
        if fs::symlink_metadata(path).is_ok_and(|m| m.is_dir()) {
            return Err(format!(
                "cannot write '{}': target is an existing directory",
                path.display()
            ));
        }
        for (written_key, nested_path) in &self.written_files {
            if written_key.is_strict_descendant_of(&key)? {
                return Err(format!(
                    "patch cannot write file '{}' and nested path '{}' in the same batch",
                    path.display(),
                    nested_path.display()
                ));
            }
        }
        for ancestor in path.ancestors().skip(1) {
            if ancestor.as_os_str().is_empty() {
                break;
            }
            let anc_key = PatchTargetKey::from_path(ancestor);
            for (written_key, anc_written) in &self.written_files {
                if written_key.same_target(&anc_key)? {
                    return Err(format!(
                        "patch cannot write file '{}' and nested path '{}' in the same batch",
                        anc_written.display(),
                        path.display()
                    ));
                }
            }
            if let Ok(meta) = fs::symlink_metadata(ancestor)
                && !meta.is_dir()
                && !self.is_deleted(&anc_key)?
            {
                return Err(format!(
                    "cannot write '{}': ancestor '{}' is not a directory",
                    path.display(),
                    ancestor.display()
                ));
            }
        }
        self.written_files.push((key, path.to_path_buf()));
        Ok(())
    }

    fn record_delete(&mut self, path: PathBuf, key: PatchTargetKey) {
        self.deleted_files.push((path, key));
    }
}

/// 结合前序已确认删除的普通文件列表解析未来写目标：
/// - 常规路径直接委托 `canonicalize_for_write`（完整保留未删除文件祖先触发的 Unix `ENOTDIR` 等原始错误）；
/// - 仅当候选路径的某一前缀经 `canonicalize_for_write` 命中 `prior_deleted` 中的已确认待删普通文件，
///   且剩余相对后缀消解 `.`/`..` 后仍严格落在该被删文件内部时，才合成未来路径并返回该被删锚点。
fn resolve_write_target_with_prior_deletes(
    cwd: &Path,
    raw: &str,
    prior_deleted: &[(PathBuf, PatchTargetKey)],
) -> Result<(PathBuf, Option<PathBuf>), String> {
    let candidate = resolve_path(cwd, raw);
    resolve_candidate_against_prior_deletes(&candidate, prior_deleted)
}

fn resolve_candidate_against_prior_deletes(
    candidate: &Path,
    prior_deleted: &[(PathBuf, PatchTargetKey)],
) -> Result<(PathBuf, Option<PathBuf>), String> {
    match canonicalize_for_write(candidate) {
        Ok(canon) => {
            if prior_deleted.is_empty() {
                return Ok((canon, None));
            }
            let canon_key = PatchTargetKey::from_path(&canon);
            for (del_path, del_key) in prior_deleted {
                if canon_key.is_strict_descendant_of(del_key)? {
                    return Ok((canon, Some(del_path.clone())));
                }
            }
            Ok((canon, None))
        }
        Err(orig_err) => {
            if prior_deleted.is_empty() {
                return Err(orig_err.to_string());
            }
            let mut comps = candidate.components();
            let mut prefix = PathBuf::new();
            while let Some(comp) = comps.next() {
                prefix.push(comp.as_os_str());
                let rest_path = comps.as_path();
                if rest_path.as_os_str().is_empty() {
                    break;
                }
                let Ok(canon_anc) = canonicalize_for_write(&prefix) else {
                    continue;
                };
                let anc_key = PatchTargetKey::from_path(&canon_anc);
                let mut matched_anchor: Option<&PathBuf> = None;
                for (del_path, del_key) in prior_deleted {
                    if anc_key.same_target(del_key)? {
                        matched_anchor = Some(del_path);
                        break;
                    }
                }
                let Some(anchor_path) = matched_anchor else {
                    continue;
                };
                let mut tail_segments: Vec<OsString> = Vec::new();
                let mut rest_comps = rest_path.components();
                while let Some(r_comp) = rest_comps.next() {
                    match r_comp {
                        Component::Normal(seg) => tail_segments.push(seg.to_os_string()),
                        Component::ParentDir => {
                            if tail_segments.pop().is_none() {
                                let base = canon_anc.parent().unwrap_or(&canon_anc);
                                let climbed = base.join(rest_comps.as_path());
                                return resolve_candidate_against_prior_deletes(
                                    &climbed,
                                    prior_deleted,
                                );
                            }
                        }
                        Component::CurDir | Component::Prefix(_) | Component::RootDir => {}
                    }
                }
                if tail_segments.is_empty() {
                    return Ok((anchor_path.clone(), None));
                }
                let mut resolved = anchor_path.clone();
                for seg in tail_segments {
                    resolved.push(seg);
                }
                return Ok((resolved, Some(anchor_path.clone())));
            }
            Err(orig_err.to_string())
        }
    }
}

fn inspect_move_destination(
    src: &Path,
    dest: &Path,
    under_deleted_ancestor: bool,
) -> Result<MoveDestSnapshot, String> {
    if under_deleted_ancestor {
        return Ok(MoveDestSnapshot::Absent);
    }
    match fs::symlink_metadata(dest) {
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(MoveDestSnapshot::Absent),
        Err(err) => Err(format!(
            "failed to inspect move destination '{}': {err}",
            dest.display()
        )),
        Ok(meta) => {
            if meta.is_dir() || !fs::metadata(dest).is_ok_and(|m| m.is_file()) {
                return Err(format!(
                    "cannot move '{}' to '{}': destination is not a regular file",
                    src.display(),
                    dest.display()
                ));
            }
            let bytes = fs::read(dest).map_err(|err| {
                format!(
                    "failed to read existing move destination '{}': {err}",
                    dest.display()
                )
            })?;
            Ok(MoveDestSnapshot::RegularFile(bytes))
        }
    }
}

struct PlanState<'a> {
    cwd: &'a Path,
    expected_moves: Option<&'a [MoveDestSnapshot]>,
    move_idx: usize,
    planned: Vec<PlannedMutation>,
    paths: BatchPathTracker,
    move_snapshots: Vec<MoveDestSnapshot>,
}

fn plan_mutations(
    cwd: &Path,
    ops: &[PatchOp],
    expected_moves: Option<&[MoveDestSnapshot]>,
) -> Result<(Vec<PlannedMutation>, Vec<MoveDestSnapshot>), String> {
    let mut state = PlanState {
        cwd,
        expected_moves,
        move_idx: 0,
        planned: Vec::with_capacity(ops.len()),
        paths: BatchPathTracker::with_capacity(ops.len()),
        move_snapshots: Vec::new(),
    };

    for op in ops {
        match op {
            PatchOp::Add { path, content } => plan_add_op(&mut state, path, content)?,
            PatchOp::Delete { path } => plan_delete_op(&mut state, path)?,
            PatchOp::Update {
                path,
                move_to,
                chunks,
            } => plan_update_op(&mut state, path, move_to.as_deref(), chunks)?,
        }
    }

    Ok((state.planned, state.move_snapshots))
}

fn plan_add_op(state: &mut PlanState<'_>, path: &str, content: &str) -> Result<(), String> {
    let (target, pre_unlink_anchor) =
        resolve_write_target_with_prior_deletes(state.cwd, path, &state.paths.deleted_files)?;
    let key = state.paths.claim_unique(&target)?;
    if pre_unlink_anchor.is_none() && fs::symlink_metadata(&target).is_ok() {
        return Err(format!(
            "cannot add '{}': path already exists",
            target.display()
        ));
    }
    state.paths.record_write(&target, key)?;
    state.planned.push(PlannedMutation::Write {
        path: target,
        content: content.to_owned(),
        pre_unlink_anchor,
    });
    Ok(())
}

fn plan_delete_op(state: &mut PlanState<'_>, path: &str) -> Result<(), String> {
    let target =
        canonicalize_for_write(&resolve_path(state.cwd, path)).map_err(|err| err.to_string())?;
    let key = state.paths.claim_unique(&target)?;
    let meta = fs::metadata(&target)
        .map_err(|_| format!("cannot delete '{}': file does not exist", target.display()))?;
    if !meta.is_file() {
        return Err(format!(
            "cannot delete '{}': target is not a regular file",
            target.display()
        ));
    }
    state.paths.record_delete(target.clone(), key);
    state.planned.push(PlannedMutation::Delete { path: target });
    Ok(())
}

fn plan_update_op(
    state: &mut PlanState<'_>,
    path: &str,
    move_to: Option<&str>,
    chunks: &[PatchChunk],
) -> Result<(), String> {
    let src =
        canonicalize_for_write(&resolve_path(state.cwd, path)).map_err(|err| err.to_string())?;
    let src_key = state.paths.claim_unique(&src)?;
    let existing = fs::read_to_string(&src)
        .map_err(|err| format!("failed to read '{}': {err}", src.display()))?;
    let updated = apply_chunks_in_memory(&src, &existing, chunks)?;

    let Some(dest_raw) = move_to else {
        state.paths.record_write(&src, src_key)?;
        state.planned.push(PlannedMutation::Write {
            path: src,
            content: updated,
            pre_unlink_anchor: None,
        });
        return Ok(());
    };

    let (dest, pre_unlink_anchor) =
        resolve_write_target_with_prior_deletes(state.cwd, dest_raw, &state.paths.deleted_files)?;
    let dest_key = PatchTargetKey::from_path(&dest);
    // 自移动（含 ./a.txt 或同文件系统条目大小写改名）按原地更新处理，严禁先写后删丢数据
    if dest_key.same_target(&src_key)? {
        state.paths.record_write(&src, src_key)?;
        state.planned.push(PlannedMutation::Write {
            path: src,
            content: updated,
            pre_unlink_anchor: None,
        });
        return Ok(());
    }

    let claimed_dest_key = state.paths.claim_unique(&dest)?;
    let snapshot = inspect_move_destination(&src, &dest, pre_unlink_anchor.is_some())?;
    if let Some(expected_list) = state.expected_moves {
        if expected_list.get(state.move_idx) != Some(&snapshot) {
            return Err(format!(
                "cannot move '{}' to '{}': destination changed concurrently during approval",
                src.display(),
                dest.display()
            ));
        }
        state.move_idx += 1;
    } else {
        state.move_snapshots.push(snapshot);
    }
    // Move 提交序为先 Write(dest) 后 Delete(src)：先校验 Write(dest) 层级（此时 src 尚未删除），再登记 Delete(src)
    state.paths.record_write(&dest, claimed_dest_key)?;
    state.planned.push(PlannedMutation::Write {
        path: dest,
        content: updated,
        pre_unlink_anchor,
    });
    state.paths.record_delete(src.clone(), src_key);
    state.planned.push(PlannedMutation::Delete { path: src });
    Ok(())
}

struct SourceLine {
    text: String,
    ending: &'static str,
}

#[derive(Clone, Copy)]
enum FileEndingStyle {
    Uniform(&'static str),
    Mixed { first: &'static str },
}

enum MatchedHunkStep<'a> {
    Context(&'a SourceLine),
    Remove(&'a SourceLine),
    Add(&'a str),
}

struct MatchedChunk<'a> {
    start: usize,
    end: usize,
    hunk_ending: Option<&'static str>,
    steps: Vec<MatchedHunkStep<'a>>,
}

fn detect_file_ending_style(lines: &[SourceLine]) -> FileEndingStyle {
    let mut first: Option<&'static str> = None;
    for line in lines {
        if line.ending.is_empty() {
            continue;
        }
        match first {
            None => first = Some(line.ending),
            Some(prev) if prev != line.ending => return FileEndingStyle::Mixed { first: prev },
            Some(_) => {}
        }
    }
    FileEndingStyle::Uniform(first.unwrap_or("\n"))
}

fn split_source_lines(existing: &str) -> Vec<SourceLine> {
    existing
        .split_inclusive('\n')
        .map(|raw| {
            if let Some(stripped) = raw.strip_suffix("\r\n") {
                SourceLine {
                    text: stripped.to_owned(),
                    ending: "\r\n",
                }
            } else if let Some(stripped) = raw.strip_suffix('\n') {
                SourceLine {
                    text: stripped.to_owned(),
                    ending: "\n",
                }
            } else {
                SourceLine {
                    text: raw.to_owned(),
                    ending: "",
                }
            }
        })
        .collect()
}

fn try_match_chunk_at<'a>(
    haystack: &'a [SourceLine],
    chunk: &'a PatchChunk,
    offset: usize,
) -> Option<MatchedChunk<'a>> {
    let mut cursor = offset;
    let mut hunk_ending: Option<&'static str> = None;
    let mut steps = Vec::with_capacity(chunk.lines.len());

    for hl in &chunk.lines {
        match hl {
            HunkLine::Context(expected) => {
                let src = haystack.get(cursor)?;
                if src.text != *expected {
                    return None;
                }
                if hunk_ending.is_none() && !src.ending.is_empty() {
                    hunk_ending = Some(src.ending);
                }
                cursor += 1;
                steps.push(MatchedHunkStep::Context(src));
            }
            HunkLine::Remove(expected) => {
                let src = haystack.get(cursor)?;
                if src.text != *expected {
                    return None;
                }
                if hunk_ending.is_none() && !src.ending.is_empty() {
                    hunk_ending = Some(src.ending);
                }
                cursor += 1;
                steps.push(MatchedHunkStep::Remove(src));
            }
            HunkLine::Add(text) => {
                steps.push(MatchedHunkStep::Add(text.as_str()));
            }
        }
    }

    Some(MatchedChunk {
        start: offset,
        end: cursor,
        hunk_ending,
        steps,
    })
}

fn find_matched_chunk<'a>(
    haystack: &'a [SourceLine],
    chunk: &'a PatchChunk,
    start: usize,
) -> Option<MatchedChunk<'a>> {
    let old_count = chunk
        .lines
        .iter()
        .filter(|hl| matches!(hl, HunkLine::Context(_) | HunkLine::Remove(_)))
        .count();
    if old_count > haystack.len() {
        return None;
    }
    if chunk.anchor_to_eof {
        let eof_start = haystack.len() - old_count;
        return try_match_chunk_at(haystack, chunk, eof_start);
    }
    if old_count == 0 {
        let pos = start.min(haystack.len());
        return try_match_chunk_at(haystack, chunk, pos);
    }
    let last_start = haystack.len() - old_count;
    (start..=last_start)
        .find_map(|idx| try_match_chunk_at(haystack, chunk, idx))
        .or_else(|| {
            (0..start.min(last_start + 1)).find_map(|idx| try_match_chunk_at(haystack, chunk, idx))
        })
}

fn build_chunk_replacement(
    matched: MatchedChunk<'_>,
    file_style: FileEndingStyle,
) -> Vec<SourceLine> {
    let fallback_ending = match file_style {
        FileEndingStyle::Uniform(ending) => ending,
        FileEndingStyle::Mixed { first } => matched.hunk_ending.unwrap_or(first),
    };
    let mut replacement = Vec::with_capacity(matched.steps.len());
    let mut last_removed_ending: Option<&'static str> = None;

    for step in matched.steps {
        match step {
            MatchedHunkStep::Context(src) => {
                last_removed_ending = None;
                replacement.push(SourceLine {
                    text: src.text.clone(),
                    ending: src.ending,
                });
            }
            MatchedHunkStep::Remove(src) => {
                if !src.ending.is_empty() {
                    last_removed_ending = Some(src.ending);
                }
            }
            MatchedHunkStep::Add(text) => {
                let ending = match file_style {
                    FileEndingStyle::Uniform(uniform) => uniform,
                    FileEndingStyle::Mixed { .. } => last_removed_ending.unwrap_or(fallback_ending),
                };
                replacement.push(SourceLine {
                    text: text.to_owned(),
                    ending,
                });
            }
        }
    }
    replacement
}

/// 由应用完全部 hunk 后的完整行序列统一维护行分隔符与 EOF 无尾换行不变量：
/// 任何因跨 hunk 追加而从原末行退为中间行的元素自动补齐紧邻行尾（保留混合行尾），末行按原文件 EOF 状态收敛。
fn finalize_line_endings(
    lines: &mut [SourceLine],
    file_style: FileEndingStyle,
    preserve_eof_without_newline: bool,
) {
    let Some((last, non_final)) = lines.split_last_mut() else {
        return;
    };
    let mut carry_ending = match file_style {
        FileEndingStyle::Uniform(ending) => ending,
        FileEndingStyle::Mixed { first } => first,
    };
    for line in non_final {
        if line.ending.is_empty() {
            line.ending = carry_ending;
        } else {
            carry_ending = line.ending;
        }
    }
    if preserve_eof_without_newline {
        last.ending = "";
    }
}

fn apply_chunks_in_memory(
    path: &Path,
    existing: &str,
    chunks: &[PatchChunk],
) -> Result<String, String> {
    let preserve_eof_without_newline = !existing.is_empty() && !existing.ends_with('\n');
    let mut lines = split_source_lines(existing);
    let file_style = detect_file_ending_style(&lines);
    let mut cursor = 0usize;

    for chunk in chunks {
        let Some(matched) = find_matched_chunk(&lines, chunk, cursor) else {
            return Err(format!(
                "patch hunk failed to match in '{}'",
                path.display()
            ));
        };
        let pos = matched.start;
        let end = matched.end;
        let replacement = build_chunk_replacement(matched, file_style);
        let new_len = replacement.len();
        lines.splice(pos..end, replacement);
        cursor = pos + new_len;
    }

    finalize_line_endings(&mut lines, file_style, preserve_eof_without_newline);

    let total_cap: usize = lines.iter().map(|l| l.text.len() + l.ending.len()).sum();
    let mut out = String::with_capacity(total_cap);
    for line in lines {
        out.push_str(&line.text);
        out.push_str(line.ending);
    }
    Ok(out)
}

impl PlannedMutation {
    fn target(&self) -> &Path {
        match self {
            Self::Write { path, .. } | Self::Delete { path } => path,
        }
    }
}

fn verify_target(policy: &sandbox::ExecutionPolicy, target: &Path) -> Result<PathBuf, String> {
    let canonical =
        recheck_write_target_before_write(policy, target).map_err(|err| err.to_string())?;
    if canonical != target {
        return Err("patch target changed after planning".to_owned());
    }
    Ok(canonical)
}

fn commit_mutations(
    effective: &sandbox::ExecutionPolicy,
    planned: Vec<PlannedMutation>,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<String, String> {
    // 删除前，Unix 上尚不能解析位于该文件下的未来子路径。
    for item in &planned {
        let target = match item {
            PlannedMutation::Write {
                path,
                pre_unlink_anchor,
                ..
            } => pre_unlink_anchor.as_deref().unwrap_or(path),
            PlannedMutation::Delete { path } => path,
        };
        verify_target(effective, target)?;
    }

    // 仅在首项提交前响应取消，避免中断已部分提交的多文件操作。
    if cancel.is_cancelled() {
        return Err("apply_patch cancelled".to_owned());
    }

    let mut summary = Vec::with_capacity(planned.len());
    for item in planned {
        let target = verify_target(effective, item.target())?;
        match item {
            PlannedMutation::Write { content, .. } => {
                atomic_write_file(&target, content.as_bytes())?;
                summary.push(format!("M {}", target.display()));
            }
            PlannedMutation::Delete { .. } => {
                fs::remove_file(&target)
                    .map_err(|err| format!("failed to delete '{}': {err}", target.display()))?;
                summary.push(format!("D {}", target.display()));
            }
        }
    }
    Ok(summary.join("\n"))
}
