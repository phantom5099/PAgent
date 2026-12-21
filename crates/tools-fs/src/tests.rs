use std::{fs, path::Path};

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use tool::{CallProgress, PreparedCall, Tool, ToolContext, ToolOutcome};

use crate::{
    patch::ApplyPatchTool,
    read::{GlobFilesTool, GrepSearchTool, ReadFileTool},
    write::{EditFileTool, WriteFileTool},
};

fn context<'a>(cwd: &Path, mode: SandboxMode, cancel: &'a CancellationToken) -> ToolContext<'a> {
    let policy = ExecutionPolicy::new(cwd, mode, NetworkAccess::Disabled);
    ToolContext::new("s1", "s1", "c1", std::borrow::Cow::Owned(policy), cancel)
}

async fn complete<'a>(call: PreparedCall<'a>, ctx: &ToolContext<'a>) -> ToolOutcome {
    let CallProgress::Complete(outcome) = call.execute(ctx.clone()).await else {
        panic!("unexpected second filesystem operation");
    };
    outcome
}

async fn run(tool: &dyn Tool, args: &str, ctx: &ToolContext<'_>) -> ToolOutcome {
    match tool.prepare(args, ctx).await {
        Ok(call) => complete(call, ctx).await,
        Err(err) => err,
    }
}

#[tokio::test]
async fn searches_skip_only_the_branch_beyond_the_depth_limit() {
    let ws = tempdir().unwrap();
    // 先遇到过深的子目录，再遇到第 64 层的文件、根下的同级目录和文件。
    let prefix = "a/".repeat(64);
    let boundary = ws.path().join(&prefix);
    fs::create_dir_all(boundary.join("a")).unwrap();
    fs::write(boundary.join("a/too-deep.txt"), "gamma").unwrap();
    fs::write(boundary.join("edge.txt"), "gamma").unwrap();
    fs::create_dir(ws.path().join("src")).unwrap();
    fs::write(ws.path().join("src/demo.txt"), "alpha\nbeta\ngamma\n").unwrap();
    fs::write(ws.path().join("z.txt"), "gamma").unwrap();

    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::ReadOnly, &cancel);
    let glob = run(&GlobFilesTool, r#"{"pattern":"**/*.txt"}"#, &ctx).await;
    let grep = run(
        &GrepSearchTool,
        r#"{"query":"GAMMA","caseSensitive":false}"#,
        &ctx,
    )
    .await;
    assert!(!glob.is_error && !grep.is_error);
    assert_eq!(
        (glob.text, grep.text),
        (
            format!("{prefix}edge.txt\nsrc/demo.txt\nz.txt"),
            format!("{prefix}edge.txt:1: gamma\nsrc/demo.txt:3: gamma\nz.txt:1: gamma"),
        )
    );
}

#[tokio::test]
async fn file_writes_obey_the_execution_policy() {
    let ws = tempdir().unwrap();
    let f = ws.path().join("src").join("demo.txt");
    fs::create_dir_all(f.parent().unwrap()).unwrap();
    fs::write(&f, "alpha\nbeta\ngamma\n").unwrap();

    let cancel = CancellationToken::new();
    {
        let ctx = context(ws.path(), SandboxMode::ReadOnly, &cancel);
        let r = run(
            &ReadFileTool,
            r#"{"path":"src/demo.txt","offset":2,"limit":1}"#,
            &ctx,
        )
        .await;
        assert!(!r.is_error);
        assert!(r.text.contains("2: beta"));

        let denied = run(
            &WriteFileTool,
            r#"{"path":"src/new.txt","content":"hi"}"#,
            &ctx,
        )
        .await;
        assert!(denied.is_error);
        assert!(!ws.path().join("src").join("new.txt").exists());
    }

    {
        let ctx = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);
        let ok = run(
            &WriteFileTool,
            r#"{"path":"src/new.txt","content":"approved"}"#,
            &ctx,
        )
        .await;
        assert!(!ok.is_error);
        assert_eq!(
            fs::read_to_string(ws.path().join("src").join("new.txt")).unwrap(),
            "approved"
        );
    }
}

#[tokio::test]
async fn apply_patch_validates_all_hunks_before_writing_and_edit_file_replaces_exact() {
    let ws = tempdir().unwrap();
    let f1 = ws.path().join("a.txt");
    let f2 = ws.path().join("b.txt");
    fs::write(&f1, "line1\nline2\n").unwrap();
    fs::write(&f2, "hello\n").unwrap();

    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);

    // 第 2 个文件 hunk 匹配失败时，第 1 个文件绝对不能被改动
    let bad_patch = "*** Begin Patch\n*** Update File: a.txt\n@@\n-line1\n+LINE1\n line2\n*** Update File: b.txt\n@@\n-DOES_NOT_EXIST\n+X\n*** End Patch\n";
    let bad_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": bad_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(bad_res.is_error);
    assert_eq!(fs::read_to_string(&f1).unwrap(), "line1\nline2\n");

    // 全部 hunk 合法时原子更新并新增文件
    let good_patch = "*** Begin Patch\n*** Update File: a.txt\n@@\n-line1\n+LINE1\n line2\n*** Add File: c.txt\n+created\n*** End Patch\n";
    let good_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": good_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(!good_res.is_error);
    assert_eq!(fs::read_to_string(&f1).unwrap(), "LINE1\nline2\n");
    assert_eq!(
        fs::read_to_string(ws.path().join("c.txt")).unwrap(),
        "created\n"
    );

    let edit_res = run(
        &EditFileTool,
        r#"{"path":"b.txt","oldString":"hello","newString":"world"}"#,
        &ctx,
    )
    .await;
    assert!(!edit_res.is_error);
    assert_eq!(fs::read_to_string(&f2).unwrap(), "world\n");
}

#[tokio::test]
async fn edit_file_re_applies_against_latest_disk_content_after_approval() {
    // 1. 等待审批期间用户修改第二行，批准后第一行更新且第二行完整保留
    let ws = tempdir().unwrap();
    let f = ws.path().join("doc.txt");
    fs::write(&f, "before\nother line\n").unwrap();
    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);
    let args = r#"{"path":"doc.txt","oldString":"before","newString":"after"}"#;
    let call = EditFileTool.prepare(args, &ctx).await.unwrap();
    fs::write(&f, "before\nuser changes the other line\n").unwrap();
    let out = complete(call, &ctx).await;
    assert!(!out.is_error);
    assert_eq!(
        fs::read_to_string(&f).unwrap(),
        "after\nuser changes the other line\n"
    );

    // 2. 等待审批期间用户改动了待替换行本身，批准后必须报错并保留用户保存
    fs::write(&f, "before\nother line\n").unwrap();
    let cancel = CancellationToken::new();
    let ctx_conflict = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);
    let args = r#"{"path":"doc.txt","oldString":"before","newString":"after"}"#;
    let call = EditFileTool.prepare(args, &ctx_conflict).await.unwrap();
    fs::write(&f, "user rewrote line 1\nother line\n").unwrap();
    let conflict = complete(call, &ctx_conflict).await;
    assert!(conflict.is_error);
    assert_eq!(
        fs::read_to_string(&f).unwrap(),
        "user rewrote line 1\nother line\n"
    );
}

#[tokio::test]
async fn apply_patch_re_plans_against_latest_disk_content_after_approval() {
    // 1. 等待审批期间用户修改第二行，批准后按最新磁盘重匹配并保留用户保存
    let ws1 = tempdir().unwrap();
    let f1 = ws1.path().join("doc.txt");
    fs::write(&f1, "before\nother line\n").unwrap();
    let cancel = CancellationToken::new();
    let ctx1 = context(ws1.path(), SandboxMode::WorkspaceWrite, &cancel);
    let patch = "*** Begin Patch\n*** Update File: doc.txt\n@@\n-before\n+after\n*** End Patch\n";
    let args = serde_json::json!({ "patch": patch }).to_string();
    let call = ApplyPatchTool.prepare(&args, &ctx1).await.unwrap();
    fs::write(&f1, "before\nuser changes the other line\n").unwrap();
    let out1 = complete(call, &ctx1).await;
    assert!(!out1.is_error);
    assert_eq!(
        fs::read_to_string(&f1).unwrap(),
        "after\nuser changes the other line\n"
    );

    // 2. 多文件补丁中任一文件在审批期间冲突，全部文件均不被写入
    let ws2 = tempdir().unwrap();
    let fa = ws2.path().join("a.txt");
    let fb = ws2.path().join("b.txt");
    fs::write(&fa, "a1\n").unwrap();
    fs::write(&fb, "before\nother line\n").unwrap();
    let cancel = CancellationToken::new();
    let ctx2 = context(ws2.path(), SandboxMode::WorkspaceWrite, &cancel);
    let multi_patch = "*** Begin Patch\n*** Update File: a.txt\n@@\n-a1\n+a2\n*** Update File: b.txt\n@@\n-before\n+after\n*** End Patch\n";
    let args = serde_json::json!({ "patch": multi_patch }).to_string();
    let call = ApplyPatchTool.prepare(&args, &ctx2).await.unwrap();
    fs::write(&fb, "user rewrote b\nother line\n").unwrap();
    let out2 = complete(call, &ctx2).await;
    assert!(out2.is_error);
    assert_eq!(fs::read_to_string(&fa).unwrap(), "a1\n");
    assert_eq!(
        fs::read_to_string(&fb).unwrap(),
        "user rewrote b\nother line\n"
    );
}

#[tokio::test]
async fn apply_patch_preserves_line_endings_and_rejects_move_overwrite_and_prefix_collision() {
    // 1. 审批期间用户新建 Move 目标文件：不得覆盖用户目标也不得删除源文件
    let ws_move = tempdir().unwrap();
    let src = ws_move.path().join("src.txt");
    let dst = ws_move.path().join("dst.txt");
    fs::write(&src, "from-src\n").unwrap();
    let cancel = CancellationToken::new();
    let ctx_move = context(ws_move.path(), SandboxMode::WorkspaceWrite, &cancel);
    let move_patch = "*** Begin Patch\n*** Update File: src.txt\n*** Move to: dst.txt\n@@\n-from-src\n+moved\n*** End Patch\n";
    let args = serde_json::json!({ "patch": move_patch }).to_string();
    let call = ApplyPatchTool.prepare(&args, &ctx_move).await.unwrap();
    fs::write(&dst, "user created destination\n").unwrap();
    let move_res = complete(call, &ctx_move).await;
    assert!(move_res.is_error);
    assert_eq!(fs::read_to_string(&src).unwrap(), "from-src\n");
    assert_eq!(
        fs::read_to_string(&dst).unwrap(),
        "user created destination\n"
    );

    // 2. 同批新增普通文件 report 与嵌套路径 report/note.txt：预检直接拒绝且不触发审批、不写首个文件
    let ws_prefix = tempdir().unwrap();
    let cancel = CancellationToken::new();
    let ctx_prefix = context(ws_prefix.path(), SandboxMode::WorkspaceWrite, &cancel);
    let prefix_patch = "*** Begin Patch\n*** Add File: report\n+root file\n*** Add File: report/note.txt\n+nested\n*** End Patch\n";
    let prefix_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": prefix_patch }).to_string(),
        &ctx_prefix,
    )
    .await;
    assert!(prefix_res.is_error);
    assert!(!ws_prefix.path().join("report").exists());

    // 3. CRLF 与无末尾换行文件仅修改目标行，保留未触碰行的换行符与无尾换行属性
    let ws_eol = tempdir().unwrap();
    let crlf_file = ws_eol.path().join("crlf.txt");
    let no_nl_file = ws_eol.path().join("no_nl.txt");
    fs::write(&crlf_file, b"first\r\nkeep\r\n").unwrap();
    fs::write(&no_nl_file, b"first\nkeep").unwrap();
    let cancel = CancellationToken::new();
    let ctx_eol = context(ws_eol.path(), SandboxMode::WorkspaceWrite, &cancel);
    let eol_patch = "*** Begin Patch\n*** Update File: crlf.txt\n@@\n-first\n+updated\n*** Update File: no_nl.txt\n@@\n-first\n+updated\n*** End Patch\n";
    let eol_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": eol_patch }).to_string(),
        &ctx_eol,
    )
    .await;
    assert!(!eol_res.is_error);
    assert_eq!(fs::read(&crlf_file).unwrap(), b"updated\r\nkeep\r\n");
    assert_eq!(fs::read(&no_nl_file).unwrap(), b"updated\nkeep");

    // 4. 混合 \r\n 与 \n 的同一文件更新：未触碰上下文行保留各自原始换行符，无尾换行文件追加行时自动补齐中间换行
    let mixed_file = ws_eol.path().join("mixed_eol.txt");
    fs::write(&mixed_file, b"head\r\nctx_lf\nold_crlf\r\ntail_lf\n").unwrap();
    let mixed_patch = "*** Begin Patch\n*** Update File: mixed_eol.txt\n@@\n ctx_lf\n-old_crlf\n+new_crlf\n tail_lf\n*** Update File: no_nl.txt\n@@\n keep\n+appended\n*** End Patch\n";
    let mixed_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": mixed_patch }).to_string(),
        &ctx_eol,
    )
    .await;
    assert!(!mixed_res.is_error);
    assert_eq!(
        fs::read(&mixed_file).unwrap(),
        b"head\r\nctx_lf\nnew_crlf\r\ntail_lf\n"
    );
    assert_eq!(fs::read(&no_nl_file).unwrap(), b"updated\nkeep\nappended");
}

#[tokio::test]
async fn apply_patch_supports_move_overwrite_onto_unchanged_file_and_checks_commit_order_hierarchy()
{
    let ws = tempdir().unwrap();
    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);

    // 1. V4A Move to 允许覆盖未并发变动的既有普通文件，并原子删除源文件；目标为目录则预检拒绝
    fs::write(ws.path().join("from.txt"), "v1\n").unwrap();
    fs::write(ws.path().join("onto.txt"), "stale\n").unwrap();
    fs::create_dir(ws.path().join("dir_dest")).unwrap();

    let onto_dir_patch = "*** Begin Patch\n*** Update File: from.txt\n*** Move to: dir_dest\n@@\n-v1\n+v2\n*** End Patch\n";
    let dir_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": onto_dir_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(dir_res.is_error);
    assert_eq!(
        fs::read_to_string(ws.path().join("from.txt")).unwrap(),
        "v1\n"
    );

    let overwrite_patch = "*** Begin Patch\n*** Update File: from.txt\n*** Move to: onto.txt\n@@\n-v1\n+v2\n*** End Patch\n";
    let ok_move = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": overwrite_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(!ok_move.is_error);
    assert!(!ws.path().join("from.txt").exists());
    assert_eq!(
        fs::read_to_string(ws.path().join("onto.txt")).unwrap(),
        "v2\n"
    );

    // 2. Add first + Move source -> source/note：因提交期先写 dest 后删 src，预检必须拦截且严禁半截写出 first
    fs::write(ws.path().join("source"), "body\n").unwrap();
    let bad_order_patch = "*** Begin Patch\n*** Add File: first\n+canary\n*** Update File: source\n*** Move to: source/note.txt\n@@\n-body\n+moved\n*** End Patch\n";
    let bad_order_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": bad_order_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(bad_order_res.is_error);
    assert!(!ws.path().join("first").exists());
    assert_eq!(
        fs::read_to_string(ws.path().join("source")).unwrap(),
        "body\n"
    );

    // 3. Delete source + Add/Move 到 source/...：顺序上先删普通文件再建子目录文件，跨平台预检与提交均合法成功
    let delete_then_add = "*** Begin Patch\n*** Delete File: source\n*** Add File: source/note.txt\n+nested ok\n*** End Patch\n";
    let ok_replace = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": delete_then_add }).to_string(),
        &ctx,
    )
    .await;
    assert!(!ok_replace.is_error);
    assert_eq!(
        fs::read_to_string(ws.path().join("source").join("note.txt")).unwrap(),
        "nested ok\n"
    );

    fs::write(ws.path().join("flat_src"), "flat\n").unwrap();
    fs::write(ws.path().join("mover.txt"), "payload\n").unwrap();
    let delete_then_move = "*** Begin Patch\n*** Delete File: flat_src\n*** Update File: mover.txt\n*** Move to: flat_src/sub/moved.txt\n@@\n-payload\n+relocated\n*** End Patch\n";
    let args = serde_json::json!({"patch":delete_then_move}).to_string();
    let ok_del_move = run(&ApplyPatchTool, &args, &ctx).await;
    assert!(
        !ok_del_move.is_error,
        "delete + move into nested: {}",
        ok_del_move.text
    );
    assert!(!ws.path().join("mover.txt").exists());
    assert_eq!(
        fs::read_to_string(ws.path().join("flat_src").join("sub").join("moved.txt")).unwrap(),
        "relocated\n"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn apply_patch_windows_unicode_case_dedup_matches_real_ntfs_positive_and_negative_pairs() {
    let ws = tempdir().unwrap();
    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);

    // 正例：真实 NTFS 同文件的非 ASCII 双射大小写对（École/école、ΟΣ/οσ）必须在预检判重拦截，零半截落盘
    for (a, b) in [("École.txt", "école.txt"), ("ΟΣ.txt", "οσ.txt")] {
        let patch = format!(
            "*** Begin Patch\n*** Add File: canary.txt\n+no-leak\n*** Add File: {a}\n+one\n*** Add File: {b}\n+two\n*** End Patch\n"
        );
        let res = run(
            &ApplyPatchTool,
            &serde_json::json!({ "patch": patch }).to_string(),
            &ctx,
        )
        .await;
        assert!(res.is_error, "expected duplicate rejection for {a} vs {b}");
        assert!(!ws.path().join("canary.txt").exists());
    }

    // 反例：Rust/Unicode 新版大小写表折叠但真实 Windows NTFS 独立并存的文件名对（İ vs i\u{307}、K vs K、ΟΣ vs ος、格鲁吉亚 Ა vs ა、切罗基 Ꭰ vs ꭰ）必须成功落盘
    let distinct_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: \u{0130}.txt\n+dotted-upper\n",
        "*** Add File: i\u{0307}.txt\n+decomposed-lower\n",
        "*** Add File: K.txt\n+ascii-k\n",
        "*** Add File: \u{212a}.txt\n+kelvin-k\n",
        "*** Add File: \u{039f}\u{03a3}.txt\n+greek-upper\n",
        "*** Add File: \u{03bf}\u{03c2}.txt\n+greek-final-sigma\n",
        "*** Add File: \u{1c90}.txt\n+georgian-mtavruli\n",
        "*** Add File: \u{10d0}.txt\n+georgian-mkhedruli\n",
        "*** Add File: \u{13a0}.txt\n+cherokee-upper\n",
        "*** Add File: \u{ab70}.txt\n+cherokee-lower\n",
        "*** End Patch\n"
    );
    let ok = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": distinct_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(
        !ok.is_error,
        "distinct NTFS files must succeed: {}",
        ok.text
    );
    for (name, expected) in [
        ("\u{0130}.txt", "dotted-upper\n"),
        ("i\u{0307}.txt", "decomposed-lower\n"),
        ("K.txt", "ascii-k\n"),
        ("\u{212a}.txt", "kelvin-k\n"),
        ("\u{039f}\u{03a3}.txt", "greek-upper\n"),
        ("\u{03bf}\u{03c2}.txt", "greek-final-sigma\n"),
        ("\u{1c90}.txt", "georgian-mtavruli\n"),
        ("\u{10d0}.txt", "georgian-mkhedruli\n"),
        ("\u{13a0}.txt", "cherokee-upper\n"),
        ("\u{ab70}.txt", "cherokee-lower\n"),
    ] {
        assert_eq!(fs::read_to_string(ws.path().join(name)).unwrap(), expected);
    }
}

#[tokio::test]
async fn apply_patch_handles_cross_hunk_no_eol_and_end_of_file_context_vs_anchor() {
    let ws = tempdir().unwrap();
    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::WorkspaceWrite, &cancel);

    // 1. 跨 hunk 更新无尾换行文件（hunk1 -a/+A 紧接 hunk2 仅 +tail，含 LF 与 CRLF 首行）：必须输出有效行分隔而非拼接 Atail
    let cross_lf = ws.path().join("cross_no_nl.txt");
    let cross_crlf = ws.path().join("cross_crlf_no_nl.txt");
    fs::write(&cross_lf, b"a").unwrap();
    fs::write(&cross_crlf, b"header\r\na").unwrap();
    let cross_patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: cross_no_nl.txt\n@@\n-a\n+A\n@@\n+tail\n",
        "*** Update File: cross_crlf_no_nl.txt\n@@\n-a\n+A\n@@\n+tail\n",
        "*** End Patch\n"
    );
    let cross_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": cross_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(
        !cross_res.is_error,
        "cross-hunk no-EOL failed: {}",
        cross_res.text
    );
    assert_eq!(fs::read(&cross_lf).unwrap(), b"A\ntail");
    assert_eq!(fs::read(&cross_crlf).unwrap(), b"header\r\nA\r\ntail");

    // 2. 带空格上下文前缀的 " *** End of File" 作为字面行匹配，无前缀 "*** End of File" 严格锚定文件末尾
    let eof_file = ws.path().join("literal_eof_line.txt");
    fs::write(&eof_file, b"item\n*** End of File\nitem\n").unwrap();
    let ctx_patch = "*** Begin Patch\n*** Update File: literal_eof_line.txt\n@@\n *** End of File\n-item\n+tail_via_ctx\n*** End Patch\n";
    let ctx_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": ctx_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(
        !ctx_res.is_error,
        "context End of File failed: {}",
        ctx_res.text
    );
    assert_eq!(
        fs::read_to_string(&eof_file).unwrap(),
        "item\n*** End of File\ntail_via_ctx\n"
    );

    fs::write(&eof_file, b"item\nmiddle\nitem\n").unwrap();
    let anchor_patch = "*** Begin Patch\n*** Update File: literal_eof_line.txt\n@@\n-item\n+tail_via_anchor\n*** End of File\n*** End Patch\n";
    let anchor_res = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": anchor_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(
        !anchor_res.is_error,
        "EOF anchor failed: {}",
        anchor_res.text
    );
    assert_eq!(
        fs::read_to_string(&eof_file).unwrap(),
        "item\nmiddle\ntail_via_anchor\n"
    );

    // 若末尾并不匹配而仅中间有 item，带 "*** End of File" 锚点的 hunk 必须拒绝误改前文
    fs::write(&eof_file, b"item\nnot_matching_eof\n").unwrap();
    let mismatch_anchor = run(
        &ApplyPatchTool,
        &serde_json::json!({ "patch": anchor_patch }).to_string(),
        &ctx,
    )
    .await;
    assert!(mismatch_anchor.is_error);
    assert_eq!(
        fs::read_to_string(&eof_file).unwrap(),
        "item\nnot_matching_eof\n"
    );
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn changed_symlink_invalidates_both_direct_and_batch_writes_even_under_full_access() {
    #[cfg(unix)]
    use std::os::unix::fs::symlink as symlink_dir;
    #[cfg(windows)]
    use std::os::windows::fs::symlink_dir;

    let ws = tempdir().unwrap();
    let first = ws.path().join("first");
    let second = ws.path().join("second");
    let link = ws.path().join("link");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    symlink_dir(&first, &link).unwrap();
    let cancel = CancellationToken::new();
    let ctx = context(ws.path(), SandboxMode::FullAccess, &cancel);
    let write = WriteFileTool
        .prepare(r#"{"path":"link/main","content":"new"}"#, &ctx)
        .await
        .unwrap();
    let args = serde_json::json!({"patch":"*** Begin Patch\n*** Add File: canary\n+canary\n*** Add File: link/main\n+new\n*** End Patch\n"}).to_string();
    let patch = ApplyPatchTool.prepare(&args, &ctx).await.unwrap();
    #[cfg(unix)]
    fs::remove_file(&link).unwrap();
    #[cfg(windows)]
    fs::remove_dir(&link).unwrap();
    symlink_dir(&second, &link).unwrap();
    assert!(complete(write, &ctx).await.is_error);
    assert!(complete(patch, &ctx).await.is_error);
    assert!(!ws.path().join("canary").exists());
    assert!(!first.join("main").exists());
    assert!(!second.join("main").exists());
}
