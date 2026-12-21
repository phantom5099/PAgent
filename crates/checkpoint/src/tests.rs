use std::fs;

use session::{
    CreateSessionInput, PermissionMode, SessionId, SessionLocator, SessionStore, TurnId,
    WorkspacePath,
};
use tempfile::tempdir;

use crate::store::CheckpointStore;

#[tokio::test]
async fn shadow_git_checkpoint_creates_diffs_and_restores_without_touching_user_git() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let target = ws.path().join("hello.txt");
    fs::write(&target, "v1\n").unwrap();

    // 模拟用户工作区自身的 .git 目录，恢复检查点绝不能将其删除
    let user_git_marker = ws.path().join(".git").join("HEAD");
    fs::create_dir_all(ws.path().join(".git")).unwrap();
    fs::write(&user_git_marker, "ref: refs/heads/main\n").unwrap();

    let sessions = SessionStore::new(data.path());
    let locator = SessionLocator::root(
        WorkspacePath::parse(&ws.path().to_string_lossy()).unwrap(),
        SessionId::parse("sess-ckpt-1").unwrap(),
    );
    let store = CheckpointStore::new(sessions);
    let turn1 = TurnId::parse(1).unwrap();
    let turn2 = TurnId::parse(2).unwrap();

    // 起止无工作区变动（含中途改完又改回原内容）不得落盘检查点
    let baseline = store.begin_turn(&locator, turn1).await.unwrap().unwrap();
    fs::write(&target, "temporary\n").unwrap();
    fs::write(&target, "v1\n").unwrap();
    assert!(!baseline.finish().await.unwrap());
    assert_eq!(store.list_checkpoints(&locator).await.unwrap().len(), 0);

    // 真实变更后 finish 经 git diff 检出差异并记录回合前基线
    let baseline = store.begin_turn(&locator, turn1).await.unwrap().unwrap();
    fs::write(&target, "v2\n").unwrap();
    let extra = ws.path().join("added.txt");
    fs::write(&extra, "new file\n").unwrap();
    assert!(baseline.finish().await.unwrap());

    let list = store.list_checkpoints(&locator).await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list.first().map(|e| e.turn_id), Some(turn1));

    let diff = store.diff_checkpoint(&locator, turn1).await.unwrap();
    assert!(diff.diff.contains("-v1"));
    assert!(diff.diff.contains("+v2"));
    assert!(diff.untracked_files.iter().any(|p| p == "added.txt"));

    // 后续无变动回合仍不记录检查点
    let baseline = store.begin_turn(&locator, turn2).await.unwrap().unwrap();
    assert!(!baseline.finish().await.unwrap());
    assert_eq!(store.list_checkpoints(&locator).await.unwrap().len(), 1);

    // restore 恢复工作区并保留全部历史锚点标签（单调回合号永不碰撞，仅在整会话删除时一并回收仓库）
    let restored = store.restore_checkpoint(&locator, turn1).await.unwrap();
    assert_eq!(restored.turn_id, turn1);
    assert_eq!(fs::read_to_string(&target).unwrap(), "v1\n");
    assert!(!extra.exists());
    assert!(user_git_marker.exists());
    assert_eq!(store.list_checkpoints(&locator).await.unwrap().len(), 1);

    // 空工作区无变动不记录，新增文件后记录空树基线并可完整恢复与清理
    let empty_ws = tempdir().unwrap();
    let empty_loc = SessionLocator::root(
        WorkspacePath::parse(&empty_ws.path().to_string_lossy()).unwrap(),
        SessionId::parse("sess-ckpt-empty").unwrap(),
    );
    let baseline = store.begin_turn(&empty_loc, turn1).await.unwrap().unwrap();
    assert!(!baseline.finish().await.unwrap());
    assert_eq!(store.list_checkpoints(&empty_loc).await.unwrap().len(), 0);

    let baseline = store.begin_turn(&empty_loc, turn1).await.unwrap().unwrap();
    let created = empty_ws.path().join("created_later.txt");
    fs::write(&created, "temp").unwrap();
    assert!(baseline.finish().await.unwrap());
    store.restore_checkpoint(&empty_loc, turn1).await.unwrap();
    assert!(!created.exists());
    // 回合号严格单调递增，恢复历史基线后旧标签继续保留可列举与可预览，仅在整会话删除时一并清理仓库
    assert_eq!(store.list_checkpoints(&empty_loc).await.unwrap().len(), 1);
    store.remove_session_repo(&empty_loc).await.unwrap();
    assert_eq!(store.list_checkpoints(&empty_loc).await.unwrap().len(), 0);
    store.remove_session_repo(&locator).await.unwrap();
    assert_eq!(store.list_checkpoints(&locator).await.unwrap().len(), 0);
    // 幂等清理不存在仓库
    store.remove_session_repo(&locator).await.unwrap();
}

#[tokio::test]
async fn nested_and_overlapping_data_dir_are_protected_across_snapshot_diff_and_restore() {
    // 场景 1：PAGENT_HOME 嵌套在工作区 .pagent 内，且项目 .gitignore 显式反向保留 !.pagent（如存放项目技能）
    let ws = tempdir().unwrap();
    let nested_data = ws.path().join(".pagent");
    let target = ws.path().join("app.txt");
    fs::write(&target, "orig\n").unwrap();
    fs::write(
        ws.path().join(".gitignore"),
        "ignored.log\n!.pagent\n!.pagent/**\n",
    )
    .unwrap();
    let ignored_file = ws.path().join("ignored.log");
    fs::write(&ignored_file, "user-ignored\n").unwrap();

    let sessions = SessionStore::new(&nested_data);
    let cwd = WorkspacePath::parse(&ws.path().to_string_lossy()).unwrap();
    let (locator, _) = sessions
        .create_session(
            CreateSessionInput {
                cwd: cwd.clone(),
                title: "Nested".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            session::SessionInteraction::Interactive,
        )
        .unwrap();
    let store = CheckpointStore::new(sessions.clone());
    let turn1 = TurnId::parse(1).unwrap();

    // 仅数据目录内部文件（转录/锁）或用户 .gitignore 忽略文件增长均不得触发快照
    let baseline = store.begin_turn(&locator, turn1).await.unwrap().unwrap();
    let transcript_marker = nested_data.join("extra-transcript.jsonl");
    fs::write(&transcript_marker, "turn-log-1\n").unwrap();
    fs::write(&ignored_file, "user-ignored-v2\n").unwrap();
    assert!(!baseline.finish().await.unwrap());
    assert_eq!(store.list_checkpoints(&locator).await.unwrap().len(), 0);

    // 工作区真实变动触发快照，diff 不得包含嵌套数据目录，restore 后数据目录、新增日志与用户忽略文件均完好保留
    let baseline = store.begin_turn(&locator, turn1).await.unwrap().unwrap();
    fs::write(&target, "changed\n").unwrap();
    fs::write(&transcript_marker, "turn-log-2\n").unwrap();
    let added = ws.path().join("temp.txt");
    fs::write(&added, "untracked\n").unwrap();
    assert!(baseline.finish().await.unwrap());

    let diff = store.diff_checkpoint(&locator, turn1).await.unwrap();
    assert!(!diff.untracked_files.iter().any(|p| p.contains(".pagent")));
    assert!(!diff.diff.contains(".pagent"));

    store.restore_checkpoint(&locator, turn1).await.unwrap();
    assert_eq!(fs::read_to_string(&target).unwrap(), "orig\n");
    assert!(!added.exists());
    assert_eq!(
        fs::read_to_string(&transcript_marker).unwrap(),
        "turn-log-2\n"
    );
    assert_eq!(
        fs::read_to_string(&ignored_file).unwrap(),
        "user-ignored-v2\n"
    );
    assert!(sessions.load_session(&locator).is_ok());

    // 场景 2：PAGENT_HOME 与工作区重合或包裹工作区时跳过快照，绝不破坏数据目录
    let overlap_dir = tempdir().unwrap();
    let overlap_sessions = SessionStore::new(overlap_dir.path());
    let overlap_cwd = WorkspacePath::parse(&overlap_dir.path().to_string_lossy()).unwrap();
    let overlap_loc = SessionLocator::root(overlap_cwd, SessionId::parse("sess-overlap").unwrap());
    let overlap_store = CheckpointStore::new(overlap_sessions);
    assert!(
        overlap_store
            .begin_turn(&overlap_loc, turn1)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        overlap_store
            .list_checkpoints(&overlap_loc)
            .await
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn diff_checkpoint_preserves_leading_spaces_and_unicode_untracked_filenames() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let sessions = SessionStore::new(data.path());
    let locator = SessionLocator::root(
        WorkspacePath::parse(&ws.path().to_string_lossy()).unwrap(),
        SessionId::parse("sess-ckpt-names").unwrap(),
    );
    let store = CheckpointStore::new(sessions);
    let turn1 = TurnId::FIRST;

    let baseline = store.begin_turn(&locator, turn1).await.unwrap().unwrap();
    fs::write(ws.path().join(" plain.txt"), "leading space\n").unwrap();
    fs::write(ws.path().join("plain.txt"), "no space\n").unwrap();
    fs::write(ws.path().join("笔记.txt"), "unicode\n").unwrap();
    assert!(baseline.finish().await.unwrap());

    let diff = store.diff_checkpoint(&locator, turn1).await.unwrap();
    let mut got = diff.untracked_files;
    got.sort();
    assert_eq!(
        got,
        vec![
            " plain.txt".to_owned(),
            "plain.txt".to_owned(),
            "笔记.txt".to_owned()
        ]
    );
}

#[tokio::test]
async fn cancelled_initial_begin_turn_cleans_staging_dir_and_allows_clean_retry() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let sessions = SessionStore::new(data.path());
    let cwd = WorkspacePath::parse(&ws.path().to_string_lossy()).unwrap();
    let sid = SessionId::parse("sess-ckpt-cancel").unwrap();
    let locator = SessionLocator::root(cwd.clone(), sid.clone());
    let store = CheckpointStore::new(sessions.clone());
    let checkpoints_dir = sessions.project_root_dir(&cwd).join("checkpoints");
    let formal_repo = checkpoints_dir.join(format!("{}.git", sid.as_str()));

    let list_staging = |dir: &std::path::Path| -> std::io::Result<Vec<String>> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        let mut names = Vec::new();
        for entry in entries {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if name.starts_with(".staging-") {
                names.push(name);
            }
        }
        Ok(names)
    };

    // 负对照：必须实证观察到 .staging-* 出现后再中止任务，受托清理任务须彻底删除 .staging-* 且不得发布半成品正式仓库
    let store_bg = store.clone();
    let loc_bg = locator.clone();
    let handle = tokio::spawn(async move { store_bg.begin_turn(&loc_bg, TurnId::FIRST).await });
    let mut saw_staging = false;
    for _ in 0..5000 {
        if !list_staging(&checkpoints_dir).unwrap().is_empty() {
            saw_staging = true;
            handle.abort();
            break;
        }
        assert!(
            !handle.is_finished(),
            "begin_turn finished before .staging-* was observed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert!(saw_staging, "must observe .staging-* before aborting");
    let join_res = handle.await;
    assert!(join_res.unwrap_err().is_cancelled());

    let mut cleaned = false;
    for _ in 0..500 {
        if list_staging(&checkpoints_dir).unwrap().is_empty() {
            cleaned = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        cleaned,
        "cancelled checkpoint init must clean up .staging-* directories: {:?}",
        list_staging(&checkpoints_dir).unwrap()
    );
    assert!(
        !formal_repo.exists(),
        "cancelled init must not publish formal checkpoint repo"
    );

    // 正对照：随后正常开场并落盘检查点，完整成功且无任何 .staging-* 残留
    let baseline = store
        .begin_turn(&locator, TurnId::FIRST)
        .await
        .unwrap()
        .unwrap();
    fs::write(ws.path().join("ok.txt"), "hello\n").unwrap();
    assert!(baseline.finish().await.unwrap());
    assert_eq!(
        list_staging(&checkpoints_dir).unwrap(),
        Vec::<String>::new()
    );
    assert!(formal_repo.exists());
    assert_eq!(store.list_checkpoints(&locator).await.unwrap().len(), 1);
}

#[test]
fn cancelled_initial_begin_turn_followed_by_runtime_shutdown_leaves_no_staging_dir() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let sessions = SessionStore::new(data.path());
    let cwd = WorkspacePath::parse(&ws.path().to_string_lossy()).unwrap();
    let sid = SessionId::parse("sess-ckpt-shutdown").unwrap();
    let locator = SessionLocator::root(cwd.clone(), sid.clone());
    let checkpoints_dir = sessions.project_root_dir(&cwd).join("checkpoints");
    let formal_repo = checkpoints_dir.join(format!("{}.git", sid.as_str()));

    let list_staging = |dir: &std::path::Path| -> std::io::Result<Vec<String>> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        let mut names = Vec::new();
        for entry in entries {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if name.starts_with(".staging-") {
                names.push(name);
            }
        }
        Ok(names)
    };

    // 第一个 Runtime：观察到 .staging-* 后立即取消调用方任务并直接 drop 整个 Runtime（模拟正常 SDK 关停）
    {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let store = CheckpointStore::new(sessions.clone());
        let loc_bg = locator.clone();
        rt.block_on(async {
            let handle =
                tokio::spawn(async move { store.begin_turn(&loc_bg, TurnId::FIRST).await });
            let mut saw_staging = false;
            for _ in 0..5000 {
                if !list_staging(&checkpoints_dir).unwrap().is_empty() {
                    saw_staging = true;
                    handle.abort();
                    break;
                }
                assert!(
                    !handle.is_finished(),
                    "begin_turn finished before .staging-* was observed"
                );
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert!(saw_staging, "must observe .staging-* before aborting");
            assert!(handle.await.unwrap_err().is_cancelled());
        });
        drop(rt);
    }

    // 关停返回后磁盘上必须零 .staging-* 残留且未发布半成品仓库
    assert_eq!(
        list_staging(&checkpoints_dir).unwrap(),
        Vec::<String>::new()
    );
    assert!(!formal_repo.exists());

    // 第二个 Runtime：重新打开同会话，快照、diff、restore 全链路正常且无旧 .staging-* 并存
    let rt2 = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt2.block_on(async {
        let store = CheckpointStore::new(sessions);
        let file = ws.path().join("tracked.txt");
        fs::write(&file, "v1\n").unwrap();
        let baseline = store
            .begin_turn(&locator, TurnId::FIRST)
            .await
            .unwrap()
            .unwrap();
        fs::write(&file, "v2\n").unwrap();
        assert!(baseline.finish().await.unwrap());
        assert_eq!(
            list_staging(&checkpoints_dir).unwrap(),
            Vec::<String>::new()
        );
        let diff = store
            .diff_checkpoint(&locator, TurnId::FIRST)
            .await
            .unwrap();
        assert!(diff.diff.contains("-v1"));
        store
            .restore_checkpoint(&locator, TurnId::FIRST)
            .await
            .unwrap();
        assert_eq!(fs::read_to_string(&file).unwrap(), "v1\n");
        assert_eq!(
            list_staging(&checkpoints_dir).unwrap(),
            Vec::<String>::new()
        );
    });
}
