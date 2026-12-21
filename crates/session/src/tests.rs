use tempfile::tempdir;

use crate::{
    assets::{IncomingMedia, sniff_mime_type},
    error::SessionError,
    ids::{AgentPath, AssetId, SessionId, TurnId, WorkspacePath, normalize_workspace_str_for},
    paths::encode_workspace_key_str,
    record::{PermissionMode, StoredPart, TranscriptRecord, UserSource},
    store::{CreateSessionInput, SessionStore},
    view::UiTurnItemView,
};

const MINIMAL_PNG: &[u8] = &[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x01];

#[test]
fn sealed_newtypes_reject_invalid_and_windows_reserved_inputs() {
    assert!(SessionId::parse("../escape").is_err());
    assert!(SessionId::parse("").is_err());
    assert!(SessionId::parse("CON").is_err());
    assert!(SessionId::parse("nul").is_err());
    assert!(SessionId::parse("Com1").is_err());
    assert!(SessionId::parse("lpt9").is_err());
    assert!(SessionId::parse("CON1").is_ok());
    assert!(TurnId::parse(0).is_err());
    assert!(AssetId::parse("not-a-sha256").is_err());
    assert!(WorkspacePath::parse("   ").is_err());
    assert!(WorkspacePath::parse("a\0b").is_err());

    // Unix 字面反斜杠与路径分隔符必须对应不同的会话存储目录。
    let unix_backslash = normalize_workspace_str_for("/tmp/foo\\bar/", false);
    let unix_slash = normalize_workspace_str_for("/tmp/foo/bar/", false);
    assert_eq!(unix_backslash, "/tmp/foo\\bar");
    assert_eq!(unix_slash, "/tmp/foo/bar");
    assert_eq!(
        normalize_workspace_str_for("/tmp/trailing\\", false),
        "/tmp/trailing\\"
    );
    assert_eq!(normalize_workspace_str_for("///", false), "/");
    assert_eq!(normalize_workspace_str_for("/:/", false), "/:/");
    assert_eq!(normalize_workspace_str_for("x:/", false), "x:/");
    assert_ne!(
        encode_workspace_key_str(&unix_backslash, false),
        encode_workspace_key_str(&unix_slash, false)
    );
    assert_eq!(
        encode_workspace_key_str(
            &normalize_workspace_str_for("/home/alice/project/", false),
            false
        ),
        encode_workspace_key_str("/home/alice/project", false)
    );

    assert_eq!(
        normalize_workspace_str_for("C:\\repo\\demo\\", true),
        "C:/repo/demo"
    );
    assert_eq!(normalize_workspace_str_for("C:\\", true), "C:/");
}

#[test]
fn sidecar_writer_lock_blocks_second_writer_and_delete_while_allowing_concurrent_reads() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/demo").unwrap();

    let (locator, _) = store
        .create_session(
            CreateSessionInput {
                cwd: cwd.clone(),
                title: "Lock test".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            crate::SessionInteraction::Interactive,
        )
        .unwrap();

    let mut writer = store.open_writer(&locator).unwrap();
    let conflict = store.open_writer(&locator).unwrap_err();
    assert!(matches!(conflict, SessionError::WriterLocked { .. }));
    let delete_conflict = store.delete_session_tree(&locator).result.unwrap_err();
    assert!(matches!(delete_conflict, SessionError::WriterLocked { .. }));

    writer
        .append(&TranscriptRecord::User {
            turn_id: TurnId::FIRST,
            content: vec![StoredPart::Text {
                text: "hello".to_owned(),
            }],
            source: UserSource::User,
        })
        .unwrap();

    // 持写锁期间，Windows 与 Unix 均必须允许并发只读与分叉
    let listed = store.reader().list(&cwd).unwrap();
    assert_eq!(listed.len(), 1);
    let loaded = store.load_session(&locator).unwrap();
    assert_eq!(loaded.records.len(), 2);
    assert!(loaded.fingerprint.byte_len > 0);
    let forked = store
        .fork_session(&locator, None, loaded.meta.permission_mode)
        .unwrap();
    assert_eq!(forked.records.len(), 2);

    // 释放写句柄后可立即再次独占打开（对应 Idle 释放锁语义）
    drop(writer);
    let _reopened = store.open_writer(&locator).unwrap();
}

#[test]
fn rollback_hides_subsequent_turns_and_fork_copies_only_visible_prefix() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/demo").unwrap();

    let (locator, _) = store
        .create_session(
            CreateSessionInput {
                cwd,
                title: "Fork test".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::Workspace,
            },
            crate::SessionInteraction::Interactive,
        )
        .unwrap();

    let t1 = TurnId::FIRST;
    let t2 = t1.next();
    let t3 = t2.next();

    {
        let mut w = store.open_writer(&locator).unwrap();
        for (tid, msg) in [(t1, "turn-1"), (t2, "turn-2"), (t3, "turn-3")] {
            w.append_batch(&[
                TranscriptRecord::User {
                    turn_id: tid,
                    content: vec![StoredPart::Text {
                        text: msg.to_owned(),
                    }],
                    source: UserSource::User,
                },
                TranscriptRecord::AdditionalContext {
                    turn_id: tid,
                    text: format!("context-{msg}"),
                },
            ])
            .unwrap();
            w.append(&TranscriptRecord::Assistant {
                turn_id: tid,
                content: format!("reply-{msg}"),
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
            .unwrap();
        }
    }

    // 合法的末行缺少换行符。取得写柄和空批次均不得提前修改它。
    let path = crate::paths::session_file_path(dir.path(), &locator);
    let mut original = std::fs::read(&path).unwrap();
    assert_eq!(original.pop(), Some(b'\n'));
    std::fs::write(&path, &original).unwrap();
    let mut opened = store.open_turn_writer(&locator).unwrap();
    opened.writer.append_batch(&[]).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), original);
    let rollback = TranscriptRecord::Rollback {
        through_turn_id: t3,
        reason: "undo t3".to_owned(),
    };
    opened.writer.append(&rollback).unwrap();
    drop(opened.writer);
    let store = SessionStore::new(dir.path());
    opened.session.records.push(rollback);
    assert_eq!(
        store.load_session(&locator).unwrap().records,
        opened.session.records
    );

    let ui_turns = store.reader().read_ui_turns(&locator).unwrap();
    assert_eq!(ui_turns.len(), 2);
    assert_eq!(ui_turns[0].turn_id, t1);
    assert_eq!(ui_turns[1].turn_id, t2);
    assert_eq!(ui_turns[0].items.len(), 2);
    assert!(matches!(
        ui_turns[0].items[0],
        UiTurnItemView::UserMessage { .. }
    ));

    let forked = store
        .fork_session(&locator, Some(t1), PermissionMode::Workspace)
        .unwrap();
    let forked_turns = store.reader().read_ui_turns(&forked.locator).unwrap();
    assert_eq!(forked_turns.len(), 1);
    assert_eq!(forked_turns[0].turn_id, t1);
    let opened = store.open_turn_writer(&forked.locator).unwrap();
    assert!(opened.session.meta.is_first_local_turn(opened.next_turn_id));
    assert!(!opened.session.meta.is_first_local_turn(t1));
    assert_eq!(opened.next_turn_id, t2);
    let extras = opened
        .session
        .records
        .iter()
        .filter(|r| matches!(r, TranscriptRecord::AdditionalContext { .. }))
        .collect::<Vec<_>>();
    assert!(
        matches!(extras.as_slice(), [TranscriptRecord::AdditionalContext { text, .. }] if text == "context-turn-1")
    );
}

#[test]
fn asset_materialization_deduplicates_by_sha256_and_rejects_unknown_magic_and_utf16_bom() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/assets").unwrap();

    assert_eq!(sniff_mime_type(MINIMAL_PNG), Some(("image/png", "png")));
    assert_eq!(sniff_mime_type(b"plain text"), None);
    assert_eq!(sniff_mime_type(&[0xFF, 0xFE, b'a', 0x00]), None);
    assert_eq!(
        sniff_mime_type(&[0xFF, 0xFB, 0x90, 0x00]),
        Some(("audio/mpeg", "mp3"))
    );

    let bad = store
        .materialize_media(
            &cwd,
            &IncomingMedia {
                bytes: b"not an image".to_vec(),
                filename: Some("fake.png".to_owned()),
            },
        )
        .unwrap_err();
    assert!(matches!(bad, SessionError::UnsupportedMedia { .. }));

    let p1 = store
        .materialize_media(
            &cwd,
            &IncomingMedia {
                bytes: MINIMAL_PNG.to_vec(),
                filename: Some("a.png".to_owned()),
            },
        )
        .unwrap();
    let p2 = store
        .materialize_media(
            &cwd,
            &IncomingMedia {
                bytes: MINIMAL_PNG.to_vec(),
                filename: Some("b.png".to_owned()),
            },
        )
        .unwrap();
    assert_eq!(p1.asset, p2.asset);

    let loaded = store.reader().read_asset(&cwd, &p1.asset).unwrap();
    assert_eq!(loaded.mime_type, "image/png");
    assert_eq!(loaded.bytes, MINIMAL_PNG);
}

#[test]
fn session_tree_requires_direct_parents_and_reports_only_deleted_members() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/list").unwrap();

    let (loc, mut meta) = store
        .create_session(
            CreateSessionInput {
                cwd: cwd.clone(),
                title: "Hello\nWorld".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            crate::SessionInteraction::Interactive,
        )
        .unwrap();

    let list = store.reader().list(&cwd).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].title, "Hello World");

    // 不能从 review/check 跳过直接父级 review，直接采用根权限。
    let child = AgentPath::parse("review/check").unwrap();
    assert!(matches!(
        store.ancestor_permission_modes(&loc, &child),
        Err(SessionError::Codec { .. })
    ));

    let missing_child = crate::SessionLocator::subagent(
        cwd.clone(),
        loc.session_id().clone(),
        SessionId::generate(),
    )
    .unwrap();
    let data = crate::paths::session_file_path(dir.path(), &missing_child);
    std::fs::create_dir_all(data.parent().unwrap()).unwrap();
    meta.session_id = missing_child.session_id().clone();
    std::fs::write(
        &data,
        serde_json::to_vec(&TranscriptRecord::SessionMeta(meta)).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        store.load_session(&missing_child),
        Err(SessionError::Codec { .. })
    ));
    std::fs::remove_file(data).unwrap();
    let orphan_lock = crate::paths::session_lock_path(dir.path(), &missing_child);
    std::fs::write(&orphan_lock, []).unwrap();
    let outcome = store.delete_session_tree(&missing_child);
    outcome.result.unwrap();
    assert_eq!(outcome.deleted, []);
    assert!(!orphan_lock.exists());
    std::fs::write(&orphan_lock, []).unwrap();
    let outcome = store.delete_session_tree(&loc);
    outcome.result.unwrap();
    assert_eq!(outcome.deleted, std::slice::from_ref(&loc));
    assert!(!orphan_lock.exists());
    let repeated = store.delete_session_tree(&loc);
    repeated.result.unwrap();
    assert_eq!(repeated.deleted, []);
    assert_eq!(store.reader().list(&cwd).unwrap(), Vec::new());
    assert!(matches!(
        store.reader().read_ui_turns(&loc),
        Err(SessionError::NotFound { .. })
    ));
}

#[test]
fn open_turn_writer_allocates_monotonic_turn_id_without_counting_rollback_bound() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/monotonic").unwrap();
    let (loc, _) = store
        .create_session(
            CreateSessionInput {
                cwd,
                title: "Monotonic".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            crate::SessionInteraction::Interactive,
        )
        .unwrap();

    let t1 = TurnId::FIRST;
    let t2 = t1.next();
    let t3 = t2.next();
    {
        let mut opened = store.open_turn_writer(&loc).unwrap();
        assert_eq!(opened.next_turn_id, t1);
        opened
            .writer
            .append(&TranscriptRecord::User {
                turn_id: t1,
                content: vec![StoredPart::Text {
                    text: "turn 1".to_owned(),
                }],
                source: UserSource::User,
            })
            .unwrap();
        // 回滚范围超过已有最大回合号时，不应凭空抬高已分配回合号
        opened
            .writer
            .append(&TranscriptRecord::Rollback {
                through_turn_id: t3,
                reason: "out-of-range rollback".to_owned(),
            })
            .unwrap();
    }
    {
        let mut opened = store.open_turn_writer(&loc).unwrap();
        assert_eq!(opened.next_turn_id, t2);
        opened
            .writer
            .append(&TranscriptRecord::User {
                turn_id: t2,
                content: vec![StoredPart::Text {
                    text: "turn 2".to_owned(),
                }],
                source: UserSource::User,
            })
            .unwrap();
        opened
            .writer
            .append(&TranscriptRecord::Rollback {
                through_turn_id: t1,
                reason: "rollback all".to_owned(),
            })
            .unwrap();
    }

    let opened = store.open_turn_writer(&loc).unwrap();
    assert_eq!(opened.next_turn_id, t3);
}

#[test]
fn resolve_effective_records_deduplicates_live_summary_uuids_without_shadowing_post_rollback_summary()
 {
    let t1 = TurnId::FIRST;
    let t2 = t1.next();
    let records = vec![
        TranscriptRecord::User {
            turn_id: t1,
            content: vec![StoredPart::Text {
                text: "u1".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Summary {
            uuid: "sum-1".to_owned(),
            start_turn_id: t1,
            end_turn_id: t1,
            summary_text: "rolled back summary".to_owned(),
        },
        TranscriptRecord::Rollback {
            through_turn_id: t1,
            reason: "undo t1".to_owned(),
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "u2".to_owned(),
            }],
            source: UserSource::User,
        },
        // 回滚前的同 UUID 已被剔除，回滚后再次出现的 sum-1 必须保留，但其后的重复副本应被单点去重
        TranscriptRecord::Summary {
            uuid: "sum-1".to_owned(),
            start_turn_id: t2,
            end_turn_id: t2,
            summary_text: "fresh summary".to_owned(),
        },
        TranscriptRecord::Summary {
            uuid: "sum-1".to_owned(),
            start_turn_id: t2,
            end_turn_id: t2,
            summary_text: "duplicate copy".to_owned(),
        },
    ];

    let effective = crate::resolve_effective_records(records.clone());
    let summaries: Vec<&str> = effective
        .iter()
        .filter_map(|r| {
            if let TranscriptRecord::Summary { summary_text, .. } = r {
                Some(summary_text.as_str())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(summaries, vec!["fresh summary"]);

    let ui_turns = crate::view::fold_ui_turns(records);
    assert_eq!(ui_turns.len(), 1);
    assert_eq!(ui_turns[0].turn_id, t2);
    // UI 视图既保留原回合用户消息，也在 end_turn_id 挂载单份生效摘要
    assert_eq!(ui_turns[0].items.len(), 2);
}

#[cfg(windows)]
#[test]
fn windows_workspace_path_matches_disk_case_identity_while_preserving_display_spelling() {
    use std::collections::HashSet;

    let original = WorkspacePath::parse(r"C:\Users\Dev\MyProject").unwrap();
    let drive_lower = WorkspacePath::parse(r"c:\Users\Dev\MyProject").unwrap();
    let dir_upper = WorkspacePath::parse(r"C:\USERS\DEV\myproject").unwrap();
    let other = WorkspacePath::parse(r"C:\Users\Dev\OtherProject").unwrap();

    assert_eq!(original.as_str(), "C:/Users/Dev/MyProject");
    assert_eq!(original, drive_lower);
    assert_eq!(original, dir_upper);
    assert_ne!(original, other);

    let mut set = HashSet::new();
    set.insert(original);
    assert!(set.contains(&drive_lower));
    assert!(set.contains(&dir_upper));
    assert!(!set.contains(&other));
}

#[test]
fn delete_if_untouched_root_reclaims_only_initial_unlocked_root_snapshot() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/reclaim").unwrap();

    // 1. 完全未触碰的空顶层会话可被原子回收
    let (untouched_loc, untouched_meta) = store
        .create_session(
            CreateSessionInput {
                cwd: cwd.clone(),
                title: "auto-empty".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            crate::SessionInteraction::Interactive,
        )
        .unwrap();
    let outcome = store.delete_if_untouched_root(&untouched_loc, &untouched_meta);
    outcome.result.unwrap();
    assert_eq!(outcome.deleted, std::slice::from_ref(&untouched_loc));
    let outcome = store.delete_if_untouched_root(&untouched_loc, &untouched_meta);
    outcome.result.unwrap();
    assert_eq!(outcome.deleted, []);
    assert_eq!(store.reader().list(&cwd).unwrap().len(), 0);

    // 2. 其他调用方持有写锁、已改元数据或已追加记录时一律保留会话并返回空列表
    let (touched_loc, initial_meta) = store
        .create_session(
            CreateSessionInput {
                cwd,
                title: "auto-touched".to_owned(),
                model: "gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            crate::SessionInteraction::Interactive,
        )
        .unwrap();
    {
        let _active_writer = store.open_writer(&touched_loc).unwrap();
        let outcome = store.delete_if_untouched_root(&touched_loc, &initial_meta);
        outcome.result.unwrap();
        assert_eq!(outcome.deleted, []);
    }
    let mut renamed_meta = initial_meta.clone();
    renamed_meta.title = "different-snapshot".to_owned();
    let outcome = store.delete_if_untouched_root(&touched_loc, &renamed_meta);
    outcome.result.unwrap();
    assert_eq!(outcome.deleted, []);
    {
        let mut writer = store.open_writer(&touched_loc).unwrap();
        writer
            .append(&TranscriptRecord::User {
                turn_id: TurnId::FIRST,
                source: UserSource::User,
                content: vec![StoredPart::Text {
                    text: "keep me".to_owned(),
                }],
            })
            .unwrap();
    }
    let outcome = store.delete_if_untouched_root(&touched_loc, &initial_meta);
    outcome.result.unwrap();
    assert_eq!(outcome.deleted, []);
    assert_eq!(store.load_session(&touched_loc).unwrap().records.len(), 2);
}
