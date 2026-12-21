use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use session::{AgentName, AgentPath, PermissionMode, SessionId, SessionLocator, WorkspacePath};
use tokio::time::timeout;

use super::{Generation, Registry};
use crate::command::Command;

#[tokio::test]
async fn idle_removal_waits_for_senders_and_ordered_notifications() {
    let registry = Arc::new(Mutex::new(Registry::default()));
    let root = SessionLocator::root(WorkspacePath::parse("work").unwrap(), SessionId::generate());
    let register = || {
        Generation::new(&registry)
            .register(
                &root,
                None,
                AgentPath::lead(),
                PermissionMode::Workspace,
                PermissionMode::Workspace,
            )
            .unwrap()
            .1
    };
    let mut actor = register();
    let in_flight = registry.lock().unwrap().actors[&root].tx.clone();
    assert!(!actor.try_unload());
    let capacity = in_flight.max_capacity();
    for _ in 0..capacity {
        in_flight.try_send(Command::CancelWait).unwrap();
    }
    drop(in_flight);
    assert!(!actor.try_unload());

    let owner = Arc::downgrade(&registry);
    let notify = |id: usize| {
        registry.lock().unwrap().notify(
            &owner,
            &root,
            Command::CancelInteraction {
                interaction_id: id.to_string(),
            },
        );
    };
    notify(0);
    for _ in 0..capacity {
        assert!(matches!(
            actor.next_command().await,
            Some(Command::CancelWait)
        ));
    }
    // 此时通道恢复可写，后来的通知仍须跟在首条等待入队的通知之后。
    for id in 1..32 {
        notify(id);
    }
    assert!(!actor.try_unload());
    timeout(Duration::from_secs(2), async {
        for id in 0..32 {
            assert!(matches!(actor.next_command().await, Some(Command::CancelInteraction { interaction_id }) if interaction_id == id.to_string()));
        }
    })
    .await
    .unwrap();
    assert!(actor.try_unload());

    // 旧实例完成析构时，另一个调用者可能已经重建了同一会话。
    let mut replacement = register();
    drop(actor);
    notify(32);
    assert!(
        matches!(timeout(Duration::from_secs(2), replacement.next_command()).await.unwrap(), Some(Command::CancelInteraction { interaction_id }) if interaction_id == "32")
    );
    assert!(replacement.try_unload());
}

#[test]
fn shutdown_keeps_initial_and_committed_permission_reductions_in_order() {
    let registry = Arc::new(Mutex::new(Registry::default()));
    let root = SessionLocator::root(WorkspacePath::parse("work").unwrap(), SessionId::generate());
    let child = SessionLocator::subagent(
        root.cwd().clone(),
        root.session_id().clone(),
        SessionId::generate(),
    )
    .unwrap();
    let register = |locator, parent, path, persisted| {
        Generation::new(&registry)
            .register(locator, parent, path, persisted, persisted)
            .unwrap()
            .1
    };
    let _parent = register(&root, None, AgentPath::lead(), PermissionMode::Workspace);
    let path = AgentPath::lead()
        .child(&AgentName::parse("child").unwrap())
        .unwrap();
    let actor = register(&child, Some(&root), path, PermissionMode::FullAccess);
    let pending = SessionLocator::subagent(
        root.cwd().clone(),
        root.session_id().clone(),
        SessionId::generate(),
    )
    .unwrap();
    let lead = AgentPath::lead();
    let birth = register(
        &pending,
        Some(&root),
        lead.child(&AgentName::parse("pending").unwrap()).unwrap(),
        PermissionMode::FullAccess,
    );
    let (unsaved, _) = actor.take_mode_changes().unwrap();
    // 首次收紧尚未写入。父级完成第二次收紧的写入时，停机已撤下命令入口。
    registry.lock().unwrap().actors.clear();
    registry
        .lock()
        .unwrap()
        .publish_mode(&Arc::downgrade(&registry), &root, PermissionMode::ReadOnly)
        .unwrap();
    // 未能创建首轮的子级没有可供重试的转录，必须允许下一次派生复用原名。
    birth.discard_birth();
    assert!(
        Generation::new(&registry)
            .reserve_agent_path(&root, &lead, Some("pending"), &[])
            .is_ok()
    );
    actor.return_unsaved(unsaved);
    let (changes, current) = actor.take_mode_changes().unwrap();
    assert_eq!(
        changes,
        [PermissionMode::Workspace, PermissionMode::ReadOnly]
    );
    assert_eq!(current, PermissionMode::ReadOnly);
}
