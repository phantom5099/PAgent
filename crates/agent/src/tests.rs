use std::sync::Arc;

use approval::ApprovalOutcome;
use tokio::sync::mpsc;

use crate::{
    frame::{Frame, SessionRuntimeState},
    interaction::{ExternalDisplay, validate_approval_outcome},
    subscribers::{SubscriberKind, SubscriberSet},
};

#[tokio::test]
async fn subscriber_set_tracks_interactive_count_evicts_slow_consumer_and_signals_drop_unsub() {
    let (unsub_tx, mut unsub_rx) = mpsc::unbounded_channel();
    let mut set = SubscriberSet::new(unsub_tx);

    let mut interactive_sub = set.add(
        SubscriberKind::Interactive,
        vec![Frame::Snapshot {
            permission_mode: session::PermissionMode::Workspace,
            state: SessionRuntimeState::Idle,
            pending_interaction: None,
            scheduled_ids: Vec::new(),
        }],
    );
    let headless_sub = set.add(SubscriberKind::Headless, Vec::new());
    assert_eq!(set.interactive_count(), 1);

    let first = interactive_sub.recv().await.unwrap();
    assert!(matches!(
        first,
        Frame::Snapshot {
            state: SessionRuntimeState::Idle,
            ..
        }
    ));

    // 丢弃无头订阅句柄只发送退订 ID，不影响在册 Interactive 计数
    drop(headless_sub);
    let detached_id = unsub_rx.recv().await.unwrap();
    set.remove(detached_id);
    assert_eq!(set.interactive_count(), 1);

    // 连续广播超过 256 有界缓冲上限且不消费时，慢消费者被自动淘汰并清空 interactive_count
    let mut evicted = false;
    for idx in 0..300 {
        if set.broadcast(&Frame::InteractionResolved {
            id: format!("i-{idx}"),
        }) {
            evicted = true;
            break;
        }
    }
    assert!(evicted);
    assert_eq!(set.interactive_count(), 0);
}

#[test]
fn only_live_frames_retain_the_display() {
    let question = Arc::new(String::from("题面"));
    let weak = Arc::downgrade(&question);
    let notice = ExternalDisplay::new(question);
    let frame = notice.clone();
    drop(notice);
    assert_eq!(
        ExternalDisplay::downcast_ref(&frame),
        weak.upgrade().as_deref()
    );
    drop(frame);
    assert!(weak.upgrade().is_none());
}

#[test]
fn external_approval_rejects_unavailable() {
    assert!(validate_approval_outcome(ApprovalOutcome::AllowedOnce).is_ok());
    assert!(validate_approval_outcome(ApprovalOutcome::Rejected).is_ok());
    assert!(validate_approval_outcome(ApprovalOutcome::Cancelled).is_ok());
    assert!(validate_approval_outcome(ApprovalOutcome::Unavailable).is_err());
}
