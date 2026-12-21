use std::sync::{Arc, Mutex};

use session::{AgentPath, SessionId, SessionLocator, WorkspacePath};

use super::{DeletingSubtreeGuard, Generation};
use crate::{error::AgentError, hub::Registry};

#[tokio::test]
async fn deletion_waits_for_reserved_births_and_stops_new_ones() {
    let registry = Arc::new(Mutex::new(Registry::default()));
    let root = SessionLocator::root(WorkspacePath::parse("work").unwrap(), SessionId::generate());
    let reserve =
        || Generation::new(&registry).reserve_agent_path(&root, &AgentPath::lead(), None, &[]);
    let (_, first) = reserve().unwrap();
    let (_, second) = reserve().unwrap();
    let mut deleting = DeletingSubtreeGuard::new(Generation::new(&registry));
    {
        let mut mark = std::pin::pin!(deleting.mark(&root));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(mark.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert!(matches!(reserve(), Err(AgentError::SessionDeleted { .. })));
        drop(first);
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(mark.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        drop(second);
        mark.await.unwrap();
    }
    drop(deleting);
    assert!(reserve().is_ok());
}
