//! 每名订阅者独立缓冲事件。慢订阅者离线时，其他订阅和回合仍能继续。

use std::collections::HashMap;

use tokio::sync::mpsc::{self, error::TrySendError};

use crate::frame::Frame;

const SUBSCRIBER_QUEUE_CAPACITY: usize = 256;

/// 决定订阅者是否计入在线交互人数。两类订阅者都接收广播帧，无人值守会话不发起交互。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriberKind {
    /// 计入在线交互人数，适用于能展示并答复审批或提问的客户端。
    Interactive,
    /// 只观察事件流，不计入在线交互人数。
    Headless,
}

/// 会话事件流 RAII 订阅句柄：丢弃时通知 actor 立即退订，绝不隐式中止活跃回合。
#[derive(Debug)]
pub struct Subscription {
    id: u64,
    rx: mpsc::Receiver<Frame>,
    unsub_tx: mpsc::UnboundedSender<u64>,
}

impl Subscription {
    /// 异步等待下一帧；若 actor 退出或慢消费被淘汰导致通道关闭则返回 `None`。
    pub async fn recv(&mut self) -> Option<Frame> {
        self.rx.recv().await
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if self.unsub_tx.send(self.id).is_err() {
            // actor 已退出时通道关闭属正常清理路径
        }
    }
}

struct Entry {
    kind: SubscriberKind,
    tx: mpsc::Sender<Frame>,
}

/// 由 `SessionActor` 单任务独占的有界订阅者表（零锁）。
pub(crate) struct SubscriberSet {
    next_id: u64,
    entries: HashMap<u64, Entry>,
    unsub_tx: mpsc::UnboundedSender<u64>,
}

impl SubscriberSet {
    pub(crate) fn new(unsub_tx: mpsc::UnboundedSender<u64>) -> Self {
        Self {
            next_id: 1,
            entries: HashMap::new(),
            unsub_tx,
        }
    }

    pub(crate) fn add(&mut self, kind: SubscriberKind, initial: Vec<Frame>) -> Subscription {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let capacity = SUBSCRIBER_QUEUE_CAPACITY.max(initial.len().saturating_add(16));
        let (tx, rx) = mpsc::channel(capacity);
        for frame in initial {
            // 通道容量已覆盖全部初始帧且接收端仍在局部持有，入队必成功
            drop(tx.try_send(frame));
        }
        self.entries.insert(id, Entry { kind, tx });
        tracing::debug!(
            module = "agent",
            subscriber_id = id,
            subscriber_kind = ?kind,
            interactive_count = self.interactive_count(),
            "session subscriber attached"
        );
        Subscription {
            id,
            rx,
            unsub_tx: self.unsub_tx.clone(),
        }
    }

    pub(crate) fn remove(&mut self, id: u64) {
        if let Some(removed) = self.entries.remove(&id) {
            tracing::debug!(
                module = "agent",
                subscriber_id = id,
                subscriber_kind = ?removed.kind,
                interactive_count = self.interactive_count(),
                "session subscriber detached"
            );
        }
    }

    /// 广播帧并淘汰滞后或断开的订阅者；返回 `true` 表示本次存在订阅者被淘汰。
    pub(crate) fn broadcast(&mut self, frame: &Frame) -> bool {
        let before = self.entries.len();
        self.entries
            .retain(|&id, entry| match entry.tx.try_send(frame.clone()) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    tracing::warn!(
                        module = "agent",
                        subscriber_id = id,
                        "evicting lagging subscriber after bounded queue overflow"
                    );
                    false
                }
                Err(TrySendError::Closed(_)) => false,
            });
        self.entries.len() < before
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn interactive_count(&self) -> usize {
        self.entries
            .values()
            .filter(|entry| entry.kind == SubscriberKind::Interactive)
            .count()
    }
}
