//! 非阻塞持久化辅助：全部 `SessionStore` / `SessionWriter` 磁盘 I/O 经 `spawn_blocking` 隔离，绝不阻塞 Tokio 工作线程。

use std::io;

use session::{
    AgentPath, CreateSubagentSessionInput, DeletionOutcome, FileFingerprint, ForkedSession,
    LoadedSession, PermissionMode, SessionError, SessionId, SessionLocator, SessionMetaRecord,
    SessionStore, SessionWriter, StoredPart, TranscriptRecord, TurnId, WorkspacePath,
};
use tokio::task;

use crate::{command::IncomingPart, error::AgentError};

/// 持有回合期旁路排他锁句柄的异步写封装（所有 `open` / `append` / `close` 均在阻塞池执行）。
pub(crate) struct AsyncWriter {
    inner: Option<SessionWriter>,
    session_id: String,
    write_failed: bool,
}

pub(crate) async fn create_subagent_first_turn_async(
    store: SessionStore,
    input: CreateSubagentSessionInput,
    delegator_path: AgentPath,
    prompt: String,
) -> Result<(AsyncWriter, LoadedSession, TurnId), AgentError> {
    let sid = input.session_id.as_str().to_owned();
    let (_, opened) = task::spawn_blocking(move || {
        store.create_subagent_first_turn(input, delegator_path, prompt)
    })
    .await
    .map_err(|err| join_session_err(&sid, err))?
    .map_err(AgentError::from_session)?;
    Ok((
        AsyncWriter::from_writer(sid, opened.writer),
        opened.session,
        opened.next_turn_id,
    ))
}

impl AsyncWriter {
    pub(crate) async fn open_for_turn(
        store: SessionStore,
        locator: SessionLocator,
    ) -> Result<(Self, LoadedSession, TurnId), AgentError> {
        let session_id = locator.session_id().as_str().to_owned();
        let opened = task::spawn_blocking(move || store.open_turn_writer(&locator))
            .await
            .map_err(|err| join_session_err(&session_id, err))?
            .map_err(AgentError::from_session)?;
        Ok((
            Self::from_writer(session_id, opened.writer),
            opened.session,
            opened.next_turn_id,
        ))
    }

    pub(crate) async fn observe_inbox(
        &mut self,
        turn_id: TurnId,
        pending: &[TranscriptRecord],
    ) -> Result<(), SessionError> {
        if pending.iter().any(TranscriptRecord::is_queued_in_turn) {
            self.append(TranscriptRecord::InboxObserved { turn_id })
                .await?;
        }
        Ok(())
    }

    /// 一次性提交用户正文和随附上下文，原记录归还给 Actor 的热窗口。
    pub(crate) async fn append_input(
        &mut self,
        turn_id: TurnId,
        content: Vec<StoredPart>,
        additional_context: Option<String>,
    ) -> Result<Vec<TranscriptRecord>, SessionError> {
        let mut records = vec![TranscriptRecord::User {
            turn_id,
            content,
            source: session::UserSource::User,
        }];
        if let Some(text) = additional_context {
            records.push(TranscriptRecord::AdditionalContext { turn_id, text });
        }
        self.write(records).await
    }

    pub(crate) async fn append(&mut self, record: TranscriptRecord) -> Result<(), SessionError> {
        self.write([record]).await.map(drop)
    }

    pub(crate) async fn write<R: AsRef<[TranscriptRecord]> + Send + 'static>(
        &mut self,
        records: R,
    ) -> Result<R, SessionError> {
        let Some(mut writer) = self.inner.take() else {
            return Err(SessionError::Io {
                path: self.session_id.as_str().into(),
                source: io::Error::other("async session writer already closed"),
            });
        };
        let (writer, res) = task::spawn_blocking(move || {
            let res = writer.append_batch(records.as_ref());
            (writer, res.map(|()| records))
        })
        .await
        .map_err(|err| SessionError::Io {
            path: self.session_id.as_str().into(),
            source: io::Error::other(err),
        })?;
        self.inner = Some(writer);
        self.write_failed |= res.is_err();
        res
    }

    fn from_writer(session_id: String, writer: SessionWriter) -> Self {
        Self {
            inner: Some(writer),
            session_id,
            write_failed: false,
        }
    }

    /// 任一批次写入失败都可能只落盘一部分。此后即使追加成功，窗口也需要重建。
    pub(crate) async fn close(self) -> Option<FileFingerprint> {
        let writer = self.inner?;
        match task::spawn_blocking(move || {
            if self.write_failed {
                None
            } else {
                writer.fingerprint().ok()
            }
        })
        .await
        {
            Ok(fp) => fp,
            Err(err) => {
                tracing::warn!(
                    module = "agent",
                    session_id = %self.session_id,
                    error = %err,
                    "blocking task failed while closing session writer"
                );
                None
            }
        }
    }
}

pub(crate) async fn load_session_async(
    store: SessionStore,
    locator: SessionLocator,
) -> Result<LoadedSession, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.load_session(&locator))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

pub(crate) async fn file_fingerprint_async(
    store: SessionStore,
    locator: SessionLocator,
) -> Result<FileFingerprint, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.file_fingerprint(&locator))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

pub(crate) async fn append_one_shot_async(
    store: SessionStore,
    locator: SessionLocator,
    records: Vec<TranscriptRecord>,
) -> Result<Vec<TranscriptRecord>, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || {
        let mut writer = store.open_writer(&locator)?;
        writer.append_batch(&records)?;
        Ok(records)
    })
    .await
    .map_err(|err| join_session_err(&sid, err))?
    .map_err(AgentError::from_session)
}

pub(crate) async fn fork_session_async(
    store: SessionStore,
    locator: SessionLocator,
    at_turn_id: Option<TurnId>,
    permission_mode: PermissionMode,
) -> Result<ForkedSession, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.fork_session(&locator, at_turn_id, permission_mode))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

pub(crate) async fn delete_session_tree_async(
    store: SessionStore,
    locator: SessionLocator,
) -> Result<DeletionOutcome, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.delete_session_tree(&locator))
        .await
        .map_err(|err| join_session_err(&sid, err))
}

pub(crate) async fn delete_if_untouched_root_async(
    store: SessionStore,
    locator: SessionLocator,
    expected_meta: SessionMetaRecord,
) -> Result<DeletionOutcome, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.delete_if_untouched_root(&locator, &expected_meta))
        .await
        .map_err(|err| join_session_err(&sid, err))
}

pub(crate) async fn list_descendants_bottom_up_async(
    store: SessionStore,
    locator: SessionLocator,
) -> Result<Vec<SessionLocator>, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.list_descendants_bottom_up(&locator))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

pub(crate) async fn list_subagent_metas_async(
    store: SessionStore,
    cwd: WorkspacePath,
    root_session_id: SessionId,
) -> Result<Vec<SessionMetaRecord>, AgentError> {
    let sid = root_session_id.as_str().to_owned();
    task::spawn_blocking(move || store.list_subagent_metas(&cwd, &root_session_id))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

pub(crate) async fn ancestor_permission_modes_async(
    store: SessionStore,
    parent: SessionLocator,
    path: AgentPath,
) -> Result<Vec<PermissionMode>, AgentError> {
    let sid = parent.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.ancestor_permission_modes(&parent, &path))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

pub(crate) async fn read_session_meta_async(
    store: SessionStore,
    locator: SessionLocator,
) -> Result<SessionMetaRecord, AgentError> {
    let sid = locator.session_id().as_str().to_owned();
    task::spawn_blocking(move || store.read_session_meta(&locator))
        .await
        .map_err(|err| join_session_err(&sid, err))?
        .map_err(AgentError::from_session)
}

/// 按值消费入站分片并在阻塞池中物化媒体字节（零文本克隆，并校验非全空白输入）。
pub(crate) async fn materialize_parts_async(
    store: SessionStore,
    cwd: WorkspacePath,
    parts: Vec<IncomingPart>,
) -> Result<Vec<StoredPart>, AgentError> {
    let has_media = parts.iter().any(|p| matches!(p, IncomingPart::Media(_)));
    if !has_media {
        return Ok(parts
            .into_iter()
            .filter_map(|p| match p {
                IncomingPart::Text(text) => Some(StoredPart::Text { text }),
                IncomingPart::Media(_) => None,
            })
            .collect());
    }

    task::spawn_blocking(move || {
        let mut out = Vec::with_capacity(parts.len());
        for part in parts {
            match part {
                IncomingPart::Text(text) => out.push(StoredPart::Text { text }),
                IncomingPart::Media(media) => {
                    let stored = store
                        .materialize_media(&cwd, &media)
                        .map_err(AgentError::from_session)?;
                    out.push(StoredPart::Media(stored));
                }
            }
        }
        Ok(out)
    })
    .await
    .map_err(|err| join_session_err("media", err))?
}

pub(crate) fn validate_incoming_parts(parts: &[IncomingPart]) -> Result<(), AgentError> {
    if parts.is_empty() {
        return Err(AgentError::InvalidInput {
            field: "parts",
            reason: "message must contain at least one part".to_owned(),
        });
    }
    let has_content = parts.iter().any(|part| match part {
        IncomingPart::Text(text) => !text.trim().is_empty(),
        IncomingPart::Media(_) => true,
    });
    if !has_content {
        return Err(AgentError::InvalidInput {
            field: "parts",
            reason: "message text must not be blank".to_owned(),
        });
    }
    Ok(())
}

fn join_session_err(context_label: &str, err: task::JoinError) -> AgentError {
    AgentError::Session(SessionError::Io {
        path: context_label.into(),
        source: io::Error::other(err),
    })
}
