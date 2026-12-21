//! 会话文件创建、单次快照加载、分叉、删除、资产与指纹检查入口。

use std::{
    cmp::Reverse,
    fs,
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use tempfile::NamedTempFile;

use crate::{
    assets::{IncomingMedia, materialize_media},
    error::SessionError,
    ids::{AgentPath, SessionId, TurnId, WorkspacePath},
    paths::{
        SessionLocator, project_root_dir, session_file_path, session_lock_path,
        session_subdir_path, subagents_dir,
    },
    reader::{
        FileFingerprint, SessionReader, fingerprint_from_metadata, latest_meta, list_metas,
        read_latest_meta, read_records_and_fingerprint,
    },
    record::{
        PermissionMode, SessionInteraction, SessionMetaRecord, StoredMediaPart, SubagentLineage,
        TranscriptRecord,
    },
    view::collect_rolled_back_indices,
    writer::{SessionWriter, try_lock_sidecar},
};

const MAX_TITLE_CHARS: usize = 120;

/// 创建新会话的输入参数。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateSessionInput {
    /// 所属工作区路径。
    pub cwd: WorkspacePath,
    /// 初始展示标题。
    pub title: String,
    /// 初始模型 ID。
    pub model: String,
    /// 初始会话级权限模式。
    pub permission_mode: PermissionMode,
}

/// 创建新扁平子会话（存储于 `sessions/<root>/subagents/<id>.jsonl`）的输入参数。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateSubagentSessionInput {
    /// 预先分配的子会话唯一标识（便于调度器在写盘前完成父级并发槽位原子占位）。
    pub session_id: SessionId,
    /// 所属工作区路径。
    pub cwd: WorkspacePath,
    /// 所属整棵树的顶层根会话 ID。
    pub root_session_id: SessionId,
    /// 直接派发父会话 ID。
    pub parent_session_id: SessionId,
    /// 从根算起的唯一层级名称路径。
    pub full_path: AgentPath,
    /// 任务简述。
    pub description: String,
    /// 子会话初始模型 ID。
    pub model: String,
    /// 从父会话继承的交互资格。
    pub interaction: SessionInteraction,
    /// 从父会话继承的权限上限。
    pub permission_mode: PermissionMode,
}

/// 从同一文件句柄读取的原始转录、最新元数据和指纹。普通读取不会阻止并发追加。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedSession {
    /// 最新生效的会话元数据。
    pub meta: SessionMetaRecord,
    /// 完整 JSONL 转录记录列表。
    pub records: Vec<TranscriptRecord>,
    /// 本次读取对应句柄的文件指纹。
    pub fingerprint: FileFingerprint,
}

/// 开始一次回合所需的持锁写柄、完整历史和本轮编号。
#[derive(Debug)]
pub struct OpenedTurnWriter {
    /// 已持有排他 `.lock` 旁路锁的写句柄。
    pub writer: SessionWriter,
    /// 持锁期间读取到的完整会话快照。
    pub session: LoadedSession,
    /// 本次写入应使用的回合号。打开既有会话时取下一个编号，创建子会话时沿用已写入首轮任务的编号。
    pub next_turn_id: TurnId,
}

/// 分叉会话完成后的返回值（直接携带已落盘记录，避免调用方二次读盘）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkedSession {
    /// 新顶层会话定位器。
    pub locator: SessionLocator,
    /// 新会话元数据。
    pub meta: SessionMetaRecord,
    /// 写入新会话的全部转录记录。
    pub records: Vec<TranscriptRecord>,
}

/// 转录一经删除就必须通知调用方，即使后续成员或锁文件删除失败。
#[must_use]
#[derive(Debug)]
pub struct DeletionOutcome {
    /// 按实际删除顺序记录的会话。
    pub deleted: Vec<SessionLocator>,
    /// 本次文件操作的结果，包括删除部分成员后发生的错误。
    pub result: Result<(), SessionError>,
}

impl DeletionOutcome {
    fn collect(remove: impl FnOnce(&mut Vec<SessionLocator>) -> Result<(), SessionError>) -> Self {
        let mut deleted = Vec::new();
        let result = remove(&mut deleted);
        Self { deleted, result }
    }
}

/// 单一事实源标题规范化（单行化、裁空白、截断 120 字符；空串报错）。
pub fn normalize_title(raw: &str) -> Result<String, SessionError> {
    let single_line: String = raw
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .collect();
    let trimmed = single_line.trim();
    if trimmed.is_empty() {
        return Err(SessionError::InvalidInput {
            field: "title",
            reason: "title must be non-empty".to_owned(),
        });
    }
    Ok(trimmed.chars().take(MAX_TITLE_CHARS).collect())
}

/// 会话磁盘存储访问句柄（提供查询和会话建删；写盘仅通过 `open_writer` 获得的排他 [`SessionWriter`]）。
#[derive(Clone, Debug)]
pub struct SessionStore {
    reader: SessionReader,
}

impl SessionStore {
    /// 构造指向指定全局数据目录（`~/.pagent`）的会话存储句柄。
    #[must_use]
    pub fn new(data_dir: impl AsRef<Path>) -> Self {
        Self {
            reader: SessionReader {
                data_dir: Arc::from(data_dir.as_ref()),
            },
        }
    }

    /// 返回底层全局数据根目录（`~/.pagent`）。
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.reader.data_dir
    }

    /// 借出只读查询能力，不移交会话写入权限。
    #[must_use]
    pub const fn reader(&self) -> &SessionReader {
        &self.reader
    }

    /// 返回指定工作区编码后的项目数据根目录（`<data_dir>/projects/<ws_key>`）。
    #[must_use]
    pub fn project_root_dir(&self, cwd: &WorkspacePath) -> PathBuf {
        project_root_dir(self.data_dir(), cwd)
    }

    /// 创建新的顶层会话并原子落盘首条 `SessionMeta` 记录。
    pub fn create_session(
        &self,
        input: CreateSessionInput,
        interaction: SessionInteraction,
    ) -> Result<(SessionLocator, SessionMetaRecord), SessionError> {
        let model = validate_non_empty_model(&input.model)?;
        let session_id = SessionId::generate();
        let locator = SessionLocator::root(input.cwd.clone(), session_id.clone());
        let now = now_unix_ms();
        let title = normalize_title(&input.title).unwrap_or_else(|_| "New session".to_owned());
        let meta = SessionMetaRecord {
            session_id,
            first_local_turn_id: TurnId::FIRST,
            cwd: input.cwd,
            title,
            model,
            interaction,
            permission_mode: input.permission_mode,
            lineage: None,
            created_at_ms: now,
            updated_at_ms: now,
        };

        let path = session_file_path(self.data_dir(), &locator);
        let head = TranscriptRecord::SessionMeta(meta.clone());
        write_records_atomic(&path, std::iter::once(&head))?;
        Ok((locator, meta))
    }

    /// 在写锁内创建子会话并写入首轮任务，返回的 [`OpenedTurnWriter`] 仍持有该锁。
    /// `next_turn_id` 指向已经写入 `NewTask` 的第 1 轮，调用方应继续使用这个编号。
    pub fn create_subagent_first_turn(
        &self,
        input: CreateSubagentSessionInput,
        delegator_path: AgentPath,
        prompt: String,
    ) -> Result<(SessionLocator, OpenedTurnWriter), SessionError> {
        let self_path = input.full_path.clone();
        let description = input.description.clone();
        let session_id = input.session_id.clone();
        let (locator, meta) = build_subagent_locator_and_meta(input)?;

        let data_path = session_file_path(self.data_dir(), &locator);
        let lock_path = session_lock_path(self.data_dir(), &locator);
        if let Some(parent) = lock_path.parent()
            && let Err(source) = fs::create_dir_all(parent)
        {
            return Err(SessionError::Io {
                path: parent.to_path_buf(),
                source,
            });
        }
        let lock_file = crate::writer::try_lock_sidecar(&lock_path, &session_id)?;
        let head = TranscriptRecord::SessionMeta(meta.clone());
        let first_task = TranscriptRecord::NewTask {
            turn_id: TurnId::FIRST,
            self_path,
            delegator_path,
            root_path: AgentPath::lead(),
            description,
            prompt,
        };
        if let Err(err) = write_records_atomic(&data_path, [&head, &first_task]) {
            drop(lock_file);
            drop(remove_file_if_exists(&lock_path));
            return Err(err);
        }
        let writer = match SessionWriter::from_locked_path(data_path, lock_file, &session_id) {
            Ok(writer) => writer,
            Err(err) => {
                let data_cleanup = session_file_path(self.data_dir(), &locator);
                drop(remove_file_if_exists(&data_cleanup));
                drop(remove_file_if_exists(&lock_path));
                return Err(err);
            }
        };
        let fingerprint = writer.fingerprint()?;
        let opened = OpenedTurnWriter {
            writer,
            session: LoadedSession {
                meta,
                records: vec![head, first_task],
                fingerprint,
            },
            next_turn_id: TurnId::FIRST,
        };
        Ok((locator, opened))
    }

    /// 从目标的直接父会话 `parent` 起，逐级返回到根会话为止的已存权限。
    ///
    /// `path` 是目标自身的树内路径。每级只读取父会话，谱系断裂或转录损坏时返回错误。
    pub fn ancestor_permission_modes(
        &self,
        parent: &SessionLocator,
        path: &AgentPath,
    ) -> Result<Vec<PermissionMode>, SessionError> {
        let mut modes = Vec::new();
        let mut current = parent.clone();
        let mut expected = path.parent_path();
        loop {
            let meta = self.read_session_meta(&current)?;
            modes.push(meta.permission_mode);
            // 每跳必须恰好缩短一级，不能跳过中间约束或在损坏的父链上循环。
            let lineage = match meta.lineage {
                Some(lineage) if expected.as_ref() == Some(&lineage.full_path) => lineage,
                None if expected.as_ref().is_some_and(AgentPath::is_lead) => return Ok(modes),
                Some(_) | None => {
                    return Err(invalid_transcript(
                        session_file_path(self.data_dir(), &current),
                        "inconsistent parent lineage",
                    ));
                }
            };
            expected = lineage.full_path.parent_path();
            current = SessionLocator::for_session(
                parent.cwd().clone(),
                lineage.root_session_id,
                lineage.parent_session_id,
            );
        }
    }

    /// 逐行读取转录，仅保留最后一条元数据。
    ///
    /// 元数据缺失、身份与定位器不符或 JSON 解码失败时返回 [`SessionError::Codec`]。
    /// 文件不存在时返回 [`SessionError::NotFound`]，读取失败（含非 UTF-8 行）时返回 [`SessionError::Io`]。
    pub fn read_session_meta(
        &self,
        locator: &SessionLocator,
    ) -> Result<SessionMetaRecord, SessionError> {
        let path = session_file_path(self.data_dir(), locator);
        let meta = read_latest_meta(&path, locator.session_id())?;
        checked_meta(locator, path, meta)
    }

    /// 从磁盘读取指定根会话下所有层级子会话的最新元数据。
    pub fn list_subagent_metas(
        &self,
        cwd: &WorkspacePath,
        root_session_id: &SessionId,
    ) -> Result<Vec<SessionMetaRecord>, SessionError> {
        let dir = subagents_dir(self.data_dir(), cwd, root_session_id);
        let mut metas = list_metas(dir)?;
        metas.retain(|meta| meta.lineage.is_some());
        metas.sort_by(|a, b| {
            let pa = a.lineage.as_ref().map_or("", |l| l.full_path.as_str());
            let pb = b.lineage.as_ref().map_or("", |l| l.full_path.as_str());
            pa.cmp(pb)
        });
        Ok(metas)
    }

    /// 取得现有会话的排他追加句柄。其他写者持锁时返回 [`SessionError::WriterLocked`]。
    pub fn open_writer(&self, locator: &SessionLocator) -> Result<SessionWriter, SessionError> {
        let data_path = session_file_path(self.data_dir(), locator);
        let lock_path = session_lock_path(self.data_dir(), locator);
        SessionWriter::open_existing(data_path, &lock_path, locator.session_id())
    }

    /// 先锁住既有会话，再读取转录并计算下一回合号。被回滚隐藏的记录仍参与编号。
    ///
    /// 仅打开写柄不会追加记录。要保持本轮编号有效，应持有返回的写柄直至完成写入。
    pub fn open_turn_writer(
        &self,
        locator: &SessionLocator,
    ) -> Result<OpenedTurnWriter, SessionError> {
        let writer = self.open_writer(locator)?;
        let session = self.load_session(locator)?;
        let next_turn_id = next_turn_id(&session.records);
        Ok(OpenedTurnWriter {
            writer,
            session,
            next_turn_id,
        })
    }

    /// 读取未裁剪的全部记录、最新元数据与文件指纹，不获取写锁。元数据身份须与定位器一致。
    /// 只需要展示有效历史时，可使用 [`SessionReader::read_ui_turns`]。
    pub fn load_session(&self, locator: &SessionLocator) -> Result<LoadedSession, SessionError> {
        let path = session_file_path(self.data_dir(), locator);
        let (records, fingerprint) = read_records_and_fingerprint(&path, locator.session_id())?;
        let meta = checked_meta(locator, path, latest_meta(&records).cloned())?;
        Ok(LoadedSession {
            meta,
            records,
            fingerprint,
        })
    }

    /// 从来源会话的有效回合创建新顶层会话，包含 `at_turn_id` 指定的回合。
    /// 传 `None` 时保留全部有效回合。新会话继承交互资格，采用调用方给出的生效权限。
    pub fn fork_session(
        &self,
        source: &SessionLocator,
        at_turn_id: Option<TurnId>,
        permission_mode: PermissionMode,
    ) -> Result<ForkedSession, SessionError> {
        let LoadedSession {
            meta: orig_meta,
            records,
            ..
        } = self.load_session(source)?;

        let hidden = collect_rolled_back_indices(&records);
        let mut forked: Vec<_> = records
            .into_iter()
            .enumerate()
            .filter_map(|(idx, rec)| {
                let end = rec.covered_through()?;
                (!hidden.contains(&idx) && at_turn_id.is_none_or(|limit| end <= limit))
                    .then_some(rec)
            })
            .collect();
        let new_id = SessionId::generate();
        let now = now_unix_ms();
        let new_meta = SessionMetaRecord {
            session_id: new_id.clone(),
            first_local_turn_id: next_turn_id(&forked),
            cwd: orig_meta.cwd.clone(),
            title: orig_meta.title,
            model: orig_meta.model,
            interaction: orig_meta.interaction,
            permission_mode,
            lineage: None,
            created_at_ms: now,
            updated_at_ms: now,
        };

        forked.insert(0, TranscriptRecord::SessionMeta(new_meta.clone()));

        let new_locator = SessionLocator::root(orig_meta.cwd, new_id);
        let new_path = session_file_path(self.data_dir(), &new_locator);
        write_records_atomic(&new_path, forked.iter())?;
        Ok(ForkedSession {
            locator: new_locator,
            meta: new_meta,
            records: forked,
        })
    }

    /// 删除目标会话及全部后代。取得各成员的锁之前不会删除转录。
    /// 文件操作可能中途失败，即使 [`DeletionOutcome::result`] 为错误，也需处理 [`DeletionOutcome::deleted`]。
    pub fn delete_session_tree(&self, target: &SessionLocator) -> DeletionOutcome {
        DeletionOutcome::collect(|deleted| {
            if !target.is_subagent() {
                return self.delete_root_session_tree(target, deleted);
            }
            let mut members = self.list_descendants_bottom_up(target)?;
            members.push(target.clone());

            let mut lock_guards = Vec::with_capacity(members.len());
            let mut paths = Vec::with_capacity(members.len());
            for loc in &members {
                let data_path = session_file_path(self.data_dir(), loc);
                let lock_path = session_lock_path(self.data_dir(), loc);
                if data_path.exists() || lock_path.exists() {
                    lock_guards.push(try_lock_sidecar(&lock_path, loc.session_id())?);
                }
                paths.push((data_path, lock_path));
            }

            for (loc, (data_path, _)) in members.into_iter().zip(&paths) {
                if remove_file_if_exists(data_path)? {
                    deleted.push(loc);
                }
            }
            drop(lock_guards);
            for (_, lock_path) in paths {
                remove_file_if_exists(&lock_path)?;
            }
            Ok(())
        })
    }

    /// 仅回收仍匹配初始元数据、没有子会话或活跃写者的空顶层会话。
    pub fn delete_if_untouched_root(
        &self,
        locator: &SessionLocator,
        expected_initial_meta: &SessionMetaRecord,
    ) -> DeletionOutcome {
        DeletionOutcome::collect(|deleted| {
            if locator.is_subagent() {
                return Err(SessionError::InvalidInput {
                    field: "session_id",
                    reason: "conditional untouched session reclaim only applies to root sessions"
                        .to_owned(),
                });
            }
            let root_data_path = session_file_path(self.data_dir(), locator);
            let root_lock_path = session_lock_path(self.data_dir(), locator);
            if !root_data_path.exists() && !root_lock_path.exists() {
                return Ok(());
            }
            let root_guard = match try_lock_sidecar(&root_lock_path, locator.session_id()) {
                Ok(guard) => guard,
                Err(SessionError::WriterLocked { .. }) => return Ok(()),
                Err(err) => return Err(err),
            };

            let (records, _) =
                match read_records_and_fingerprint(&root_data_path, locator.session_id()) {
                    Ok(pair) => pair,
                    Err(SessionError::NotFound { .. }) => {
                        drop(root_guard);
                        remove_file_if_exists(&root_lock_path)?;
                        return Ok(());
                    }
                    Err(err) => return Err(err),
                };
            let [TranscriptRecord::SessionMeta(sole_meta)] = records.as_slice() else {
                return Ok(());
            };
            if sole_meta != expected_initial_meta {
                return Ok(());
            }

            let sub_dir = subagents_dir(self.data_dir(), locator.cwd(), locator.session_id());
            if dir_has_any_entry(&sub_dir)? {
                return Ok(());
            }
            let root_subdir =
                session_subdir_path(self.data_dir(), locator.cwd(), locator.session_id());
            if dir_has_non_empty_children(&root_subdir, &sub_dir)? {
                return Ok(());
            }

            if remove_file_if_exists(&root_data_path)? {
                deleted.push(locator.clone());
            }
            drop(root_guard);
            remove_file_if_exists(&root_lock_path)?;
            for path in [sub_dir, root_subdir] {
                if let Err(source) = fs::remove_dir(&path)
                    && source.kind() != ErrorKind::NotFound
                {
                    return Err(SessionError::Io { path, source });
                }
            }
            Ok(())
        })
    }

    fn delete_root_session_tree(
        &self,
        root_locator: &SessionLocator,
        deleted: &mut Vec<SessionLocator>,
    ) -> Result<(), SessionError> {
        let root_data_path = session_file_path(self.data_dir(), root_locator);
        let root_lock_path = session_lock_path(self.data_dir(), root_locator);
        let root_guard = if root_data_path.exists() || root_lock_path.exists() {
            Some(try_lock_sidecar(
                &root_lock_path,
                root_locator.session_id(),
            )?)
        } else {
            None
        };

        let sub_locators = self.collect_root_subagent_locators(root_locator)?;
        // 先试取全部子会话旁路锁，任一活跃在写立即在零删除前返回 WriterLocked
        let mut sub_guards = Vec::with_capacity(sub_locators.len());
        for sub_loc in &sub_locators {
            let lp = session_lock_path(self.data_dir(), sub_loc);
            sub_guards.push(try_lock_sidecar(&lp, sub_loc.session_id())?);
        }

        // 在持有根与全部子会话 OS 锁期间删除所有 .jsonl 转录文件，再释锁清理锁文件与子目录
        for sub_loc in sub_locators {
            if remove_file_if_exists(&session_file_path(self.data_dir(), &sub_loc))? {
                deleted.push(sub_loc);
            }
        }
        if remove_file_if_exists(&root_data_path)? {
            deleted.push(root_locator.clone());
        }

        drop(sub_guards);
        drop(root_guard);

        let root_subdir = session_subdir_path(
            self.data_dir(),
            root_locator.cwd(),
            root_locator.session_id(),
        );
        if let Err(err) = remove_dir_tree_readonly_safe(&root_subdir)
            && err.kind() != ErrorKind::NotFound
        {
            return Err(SessionError::Io {
                path: root_subdir,
                source: err,
            });
        }
        remove_file_if_exists(&root_lock_path)?;

        Ok(())
    }

    fn collect_root_subagent_locators(
        &self,
        root_locator: &SessionLocator,
    ) -> Result<Vec<SessionLocator>, SessionError> {
        let sub_dir = subagents_dir(
            self.data_dir(),
            root_locator.cwd(),
            root_locator.session_id(),
        );
        let mut sub_ids = Vec::new();
        match fs::read_dir(&sub_dir) {
            Ok(entries) => {
                for entry_res in entries {
                    let entry = entry_res.map_err(|source| SessionError::Io {
                        path: sub_dir.clone(),
                        source,
                    })?;
                    let path = entry.path();
                    let ext = path.extension().and_then(|e| e.to_str());
                    if matches!(ext, Some("jsonl" | "lock"))
                        && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                        && let Ok(sid) = SessionId::parse(stem)
                        && !sub_ids.contains(&sid)
                    {
                        sub_ids.push(sid);
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(source) => {
                return Err(SessionError::Io {
                    path: sub_dir,
                    source,
                });
            }
        }
        sub_ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        let mut out = Vec::with_capacity(sub_ids.len());
        for sid in sub_ids {
            if let Ok(loc) = SessionLocator::subagent(
                root_locator.cwd().clone(),
                root_locator.session_id().clone(),
                sid,
            ) {
                out.push(loc);
            }
        }
        Ok(out)
    }

    /// 查询目标会话的全部后代定位器（按树深度自底向上排序，不含目标自身；目标不存在时返回空列表）。
    pub fn list_descendants_bottom_up(
        &self,
        target: &SessionLocator,
    ) -> Result<Vec<SessionLocator>, SessionError> {
        let target_path = if target.is_subagent() {
            match self.load_session(target) {
                Ok(loaded) => match loaded.meta.lineage {
                    Some(lineage) => lineage.full_path,
                    None => return Ok(Vec::new()),
                },
                Err(SessionError::NotFound { .. }) => return Ok(Vec::new()),
                Err(err) => return Err(err),
            }
        } else {
            AgentPath::lead()
        };
        let sub_metas = self.list_subagent_metas(target.cwd(), target.root_session_id())?;
        let mut matched: Vec<(usize, SessionLocator)> = sub_metas
            .into_iter()
            .filter_map(|meta| {
                let lineage = meta.lineage?;
                if target_path.is_ancestor_of(&lineage.full_path) {
                    let depth = lineage.full_path.as_str().matches('/').count() + 1;
                    let loc = SessionLocator::for_session(
                        target.cwd().clone(),
                        target.root_session_id().clone(),
                        meta.session_id,
                    );
                    Some((depth, loc))
                } else {
                    None
                }
            })
            .collect();
        matched.sort_by_key(|(depth, _)| Reverse(*depth));
        Ok(matched.into_iter().map(|(_, loc)| loc).collect())
    }

    /// 物化媒体载荷至内容寻址资产目录并返回元数据记录。
    pub fn materialize_media(
        &self,
        cwd: &WorkspacePath,
        media: &IncomingMedia,
    ) -> Result<StoredMediaPart, SessionError> {
        materialize_media(self.data_dir(), cwd, media)
    }

    /// 读取目标会话文件当前指纹（字节长度 + 修改时间毫秒）。
    pub fn file_fingerprint(
        &self,
        locator: &SessionLocator,
    ) -> Result<FileFingerprint, SessionError> {
        let path = session_file_path(self.data_dir(), locator);
        let meta = match fs::metadata(&path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(SessionError::NotFound {
                    session_id: locator.session_id().as_str().to_owned(),
                });
            }
            Err(source) => return Err(SessionError::Io { path, source }),
        };
        Ok(fingerprint_from_metadata(&meta))
    }

    /// 返回当前 Unix 毫秒时间戳（供调用方更新 `SessionMetaRecord.updated_at_ms`）。
    #[must_use]
    pub fn now_ms() -> u64 {
        now_unix_ms()
    }
}

fn validate_non_empty_model(raw: &str) -> Result<String, SessionError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SessionError::InvalidInput {
            field: "model",
            reason: "session model must be non-empty".to_owned(),
        });
    }
    Ok(trimmed.to_owned())
}

fn build_subagent_locator_and_meta(
    input: CreateSubagentSessionInput,
) -> Result<(SessionLocator, SessionMetaRecord), SessionError> {
    let model = validate_non_empty_model(&input.model)?;
    if input.session_id == input.parent_session_id {
        return Err(SessionError::InvalidInput {
            field: "parent_session_id",
            reason: "subagent session_id must differ from parent_session_id".to_owned(),
        });
    }
    if input.full_path.is_lead() {
        return Err(SessionError::InvalidInput {
            field: "full_path",
            reason: "subagent full_path cannot be reserved root name 'lead'".to_owned(),
        });
    }
    let session_id = input.session_id;
    let locator = SessionLocator::subagent(
        input.cwd.clone(),
        input.root_session_id.clone(),
        session_id.clone(),
    )?;
    let now = now_unix_ms();
    let title = normalize_title(input.full_path.as_str()).unwrap_or_else(|_| "Subagent".to_owned());
    let meta = SessionMetaRecord {
        session_id,
        first_local_turn_id: TurnId::FIRST,
        cwd: input.cwd,
        title,
        model,
        interaction: input.interaction,
        permission_mode: input.permission_mode,
        lineage: Some(SubagentLineage {
            root_session_id: input.root_session_id,
            parent_session_id: input.parent_session_id,
            full_path: input.full_path,
            description: input.description,
        }),
        created_at_ms: now,
        updated_at_ms: now,
    };
    Ok((locator, meta))
}

fn next_turn_id(records: &[TranscriptRecord]) -> TurnId {
    records
        .iter()
        .filter_map(TranscriptRecord::covered_through)
        .max()
        .map_or(TurnId::FIRST, TurnId::next)
}

fn write_records_atomic<'a, I>(path: &Path, records: I) -> Result<(), SessionError>
where
    I: IntoIterator<Item = &'a TranscriptRecord>,
{
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    if let Err(source) = fs::create_dir_all(parent) {
        return Err(SessionError::Io {
            path: parent.to_path_buf(),
            source,
        });
    }

    let mut temp = NamedTempFile::new_in(parent).map_err(|source| SessionError::Io {
        path: parent.to_path_buf(),
        source,
    })?;
    for rec in records {
        let line = serde_json::to_string(rec).map_err(|err| SessionError::Codec {
            path: path.to_path_buf(),
            source: Box::new(err),
        })?;
        writeln!(temp, "{line}").map_err(|source| SessionError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    }
    temp.as_file()
        .sync_all()
        .map_err(|source| SessionError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    temp.persist(path).map_err(|err| SessionError::Io {
        path: path.to_path_buf(),
        source: err.error,
    })?;
    Ok(())
}

fn checked_meta(
    locator: &SessionLocator,
    path: PathBuf,
    meta: Option<SessionMetaRecord>,
) -> Result<SessionMetaRecord, SessionError> {
    let Some(meta) = meta else {
        return Err(invalid_transcript(
            path,
            "session transcript is missing session_meta record",
        ));
    };
    // 子会话缺失谱系时不能被视作根会话，否则会遗漏祖先权限。
    let same_tree = match &meta.lineage {
        Some(lineage) => {
            locator.is_subagent()
                && &lineage.root_session_id == locator.root_session_id()
                && !lineage.full_path.is_lead()
        }
        None => !locator.is_subagent(),
    };
    if !same_tree || &meta.session_id != locator.session_id() || &meta.cwd != locator.cwd() {
        return Err(invalid_transcript(
            path,
            "session metadata does not match its locator",
        ));
    }
    Ok(meta)
}

fn invalid_transcript(path: PathBuf, reason: &'static str) -> SessionError {
    SessionError::Codec {
        path,
        source: Box::new(io::Error::new(ErrorKind::InvalidData, reason)),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

fn remove_file_if_exists(path: &Path) -> Result<bool, SessionError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(source) => Err(SessionError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn dir_has_any_entry(dir: &Path) -> Result<bool, SessionError> {
    let mut entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(source) => {
            return Err(SessionError::Io {
                path: dir.to_path_buf(),
                source,
            });
        }
    };
    match entries.next() {
        Some(Ok(_)) => Ok(true),
        Some(Err(source)) => Err(SessionError::Io {
            path: dir.to_path_buf(),
            source,
        }),
        None => Ok(false),
    }
}

fn dir_has_non_empty_children(
    root_subdir: &Path,
    allowed_empty_sub_dir: &Path,
) -> Result<bool, SessionError> {
    let entries = match fs::read_dir(root_subdir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(source) => {
            return Err(SessionError::Io {
                path: root_subdir.to_path_buf(),
                source,
            });
        }
    };
    for entry_res in entries {
        let entry = entry_res.map_err(|source| SessionError::Io {
            path: root_subdir.to_path_buf(),
            source,
        })?;
        if entry.path() != allowed_empty_sub_dir {
            return Ok(true);
        }
    }
    Ok(false)
}

/// 删除目录树，兼容 Windows 下 Git 对象文件带只读属性导致 `remove_dir_all` 返回 `PermissionDenied` 的场景。
fn remove_dir_tree_readonly_safe(root: &Path) -> io::Result<()> {
    match fs::remove_dir_all(root) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Err(err),
        #[cfg(windows)]
        Err(first_err) if first_err.kind() == ErrorKind::PermissionDenied => {
            clear_readonly_recursive(root);
            fs::remove_dir_all(root)
        }
        Err(err) => Err(err),
    }
}

#[cfg(windows)]
#[expect(
    clippy::permissions_set_readonly_false,
    reason = "仅在 Windows 删除已删会话目录前清除 Git 对象文件只读位，避免 remove_dir_all 报 PermissionDenied"
)]
fn clear_readonly_recursive(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.file_type().is_symlink() {
        return;
    }
    let mut perms = meta.permissions();
    if perms.readonly() {
        perms.set_readonly(false);
        drop(fs::set_permissions(path, perms));
    }
    if meta.is_dir()
        && let Ok(entries) = fs::read_dir(path)
    {
        for entry in entries.flatten() {
            clear_readonly_recursive(&entry.path());
        }
    }
}
