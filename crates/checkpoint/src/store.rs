//! 每个会话共用一个独立索引。开场暂存文件，收尾时提交起点，恢复时重置该索引。

use std::{
    ffi::{OsStr, OsString},
    fs,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use session::{SessionLocator, SessionStore, TurnId};
use tokio::{io::AsyncReadExt, process::Command};
use uuid::Uuid;

use crate::error::CheckpointError;

const MAX_DIFF_BYTES: usize = 256 * 1024;
const TAG_PREFIX: &str = "turn-";

/// 单个已落盘检查点的只读元数据。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointEntry {
    /// 对应的回合编号。
    pub turn_id: TurnId,
    /// Shadow Git 提交哈希。
    pub commit_id: String,
    /// 回合收尾时的提交时间（Unix 秒）。
    pub created_at_secs: u64,
}

/// 指定回合基线与当前工作区之间的差异预览。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointDiff {
    /// 目标回合编号。
    pub turn_id: TurnId,
    /// 从目标回合起点到当前工作区的 `--stat` 汇总。
    pub stat: String,
    /// 与 `stat` 使用相同基准的差异正文。原始输出最多保留 256 KiB，超限时另附提示。
    pub diff: String,
    /// 当前 Shadow Git 索引尚未跟踪且未被忽略的路径。
    /// 后续回合已暂存的新增文件可能出现在 `diff` 中，但不会在此重复列出。
    pub untracked_files: Vec<String>,
    /// `diff` 正文是否已截断。
    pub truncated: bool,
}

/// 恢复检查点后的结果摘要。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreSummary {
    /// 已恢复到的回合编号。
    pub turn_id: TurnId,
    /// 对应提交哈希。
    pub commit_id: String,
}

/// 已暂存的回合起点。丢弃它不会自动提交，调用 [`Self::finish`] 会消耗它。
///
/// 文件内容仍在本会话的索引中。收尾前再次暂存或恢复该会话会改变比较基准。
#[derive(Debug)]
pub struct TurnBaseline {
    git_dir: PathBuf,
    work_tree: PathBuf,
    turn_id: TurnId,
    exclude_rel: Option<OsString>,
}

impl TurnBaseline {
    /// 工作区有变动时将起点状态提交并打 `turn-<turn_id>` 标签。
    ///
    /// `Ok(true)` 表示标签已创建，`Ok(false)` 表示没有检测到变动。
    /// 提交和打标签分两步执行，后一步失败时提交可能已存在。
    pub async fn finish(self) -> Result<bool, CheckpointError> {
        if !workspace_changed_since_index(
            &self.git_dir,
            &self.work_tree,
            self.exclude_rel.as_deref(),
        )
        .await?
        {
            return Ok(false);
        }

        let message = format!("PAgent checkpoint baseline for turn {}", self.turn_id);
        let tag_name = format!("{TAG_PREFIX}{}", self.turn_id);
        run_git(
            &self.git_dir,
            Some(&self.work_tree),
            &["commit", "--allow-empty", "--no-verify", "-m", &message],
            "commit",
        )
        .await?;
        run_git(
            &self.git_dir,
            Some(&self.work_tree),
            &["tag", "-f", &tag_name],
            "tag",
        )
        .await?;
        Ok(true)
    }
}

/// Shadow Git 检查点存储入口（无内存可变状态，可直接共享克隆）。
#[derive(Clone, Debug)]
pub struct CheckpointStore {
    sessions: SessionStore,
}

impl CheckpointStore {
    /// 构造复用 [`SessionStore`] 项目根目录编码的检查点存储。
    #[must_use]
    pub const fn new(sessions: SessionStore) -> Self {
        Self { sessions }
    }

    fn git_dir(&self, locator: &SessionLocator) -> PathBuf {
        self.sessions
            .project_root_dir(locator.cwd())
            .join("checkpoints")
            .join(format!("{}.git", locator.session_id().as_str()))
    }

    /// 清理指定会话对应的 Shadow Git 裸仓库（目录不存在时幂等返回 `Ok(())`，兼容 Windows 只读 git 对象文件）。
    pub async fn remove_session_repo(
        &self,
        locator: &SessionLocator,
    ) -> Result<(), CheckpointError> {
        let git_dir = self.git_dir(locator);
        tokio::task::spawn_blocking(move || remove_dir_tree_readonly_safe(&git_dir))
            .await
            .map_err(|err| CheckpointError::Io {
                context: "remove session checkpoint repository worker",
                source: io::Error::other(format!("checkpoint cleanup worker failed: {err}")),
            })?
            .map_err(|source| CheckpointError::Io {
                context: "remove session checkpoint repository",
                source,
            })
    }

    /// 暂存当前工作区，返回供本回合收尾用的基线。此时还没有创建检查点标签。
    ///
    /// 工作区在数据目录内或与之重合时返回 `Ok(None)`，以免恢复时覆盖会话数据。
    /// 数据目录在工作区内时，将其排除在快照之外。
    ///
    /// # 示例
    ///
    /// 在两个临时目录中分别存放会话数据和工作区。示例需要系统已安装 Git。
    ///
    /// ```no_run
    /// use checkpoint::CheckpointStore;
    /// use session::{SessionId, SessionLocator, SessionStore, TurnId, WorkspacePath};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let data = tempfile::tempdir()?;
    /// let workspace = tempfile::tempdir()?;
    /// let cwd = WorkspacePath::parse(workspace.path().to_str().ok_or("工作区路径不是 UTF-8")?)?;
    /// let locator = SessionLocator::root(cwd, SessionId::parse("demo")?);
    /// let store = CheckpointStore::new(SessionStore::new(data.path()));
    /// let turn = TurnId::parse(1)?;
    /// let baseline = store.begin_turn(&locator, turn).await?.ok_or("目录重叠")?;
    ///
    /// let file = workspace.path().join("notes.txt");
    /// tokio::fs::write(&file, "draft").await?;
    /// assert!(baseline.finish().await?);
    /// let preview = store.diff_checkpoint(&locator, turn).await?;
    /// assert!(preview.untracked_files.iter().any(|path| path == "notes.txt"));
    ///
    /// store.restore_checkpoint(&locator, turn).await?;
    /// assert!(!tokio::fs::try_exists(&file).await?);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn begin_turn(
        &self,
        locator: &SessionLocator,
        turn_id: TurnId,
    ) -> Result<Option<TurnBaseline>, CheckpointError> {
        let work_tree = Path::new(locator.cwd().as_str());
        let data_dir = self.sessions.data_dir();
        tokio::fs::create_dir_all(data_dir)
            .await
            .map_err(|source| CheckpointError::Io {
                context: "create data dir",
                source,
            })?;
        let exclude_rel = match resolve_data_dir_relation(work_tree, data_dir).await? {
            DataDirRelation::WorkspaceInsideOrEqualDataDir => return Ok(None),
            DataDirRelation::Disjoint => None,
            DataDirRelation::DataDirInsideWorkspace(rel) => Some(rel),
        };
        let git_dir = self.git_dir(locator);
        if !repo_exists(&git_dir).await? {
            init_bare_shadow_repo_atomic(&git_dir).await?;
        }
        let add_args = args_with_worktree_pathspecs(&["add", "-A"], exclude_rel.as_deref());
        run_git(&git_dir, Some(work_tree), &add_args, "add").await?;
        Ok(Some(TurnBaseline {
            git_dir,
            work_tree: work_tree.to_path_buf(),
            turn_id,
            exclude_rel,
        }))
    }

    /// 按回合号升序列出已打标签的快照。尚未建仓时返回空列表。
    pub async fn list_checkpoints(
        &self,
        locator: &SessionLocator,
    ) -> Result<Vec<CheckpointEntry>, CheckpointError> {
        let git_dir = self.git_dir(locator);
        if !repo_exists(&git_dir).await? {
            return Ok(Vec::new());
        }
        let out = run_git(
            &git_dir,
            None,
            &[
                "for-each-ref",
                "--format=%(refname:short)\t%(objectname)\t%(committerdate:unix)",
                "refs/tags",
            ],
            "for-each-ref",
        )
        .await?;

        let mut entries = Vec::new();
        for line in out.lines() {
            let mut parts = line.split('\t');
            let (Some(tag), Some(commit), Some(ts_raw)) =
                (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            let Some(num_str) = tag.strip_prefix(TAG_PREFIX) else {
                continue;
            };
            let Ok(num) = num_str.parse::<u64>() else {
                continue;
            };
            let Ok(turn_id) = TurnId::parse(num) else {
                continue;
            };
            let created_at_secs = ts_raw.trim().parse::<u64>().unwrap_or(0);
            entries.push(CheckpointEntry {
                turn_id,
                commit_id: commit.trim().to_owned(),
                created_at_secs,
            });
        }
        entries.sort_by_key(|e| e.turn_id);
        Ok(entries)
    }

    /// 比较目标标签与当前工作区，并按当前索引另列未跟踪文件。
    ///
    /// 预览不会暂存文件或锁定工作区。快照不可用时返回 [`CheckpointError::NotFound`]。
    pub async fn diff_checkpoint(
        &self,
        locator: &SessionLocator,
        turn_id: TurnId,
    ) -> Result<CheckpointDiff, CheckpointError> {
        let git_dir = self.git_dir(locator);
        let work_tree = Path::new(locator.cwd().as_str());
        let tag_name = format!("{TAG_PREFIX}{turn_id}");

        let exclude_rel =
            match resolve_data_dir_relation(work_tree, self.sessions.data_dir()).await? {
                DataDirRelation::WorkspaceInsideOrEqualDataDir => {
                    return Err(CheckpointError::NotFound(turn_id));
                }
                DataDirRelation::Disjoint => None,
                DataDirRelation::DataDirInsideWorkspace(rel) => Some(rel),
            };

        if !repo_exists(&git_dir).await? || !tag_exists(&git_dir, &tag_name).await? {
            return Err(CheckpointError::NotFound(turn_id));
        }

        let stat_args =
            args_with_worktree_pathspecs(&["diff", "--stat", &tag_name], exclude_rel.as_deref());
        let stat = run_git(&git_dir, Some(work_tree), &stat_args, "diff-stat").await?;
        let diff_args = args_with_worktree_pathspecs(&["diff", &tag_name], exclude_rel.as_deref());
        let (diff, truncated) = run_git_bounded_stdout(
            &git_dir,
            Some(work_tree),
            &diff_args,
            "diff",
            MAX_DIFF_BYTES,
        )
        .await?;
        // 使用 -z 按 NUL 原生记录边界读取路径，完整保留前导/尾随空格与非 ASCII 文件名
        let untracked_args = args_with_worktree_pathspecs(
            &["ls-files", "-z", "--others", "--exclude-standard"],
            exclude_rel.as_deref(),
        );
        let untracked_raw =
            run_git_bytes(&git_dir, Some(work_tree), &untracked_args, "ls-files").await?;
        let untracked_files = parse_nul_delimited_paths(&untracked_raw);

        Ok(CheckpointDiff {
            turn_id,
            stat: stat.trim().to_owned(),
            diff,
            untracked_files,
            truncated,
        })
    }

    /// 将工作区恢复至指定回合开始前，保留其他回合的标签。不会写入会话转录。
    ///
    /// 恢复会覆盖文件，并清理未被忽略的未跟踪文件和目录。操作无法撤销。
    /// 目标不可用时返回 [`CheckpointError::NotFound`]。执行中失败或取消可能留下部分修改。
    pub async fn restore_checkpoint(
        &self,
        locator: &SessionLocator,
        turn_id: TurnId,
    ) -> Result<RestoreSummary, CheckpointError> {
        let git_dir = self.git_dir(locator);
        let work_tree = Path::new(locator.cwd().as_str());
        let tag_name = format!("{TAG_PREFIX}{turn_id}");

        let exclude_rel =
            match resolve_data_dir_relation(work_tree, self.sessions.data_dir()).await? {
                DataDirRelation::WorkspaceInsideOrEqualDataDir => {
                    return Err(CheckpointError::NotFound(turn_id));
                }
                DataDirRelation::Disjoint => None,
                DataDirRelation::DataDirInsideWorkspace(rel) => Some(rel),
            };

        if !repo_exists(&git_dir).await? || !tag_exists(&git_dir, &tag_name).await? {
            return Err(CheckpointError::NotFound(turn_id));
        }

        let commit_id = run_git(
            &git_dir,
            None,
            &["rev-parse", &format!("{tag_name}^{{commit}}")],
            "rev-parse",
        )
        .await?
        .trim()
        .to_owned();

        // read-tree + checkout-index 在空树基线下同样合法返回 0，不会像 checkout -- . 报 pathspec 错误
        run_git(
            &git_dir,
            Some(work_tree),
            &["read-tree", "--reset", "-u", &tag_name],
            "read-tree",
        )
        .await?;
        run_git(
            &git_dir,
            Some(work_tree),
            &["checkout-index", "--all", "--force"],
            "checkout-index",
        )
        .await?;
        // 统一负路径规格不受项目 .gitignore 反向规则（如 !.pagent）覆写，确保嵌套数据目录永不被误删
        let clean_args = args_with_worktree_pathspecs(&["clean", "-fd"], exclude_rel.as_deref());
        run_git(&git_dir, Some(work_tree), &clean_args, "clean").await?;

        Ok(RestoreSummary { turn_id, commit_id })
    }
}

async fn repo_exists(git_dir: &Path) -> Result<bool, CheckpointError> {
    tokio::fs::try_exists(git_dir)
        .await
        .map_err(|source| CheckpointError::Io {
            context: "check shadow git dir",
            source,
        })
}

/// 工作区根目录（`work_tree`）与 `PAgent` 数据根目录（`data_dir`）之间的规范化路径包含关系。
enum DataDirRelation {
    /// 两目录互不包含：可安全对整棵工作区建立、比对与恢复快照。
    Disjoint,
    /// 工作区等于数据目录或位于数据目录内部（`work_tree` ⊆ `data_dir`）：必须整轮跳过快照，防止把全局会话/配置仓库纳入工作区快照或在恢复时覆写。
    WorkspaceInsideOrEqualDataDir,
    /// 数据目录嵌在工作区内部（`data_dir` ⊂ `work_tree`）：允许建立快照，但必须在 Git pathspec 中排除该相对子目录以免转录/锁写入触发伪快照或恢复时被清理。
    DataDirInsideWorkspace(OsString),
}

async fn resolve_data_dir_relation(
    work_tree: &Path,
    data_dir: &Path,
) -> Result<DataDirRelation, CheckpointError> {
    let canon_wt =
        tokio::fs::canonicalize(work_tree)
            .await
            .map_err(|source| CheckpointError::Io {
                context: "canonicalize workspace root",
                source,
            })?;
    let canon_dd =
        tokio::fs::canonicalize(data_dir)
            .await
            .map_err(|source| CheckpointError::Io {
                context: "canonicalize data dir",
                source,
            })?;

    if canon_wt == canon_dd || canon_wt.starts_with(&canon_dd) {
        return Ok(DataDirRelation::WorkspaceInsideOrEqualDataDir);
    }
    if let Ok(rel) = canon_dd.strip_prefix(&canon_wt) {
        let mut joined = OsString::new();
        for comp in rel.components() {
            if let std::path::Component::Normal(seg) = comp {
                if !joined.is_empty() {
                    joined.push("/");
                }
                joined.push(seg);
            }
        }
        if !joined.is_empty() {
            return Ok(DataDirRelation::DataDirInsideWorkspace(joined));
        }
    }
    Ok(DataDirRelation::Disjoint)
}

/// 构造 `add` / `diff` / `ls-files` / `clean` 共用的原生 `OsString` 路径规格，强制排除嵌套数据目录（不受项目 `.gitignore` 覆写）。
fn args_with_worktree_pathspecs(base: &[&str], exclude_rel: Option<&OsStr>) -> Vec<OsString> {
    let mut args: Vec<OsString> = base.iter().map(OsString::from).collect();
    if let Some(rel) = exclude_rel {
        args.push(OsString::from("--"));
        args.push(OsString::from("."));
        let mut spec = OsString::from(":(top,literal,exclude)");
        spec.push(rel);
        args.push(spec);
    }
    args
}

fn parse_nul_delimited_paths(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|&b| b == 0)
        .filter(|entry| !entry.is_empty())
        .map(|entry| String::from_utf8_lossy(entry).into_owned())
        .collect()
}

/// 调用方 future 提前析构时向阻塞建仓工人发出原子取消信号的守卫。
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

async fn init_bare_shadow_repo_atomic(git_dir: &Path) -> Result<(), CheckpointError> {
    let parent = git_dir.parent().ok_or_else(|| CheckpointError::Io {
        context: "resolve checkpoint parent dir",
        source: std::io::Error::other("checkpoint git dir has no parent"),
    })?;
    let parent_owned = parent.to_path_buf();
    let git_dir_owned = git_dir.to_path_buf();
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel_guard = CancelOnDrop(Arc::clone(&cancelled));

    // 取消等待不会停止已启动的阻塞任务，让同一任务负责临时目录的发布和清理。
    tokio::task::spawn_blocking(move || {
        init_and_publish_shadow_repo_sync(&parent_owned, &git_dir_owned, &cancelled)
    })
    .await
    .map_err(|err| CheckpointError::Io {
        context: "join checkpoint repo init worker",
        source: io::Error::other(err),
    })?
}

fn init_and_publish_shadow_repo_sync(
    parent: &Path,
    git_dir: &Path,
    cancelled: &AtomicBool,
) -> Result<(), CheckpointError> {
    fs::create_dir_all(parent).map_err(|source| CheckpointError::Io {
        context: "create checkpoint parent dir",
        source,
    })?;
    let staging = parent.join(format!(".staging-{}", Uuid::new_v4().simple()));

    let outcome = (|| -> Result<(), CheckpointError> {
        run_sync_init_git(
            None,
            &[
                OsStr::new("init"),
                OsStr::new("--bare"),
                staging.as_os_str(),
            ],
            "init",
            cancelled,
        )?;
        for args in [
            ["config", "user.name", "PAgent"],
            ["config", "user.email", "pagent@local"],
            ["config", "core.autocrlf", "false"],
            ["config", "core.quotepath", "false"],
        ] {
            let os_args: [&OsStr; 3] = [
                OsStr::new(args[0]),
                OsStr::new(args[1]),
                OsStr::new(args[2]),
            ];
            run_sync_init_git(Some(&staging), &os_args, "config", cancelled)?;
        }

        if cancelled.load(Ordering::Acquire) {
            return Err(cancelled_init_error());
        }
        // 永远排除用户工作区自带的 .git 目录，防止 Shadow Git 破坏用户仓库
        let info_dir = staging.join("info");
        fs::create_dir_all(&info_dir).map_err(|source| CheckpointError::Io {
            context: "create shadow git info dir",
            source,
        })?;
        fs::write(info_dir.join("exclude"), ".git/\n.git\n").map_err(|source| {
            CheckpointError::Io {
                context: "write shadow git exclude",
                source,
            }
        })?;

        if cancelled.load(Ordering::Acquire) {
            return Err(cancelled_init_error());
        }
        if let Err(source) = fs::rename(&staging, git_dir) {
            if git_dir.exists() {
                remove_dir_tree_readonly_safe(&staging).map_err(|clean_err| {
                    CheckpointError::Io {
                        context: "remove redundant shadow git staging dir",
                        source: clean_err,
                    }
                })?;
                return Ok(());
            }
            return Err(CheckpointError::Io {
                context: "publish shadow git repo",
                source,
            });
        }
        Ok(())
    })();

    if let Err(primary_err) = outcome {
        if let Err(clean_err) = remove_dir_tree_readonly_safe(&staging) {
            return Err(CheckpointError::Io {
                context: "remove failed shadow git staging dir",
                source: clean_err,
            });
        }
        return Err(primary_err);
    }
    Ok(())
}

fn cancelled_init_error() -> CheckpointError {
    CheckpointError::Io {
        context: "checkpoint initialization cancelled",
        source: io::Error::new(ErrorKind::Interrupted, "checkpoint init cancelled"),
    }
}

fn run_sync_init_git(
    git_dir: Option<&Path>,
    args: &[&OsStr],
    op: &'static str,
    cancelled: &AtomicBool,
) -> Result<(), CheckpointError> {
    if cancelled.load(Ordering::Acquire) {
        return Err(cancelled_init_error());
    }
    let mut cmd = std::process::Command::new("git");
    if let Some(dir) = git_dir {
        cmd.arg("--git-dir").arg(dir);
    }
    let output = cmd
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .output()
        .map_err(|source| CheckpointError::Io {
            context: op,
            source,
        })?;
    if cancelled.load(Ordering::Acquire) {
        return Err(cancelled_init_error());
    }
    if !output.status.success() {
        return Err(CheckpointError::GitFailed {
            op,
            code: output.status.code().unwrap_or(1),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(())
}

async fn tag_exists(git_dir: &Path, tag_name: &str) -> Result<bool, CheckpointError> {
    let ref_name = format!("refs/tags/{tag_name}");
    let output = Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["show-ref", "--verify", "--quiet", &ref_name])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|source| CheckpointError::Io {
            context: "spawn git show-ref",
            source,
        })?;
    if output.status.success() {
        return Ok(true);
    }
    // git show-ref --verify 返回退出码 1 表示目标 ref 不存在，其他退出码属致命仓库错误
    if output.status.code() == Some(1) {
        return Ok(false);
    }
    Err(CheckpointError::GitFailed {
        op: "show-ref",
        code: output.status.code().unwrap_or(128),
        stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    })
}

async fn workspace_changed_since_index(
    git_dir: &Path,
    work_tree: &Path,
    exclude_rel: Option<&OsStr>,
) -> Result<bool, CheckpointError> {
    let diff_args = args_with_worktree_pathspecs(&["diff", "--quiet"], exclude_rel);
    let diff = build_git_command(git_dir, Some(work_tree), &diff_args)
        .output()
        .await
        .map_err(|source| CheckpointError::Io {
            context: "diff-quiet",
            source,
        })?;
    if diff.status.code() == Some(1) {
        return Ok(true);
    }
    if !diff.status.success() {
        return Err(CheckpointError::GitFailed {
            op: "diff-quiet",
            code: diff.status.code().unwrap_or(128),
            stderr: String::from_utf8_lossy(&diff.stderr).trim().to_owned(),
        });
    }
    let untracked_args = args_with_worktree_pathspecs(
        &["ls-files", "-z", "--others", "--exclude-standard"],
        exclude_rel,
    );
    let untracked = run_git_bytes(git_dir, Some(work_tree), &untracked_args, "ls-files").await?;
    Ok(!untracked.is_empty())
}

fn build_git_command<S: AsRef<OsStr>>(
    git_dir: &Path,
    work_tree: Option<&Path>,
    args: &[S],
) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("--git-dir").arg(git_dir);
    if let Some(wt) = work_tree {
        cmd.arg("--work-tree").arg(wt);
        // 显式锚定工作区根目录，防止守护进程位于子目录时触发 git prefix 漏操作
        cmd.current_dir(wt);
    }
    cmd.args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    cmd
}

async fn run_git_bytes<S: AsRef<OsStr>>(
    git_dir: &Path,
    work_tree: Option<&Path>,
    args: &[S],
    op: &'static str,
) -> Result<Vec<u8>, CheckpointError> {
    let output = build_git_command(git_dir, work_tree, args)
        .output()
        .await
        .map_err(|source| CheckpointError::Io {
            context: op,
            source,
        })?;
    if !output.status.success() {
        return Err(CheckpointError::GitFailed {
            op,
            code: output.status.code().unwrap_or(1),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(output.stdout)
}

async fn run_git<S: AsRef<OsStr>>(
    git_dir: &Path,
    work_tree: Option<&Path>,
    args: &[S],
    op: &'static str,
) -> Result<String, CheckpointError> {
    let stdout = run_git_bytes(git_dir, work_tree, args, op).await?;
    Ok(String::from_utf8_lossy(&stdout).into_owned())
}

async fn run_git_bounded_stdout<S: AsRef<OsStr>>(
    git_dir: &Path,
    work_tree: Option<&Path>,
    args: &[S],
    op: &'static str,
    max_bytes: usize,
) -> Result<(String, bool), CheckpointError> {
    let mut child = build_git_command(git_dir, work_tree, args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|source| CheckpointError::Io {
            context: op,
            source,
        })?;

    let stdout = child.stdout.take().ok_or_else(|| CheckpointError::Io {
        context: op,
        source: std::io::Error::other("missing piped stdout"),
    })?;
    let stderr = child.stderr.take().ok_or_else(|| CheckpointError::Io {
        context: op,
        source: std::io::Error::other("missing piped stderr"),
    })?;

    // 并发排空 stdout 与 stderr，防止 Windows 4 KiB 管道写满导致子进程与父进程双向死锁
    let (stdout_res, err_buf) = tokio::join!(
        read_bounded_stdout(stdout, &mut child, op, max_bytes),
        drain_stderr_bounded(stderr, 8192)
    );
    let (out_buf, truncated) = stdout_res?;
    let status = child.wait().await.map_err(|source| CheckpointError::Io {
        context: op,
        source,
    })?;

    if !truncated && !status.success() {
        return Err(CheckpointError::GitFailed {
            op,
            code: status.code().unwrap_or(1),
            stderr: String::from_utf8_lossy(&err_buf).trim().to_owned(),
        });
    }

    let text = decode_utf8_prefix(out_buf);
    if truncated {
        Ok((format!("{text}\n... [diff truncated]"), true))
    } else {
        Ok((text, false))
    }
}

async fn read_bounded_stdout(
    mut stdout: tokio::process::ChildStdout,
    child: &mut tokio::process::Child,
    op: &'static str,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool), CheckpointError> {
    let mut out_buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        let n = match stdout.read(&mut chunk).await {
            Ok(n) => n,
            Err(source) => {
                drop(child.kill().await);
                return Err(CheckpointError::Io {
                    context: op,
                    source,
                });
            }
        };
        if n == 0 {
            break;
        }
        let remaining = max_bytes.saturating_sub(out_buf.len());
        if n > remaining {
            if let Some(slice) = chunk.get(..remaining) {
                out_buf.extend_from_slice(slice);
            }
            truncated = true;
            // 已达有界上限立即终止子进程，防止大 diff OOM
            drop(child.kill().await);
            break;
        }
        if let Some(slice) = chunk.get(..n) {
            out_buf.extend_from_slice(slice);
        }
    }
    Ok((out_buf, truncated))
}

async fn drain_stderr_bounded(mut stderr: tokio::process::ChildStderr, max_keep: usize) -> Vec<u8> {
    let mut err_buf = Vec::new();
    let mut chunk = [0u8; 4096];
    while let Ok(n) = stderr.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        let remaining = max_keep.saturating_sub(err_buf.len());
        if remaining > 0 {
            let take = n.min(remaining);
            if let Some(slice) = chunk.get(..take) {
                err_buf.extend_from_slice(slice);
            }
        }
    }
    err_buf
}

fn decode_utf8_prefix(bytes: Vec<u8>) -> String {
    match String::from_utf8(bytes) {
        Ok(valid) => valid,
        Err(err) => {
            let utf8_err = err.utf8_error();
            let valid_up_to = utf8_err.valid_up_to();
            let trailing_incomplete = utf8_err.error_len().is_none();
            let mut raw = err.into_bytes();
            if trailing_incomplete && raw.len().saturating_sub(valid_up_to) <= 3 {
                raw.truncate(valid_up_to);
                String::from_utf8(raw).unwrap_or_default()
            } else {
                String::from_utf8_lossy(&raw).into_owned()
            }
        }
    }
}

fn remove_dir_tree_readonly_safe(root: &Path) -> io::Result<()> {
    match fs::remove_dir_all(root) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => {
            clear_readonly_recursive(root);
            match fs::remove_dir_all(root) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err),
            }
        }
    }
}

#[expect(
    clippy::permissions_set_readonly_false,
    reason = "Windows 下 Git pack 对象文件默认带只读位，删除会话 Shadow Git 仓库前必须清除只读属性"
)]
fn clear_readonly_recursive(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    let mut perms = meta.permissions();
    if perms.readonly() {
        perms.set_readonly(false);
        drop(fs::set_permissions(path, perms));
    }
    if meta.file_type().is_dir()
        && let Ok(entries) = fs::read_dir(path)
    {
        for entry in entries.flatten() {
            clear_readonly_recursive(&entry.path());
        }
    }
}
