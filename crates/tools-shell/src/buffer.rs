//! 缓存最近的命令输出，按需写入和清理完整日志。独立保存标准错误，供沙箱推测退出原因。

use std::{
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

/// 内存环形缓冲上限（256 KiB）。
pub(crate) const RING_CAPACITY_BYTES: usize = 256 * 1024;
/// 返回给模型的内联文本截断上限（16 KiB）。
pub(crate) const INLINE_LIMIT_BYTES: usize = 16 * 1024;
/// 单独留存用于沙箱退出归因的 `stderr` 缓冲上限（32 KiB）。
const STDERR_ATTRIBUTION_LIMIT_BYTES: usize = 32 * 1024;

/// 尚未移交会话级托管表的临时溢出文件所有权句柄：
/// 若未经 [`Self::into_retained_path`] 移交即被丢弃（取消、超时、写入失败或外部直接丢弃 Future），自动在非异步线程删除该文件并清理空父目录。
struct TempSpill(PathBuf);

impl TempSpill {
    fn path(&self) -> &Path {
        &self.0
    }

    fn into_retained_path(mut self) -> PathBuf {
        std::mem::take(&mut self.0)
    }
}

impl Drop for TempSpill {
    fn drop(&mut self) {
        if self.0.as_os_str().is_empty() {
            return;
        }
        let path = std::mem::take(&mut self.0);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            drop(handle.spawn_blocking(move || remove_owned_file_and_prune_empty_parent(&path)));
        } else {
            remove_owned_file_and_prune_empty_parent(&path);
        }
    }
}

/// 区分尚未落盘、临时持有和已移交的日志，避免取消后遗留文件或误删保留日志。
enum SpillState {
    /// 尚未达到 `16 KiB` 阈值，磁盘尚未创建目录或文件。
    Unspilled { target: PathBuf },
    /// 已在磁盘创建文件并流式写入（字段顺序保证替换或析构时先关闭 `file` 句柄，再由 `temp` 清理未移交文件）。
    Writing { file: File, temp: TempSpill },
    /// 子进程输出已刷盘关闭，等待移交会话级保留（若未移交即析构，由 `temp` 自动回收磁盘文件）。
    Flushed { temp: TempSpill },
    /// 已移交会话级溢出表保留（析构时保留磁盘文件，由会话关闭或管理器析构统一回收）。
    Retained { path: PathBuf },
    /// 已禁用或写入失败（后续输出永不建文件，亦不谎报完整日志路径）。
    Disabled,
}

/// 输出流来源分类（区分 `stdout` 与 `stderr`，确保退出归因仅扫 `stderr`）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OutputStream {
    Stdout,
    Stderr,
}

/// 支持尾截断、独立 `stderr` 归因缓冲与闭合溢出落盘的环形缓冲区。
pub(crate) struct OutputBuffer {
    ring: VecDeque<u8>,
    stderr_ring: VecDeque<u8>,
    total_bytes: usize,
    spill: SpillState,
}

impl OutputBuffer {
    pub(crate) fn new(spill_target: PathBuf) -> Self {
        Self {
            ring: VecDeque::with_capacity(INLINE_LIMIT_BYTES.min(4096)),
            stderr_ring: VecDeque::new(),
            total_bytes: 0,
            spill: SpillState::Unspilled {
                target: spill_target,
            },
        }
    }

    /// 写入新一批子进程输出字节；总量超过 `16 KiB` 时一次性转入 `Writing` 溢出落盘，内存保留最近 `256 KiB`。
    pub(crate) fn push_bytes(&mut self, stream: OutputStream, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        self.total_bytes = self.total_bytes.saturating_add(data.len());
        self.write_to_spill(data);
        push_bounded(&mut self.ring, data, RING_CAPACITY_BYTES);
        if stream == OutputStream::Stderr {
            push_bounded(&mut self.stderr_ring, data, STDERR_ATTRIBUTION_LIMIT_BYTES);
        }
    }

    /// 子进程结束后刷盘并关闭溢出文件句柄（`Writing -> Flushed`），释放 OS 文件描述符。
    pub(crate) fn finalize_spill(&mut self) {
        let prev = std::mem::replace(&mut self.spill, SpillState::Disabled);
        self.spill = match prev {
            SpillState::Writing { mut file, temp } => {
                if file.flush().is_ok() {
                    drop(file);
                    SpillState::Flushed { temp }
                } else {
                    drop(file);
                    drop(temp);
                    SpillState::Disabled
                }
            }
            SpillState::Unspilled { target } => SpillState::Unspilled { target },
            SpillState::Flushed { temp } => SpillState::Flushed { temp },
            SpillState::Retained { path } => SpillState::Retained { path },
            SpillState::Disabled => SpillState::Disabled,
        };
    }

    /// 将已落盘的临时溢出文件转为会话级保留状态并返回路径（供前台正常收尾或后台显式 `stop_job` 移交托管表）。
    pub(crate) fn take_spill_for_retention(&mut self) -> Option<PathBuf> {
        let prev = std::mem::replace(&mut self.spill, SpillState::Disabled);
        match prev {
            SpillState::Flushed { temp } => {
                let path = temp.into_retained_path();
                self.spill = SpillState::Retained { path: path.clone() };
                Some(path)
            }
            SpillState::Writing { mut file, temp } => {
                if file.flush().is_ok() {
                    drop(file);
                    let path = temp.into_retained_path();
                    self.spill = SpillState::Retained { path: path.clone() };
                    Some(path)
                } else {
                    drop(file);
                    drop(temp);
                    self.spill = SpillState::Disabled;
                    None
                }
            }
            SpillState::Retained { path } => {
                self.spill = SpillState::Retained { path: path.clone() };
                Some(path)
            }
            SpillState::Unspilled { target } => {
                self.spill = SpillState::Unspilled { target };
                None
            }
            SpillState::Disabled => None,
        }
    }

    /// 立即关闭已打开的溢出文件句柄并永久禁止后续迟到建目录/建文件（未移交的临时溢出文件由 [`TempSpill`] 自动清理）。
    pub(crate) fn close_and_disable_spill(&mut self) {
        self.spill = SpillState::Disabled;
    }

    /// 供同步/阻塞回收线程调用：关闭文件句柄、永久禁用后续溢出，并取出已建文件路径以便在 `collector.join()` 后原地同步删除。
    pub(crate) fn disable_and_take_spill_path(&mut self) -> Option<PathBuf> {
        let prev = std::mem::replace(&mut self.spill, SpillState::Disabled);
        match prev {
            SpillState::Writing { file, temp } => {
                drop(file);
                Some(temp.into_retained_path())
            }
            SpillState::Flushed { temp } => Some(temp.into_retained_path()),
            SpillState::Retained { path } => Some(path),
            SpillState::Unspilled { .. } | SpillState::Disabled => None,
        }
    }

    /// 导出仅供退出归因使用的 `stderr` 文本（严禁混入 `stdout` 误触发沙箱判定）。
    pub(crate) fn stderr_utf8(&self) -> String {
        let bytes: Vec<u8> = self.stderr_ring.iter().copied().collect();
        decode_utf8_skipping_broken_prefix(&bytes)
    }

    /// 导出最近 `16 KiB` UTF-8 安全快照与有效完整溢出文件路径。
    pub(crate) fn inline_tail_snapshot(&self) -> (String, Option<&Path>, usize) {
        let len = self.ring.len();
        let skip = len.saturating_sub(INLINE_LIMIT_BYTES);
        let bytes: Vec<u8> = self.ring.iter().skip(skip).copied().collect();
        let text = decode_utf8_skipping_broken_prefix(&bytes);
        let spill_path = match &self.spill {
            SpillState::Writing { temp, .. } | SpillState::Flushed { temp } => Some(temp.path()),
            SpillState::Retained { path } => Some(path.as_path()),
            SpillState::Unspilled { .. } | SpillState::Disabled => None,
        };
        (text, spill_path, self.total_bytes)
    }

    fn write_to_spill(&mut self, data: &[u8]) {
        if self.total_bytes <= INLINE_LIMIT_BYTES {
            return;
        }
        match &mut self.spill {
            SpillState::Unspilled { .. } => {
                let SpillState::Unspilled { target } =
                    std::mem::replace(&mut self.spill, SpillState::Disabled)
                else {
                    return;
                };
                self.spill = open_and_seed_spill(target, &self.ring, data);
            }
            SpillState::Writing { file, .. } => {
                if file.write_all(data).is_err() {
                    self.spill = SpillState::Disabled;
                }
            }
            SpillState::Flushed { .. } | SpillState::Retained { .. } | SpillState::Disabled => {}
        }
    }
}

fn open_and_seed_spill(target: PathBuf, prior_ring: &VecDeque<u8>, data: &[u8]) -> SpillState {
    if let Some(parent) = target.parent()
        && fs::create_dir_all(parent).is_err()
    {
        return SpillState::Disabled;
    }
    let Ok(mut file) = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&target)
    else {
        return SpillState::Disabled;
    };
    let temp = TempSpill(target);
    let (s1, s2) = prior_ring.as_slices();
    if file.write_all(s1).is_ok() && file.write_all(s2).is_ok() && file.write_all(data).is_ok() {
        SpillState::Writing { file, temp }
    } else {
        drop(file);
        drop(temp);
        SpillState::Disabled
    }
}

fn push_bounded(ring: &mut VecDeque<u8>, data: &[u8], capacity: usize) {
    if data.len() >= capacity {
        ring.clear();
        let start = data.len() - capacity;
        if let Some(tail) = data.get(start..) {
            ring.extend(tail.iter().copied());
        }
        return;
    }
    let excess = (ring.len() + data.len()).saturating_sub(capacity);
    if excess > 0 {
        ring.drain(..excess);
    }
    ring.extend(data.iter().copied());
}

fn decode_utf8_skipping_broken_prefix(bytes: &[u8]) -> String {
    let mut start = 0usize;
    while start < bytes.len() && start < 3 {
        let Some(&b) = bytes.get(start) else {
            break;
        };
        if (b & 0b1100_0000) == 0b1000_0000 {
            start += 1;
        } else {
            break;
        }
    }
    let slice = bytes.get(start..).unwrap_or(bytes);
    String::from_utf8_lossy(slice).into_owned()
}

/// 同步删除调用方持有的日志，父目录为空时才移除，避免影响其他任务。
pub(super) fn remove_owned_file_and_prune_empty_parent(file: &Path) {
    if let Err(err) = fs::remove_file(file)
        && err.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!(
            module = "tools-shell",
            path = %file.display(),
            error = %err,
            "failed to remove owned shell spill log"
        );
    }
    if let Some(parent) = file.parent() {
        drop(fs::remove_dir(parent));
    }
}
