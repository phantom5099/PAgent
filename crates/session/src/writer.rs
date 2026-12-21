//! 回合期排他会话写句柄（对旁路 `.lock` 文件持 OS `File::try_lock`，避免 Windows 强制锁阻塞并发只读）。

use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use crate::{
    error::SessionError,
    ids::SessionId,
    reader::{FileFingerprint, fingerprint_from_metadata},
    record::TranscriptRecord,
};

/// 持有目标会话旁路 `.lock` 排他 OS 文件锁的写句柄（析构时先关数据文件再释放锁，空闲零锁）。
#[derive(Debug)]
pub struct SessionWriter {
    path: PathBuf,
    // 声明顺序保证析构时先关闭数据句柄再释放旁路锁，避免其他写者提前抢锁
    file: File,
    _lock_file: File,
    needs_separator: bool,
}

impl SessionWriter {
    pub(crate) fn open_existing(
        data_path: PathBuf,
        lock_path: &Path,
        session_id: &SessionId,
    ) -> Result<Self, SessionError> {
        if !data_path.is_file() {
            return Err(SessionError::NotFound {
                session_id: session_id.as_str().to_owned(),
            });
        }

        let lock_file = try_lock_sidecar(lock_path, session_id)?;
        Self::from_locked_path(data_path, lock_file, session_id)
    }

    pub(crate) fn from_locked_path(
        data_path: PathBuf,
        lock_file: File,
        session_id: &SessionId,
    ) -> Result<Self, SessionError> {
        let mut file = match OpenOptions::new().read(true).append(true).open(&data_path) {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(SessionError::NotFound {
                    session_id: session_id.as_str().to_owned(),
                });
            }
            Err(source) => {
                return Err(SessionError::Io {
                    path: data_path,
                    source,
                });
            }
        };

        let needs_separator = needs_separator(&mut file).map_err(|source| SessionError::Io {
            path: data_path.clone(),
            source,
        })?;
        Ok(Self {
            path: data_path,
            file,
            _lock_file: lock_file,
            needs_separator,
        })
    }

    /// 追加一条 JSONL 转录记录并刷新到操作系统页缓存。
    pub fn append(&mut self, record: &TranscriptRecord) -> Result<(), SessionError> {
        self.append_batch(std::slice::from_ref(record))
    }

    /// 向已结束的回合补写记录。中断时留在队尾的来信应先于这次追加被读到。
    pub fn append_after_turn(&mut self, record: &TranscriptRecord) -> Result<(), SessionError> {
        let boundary = record
            .turn_id()
            .map(|turn_id| TranscriptRecord::InboxObserved { turn_id });
        self.write_records(boundary.iter().chain([record]))
    }

    /// 先编码整批记录，再顺序追加并刷新。空批次不会修改文件。
    ///
    /// 编码失败时尚未写入。I/O 失败时文件中可能已有部分内容，不能假定可安全重放整批。
    pub fn append_batch(&mut self, records: &[TranscriptRecord]) -> Result<(), SessionError> {
        if records.is_empty() {
            return Ok(());
        }
        self.write_records(records)
    }

    fn write_records<'a>(
        &mut self,
        records: impl IntoIterator<Item = &'a TranscriptRecord>,
    ) -> Result<(), SessionError> {
        let mut lines = Vec::new();
        // 完整末行可以没有换行符。分隔符随首批新记录提交，单独开锁不改动历史。
        if self.needs_separator {
            lines.push(b'\n');
        }
        for record in records {
            serde_json::to_writer(&mut lines, record).map_err(|err| SessionError::Codec {
                path: self.path.clone(),
                source: Box::new(err),
            })?;
            lines.push(b'\n');
        }
        self.file
            .write_all(&lines)
            .and_then(|()| self.file.flush())
            .map_err(|source| SessionError::Io {
                path: self.path.clone(),
                source,
            })?;
        self.needs_separator = false;
        Ok(())
    }

    /// 在仍持有旁路排他锁期间直接读取同一句柄的文件指纹，消除先释锁再 `stat` 的竞态窗口。
    pub fn fingerprint(&self) -> Result<FileFingerprint, SessionError> {
        let meta = self.file.metadata().map_err(|source| SessionError::Io {
            path: self.path.clone(),
            source,
        })?;
        Ok(fingerprint_from_metadata(&meta))
    }
}

fn needs_separator(file: &mut File) -> io::Result<bool> {
    if file.metadata()?.len() == 0 {
        return Ok(false);
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0];
    file.read_exact(&mut last)?;
    Ok(last[0] != b'\n')
}

pub(crate) fn try_lock_sidecar(
    lock_path: &Path,
    session_id: &SessionId,
) -> Result<File, SessionError> {
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|source| SessionError::Io {
            path: lock_path.to_path_buf(),
            source,
        })?;

    match lock_file.try_lock() {
        Ok(()) => Ok(lock_file),
        Err(TryLockError::WouldBlock) => Err(SessionError::WriterLocked {
            session_id: session_id.as_str().to_owned(),
        }),
        Err(TryLockError::Error(source)) => Err(SessionError::Io {
            path: lock_path.to_path_buf(),
            source,
        }),
    }
}
