//! `server.lock` 单守护进程排他锁与 `server.json` 原子租约（不可拆散组合守卫，确保先删租约再放锁）。

use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, ErrorKind, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

pub(crate) const SERVER_LOCK_FILE: &str = "server.lock";
pub(crate) const SERVER_INFO_FILE: &str = "server.json";

#[derive(Debug)]
pub(crate) enum LockError {
    AlreadyLocked {
        lock_path: PathBuf,
    },
    Io {
        lock_path: PathBuf,
        source: io::Error,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerInfo {
    pub(crate) pid: u32,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) started_at: String,
}

#[derive(Debug)]
pub(crate) struct DaemonLock {
    _file: File,
}

impl DaemonLock {
    pub(crate) fn acquire(data_dir: &Path) -> Result<Self, LockError> {
        let lock_path = data_dir.join(SERVER_LOCK_FILE);
        if let Err(source) = fs::create_dir_all(data_dir) {
            return Err(LockError::Io { lock_path, source });
        }
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
        {
            Ok(file) => file,
            Err(source) => return Err(LockError::Io { lock_path, source }),
        };
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(LockError::AlreadyLocked { lock_path }),
            Err(TryLockError::Error(source)) => Err(LockError::Io { lock_path, source }),
        }
    }
}

#[derive(Debug)]
struct ServerLease {
    path: PathBuf,
    expected: ServerInfo,
}

impl ServerLease {
    fn acquire(data_dir: &Path, local_addr: SocketAddr) -> io::Result<Self> {
        let path = data_dir.join(SERVER_INFO_FILE);
        let expected = ServerInfo {
            pid: process::id(),
            host: local_addr.ip().to_string(),
            port: local_addr.port(),
            started_at: format_utc_now(),
        };
        let json = serde_json::to_string_pretty(&expected).map_err(io::Error::other)?;
        write_text_atomic(&path, &json)?;
        Ok(Self { path, expected })
    }
}

impl Drop for ServerLease {
    fn drop(&mut self) {
        let raw = match fs::read_to_string(&self.path) {
            Ok(content) => content,
            Err(err) if err.kind() == ErrorKind::NotFound => return,
            Err(err) => {
                tracing::warn!(
                    module = "server",
                    path = %self.path.display(),
                    error = %err,
                    "failed to read server.json during lease cleanup"
                );
                return;
            }
        };

        if let Ok(actual) = serde_json::from_str::<ServerInfo>(&raw)
            && actual == self.expected
            && let Err(err) = fs::remove_file(&self.path)
            && err.kind() != ErrorKind::NotFound
        {
            tracing::warn!(
                module = "server",
                path = %self.path.display(),
                error = %err,
                "failed to remove server.json during lease cleanup"
            );
        }
    }
}

/// 字段按声明顺序释放。必须在仍持锁时核对并清理本次租约，避免误删接任服务写入的地址。
#[derive(Debug)]
pub(crate) struct LeaseGuard {
    _lease: ServerLease,
    _daemon_lock: DaemonLock,
}

impl LeaseGuard {
    /// 消费已获取的 [`DaemonLock`] 并在持锁状态下原子落盘 `server.json`（落盘失败则立即释放守护锁并返回错误，绝不静默降级）。
    pub(crate) fn persist(
        daemon_lock: DaemonLock,
        data_dir: &Path,
        local_addr: SocketAddr,
    ) -> io::Result<Self> {
        let lease = ServerLease::acquire(data_dir, local_addr)?;
        Ok(Self {
            _lease: lease,
            _daemon_lock: daemon_lock,
        })
    }
}

fn write_text_atomic(path: &Path, content: &str) -> io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut temp = NamedTempFile::new_in(parent)?;
    temp.write_all(content.as_bytes())?;
    temp.as_file().sync_all()?;
    temp.persist(path).map_err(|err| err.error)?;
    Ok(())
}

fn format_utc_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    format_unix_secs_utc(secs)
}

pub(crate) fn format_unix_secs_utc(unix_secs: u64) -> String {
    let days = i64::try_from(unix_secs / 86_400).unwrap_or(0);
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant civil-from-days 算法：零外部依赖换算公历年月日
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}
