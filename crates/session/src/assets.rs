//! 媒体资产魔数嗅探、SHA-256 内容寻址无覆盖去重落盘与读取。

use std::{
    fs,
    io::{self, Write},
    path::Path,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::{
    error::SessionError,
    ids::{AssetId, WorkspacePath},
    paths::{asset_file_path, assets_dir, encode_lower_hex},
    record::StoredMediaPart,
};

const MAX_ASSET_BYTES: usize = 20 * 1024 * 1024;

/// 待物化的原始媒体二进制载荷。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncomingMedia {
    /// 原始字节数据。
    pub bytes: Vec<u8>,
    /// 可选原始文件名。
    pub filename: Option<String>,
}

/// 从磁盘读取出的媒体资产二进制内容。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssetData {
    /// 资产标识。
    pub asset_id: AssetId,
    /// 经嗅探确认的 MIME 类型。
    pub mime_type: String,
    /// 原始字节内容。
    pub bytes: Vec<u8>,
}

impl AssetData {
    /// 编码为标准 Base64 字符串（供多模态模型输入投影使用）。
    #[must_use]
    pub fn to_base64(&self) -> String {
        STANDARD.encode(&self.bytes)
    }
}

pub(crate) fn sniff_mime_type(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.len() >= 8 && bytes.get(..8) == Some(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A])
    {
        return Some(("image/png", "png"));
    }
    if bytes.len() >= 3 && bytes.get(..3) == Some(&[0xFF, 0xD8, 0xFF]) {
        return Some(("image/jpeg", "jpg"));
    }
    if bytes.len() >= 6 && (bytes.get(..6) == Some(b"GIF87a") || bytes.get(..6) == Some(b"GIF89a"))
    {
        return Some(("image/gif", "gif"));
    }
    if bytes.len() >= 12 && bytes.get(..4) == Some(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        return Some(("image/webp", "webp"));
    }
    if bytes.len() >= 12 && bytes.get(..4) == Some(b"RIFF") && bytes.get(8..12) == Some(b"WAVE") {
        return Some(("audio/wav", "wav"));
    }
    if bytes.len() >= 4 && bytes.get(..4) == Some(b"OggS") {
        return Some(("audio/ogg", "ogg"));
    }
    if bytes.len() >= 4 && bytes.get(..4) == Some(b"fLaC") {
        return Some(("audio/flac", "flac"));
    }
    if bytes.len() >= 3 && bytes.get(..3) == Some(b"ID3") {
        return Some(("audio/mpeg", "mp3"));
    }
    // 严格匹配 MPEG Layer III 帧同步头，避免将 UTF-16 LE BOM (0xFF 0xFE) 误判为 MP3
    if bytes.len() >= 2
        && bytes.first() == Some(&0xFF)
        && bytes
            .get(1)
            .is_some_and(|b| b & 0xE0 == 0xE0 && b & 0x18 != 0x08 && b & 0x06 == 0x02)
    {
        return Some(("audio/mpeg", "mp3"));
    }
    None
}

pub(crate) fn materialize_media(
    data_dir: &Path,
    cwd: &WorkspacePath,
    media: &IncomingMedia,
) -> Result<StoredMediaPart, SessionError> {
    if media.bytes.is_empty() {
        return Err(SessionError::UnsupportedMedia {
            reason: "media payload is empty".to_owned(),
        });
    }
    if media.bytes.len() > MAX_ASSET_BYTES {
        return Err(SessionError::UnsupportedMedia {
            reason: format!("media payload exceeds {MAX_ASSET_BYTES} bytes limit"),
        });
    }
    let Some((mime, ext)) = sniff_mime_type(&media.bytes) else {
        return Err(SessionError::UnsupportedMedia {
            reason: "unrecognized media magic bytes".to_owned(),
        });
    };

    let digest = Sha256::digest(&media.bytes);
    let hex = encode_lower_hex(&digest);
    let asset_id = AssetId::parse(&hex)?;
    let dir = assets_dir(data_dir, cwd);
    let path = asset_file_path(data_dir, cwd, &asset_id, ext);

    if !path.exists() {
        if let Err(source) = fs::create_dir_all(&dir) {
            return Err(SessionError::Io { path: dir, source });
        }
        write_bytes_noclobber(&dir, &path, &media.bytes)?;
    }

    Ok(StoredMediaPart {
        asset: asset_id,
        mime_type: mime.to_owned(),
        bytes: u64::try_from(media.bytes.len()).unwrap_or(u64::MAX),
        filename: media.filename.clone(),
    })
}

pub(crate) fn load_asset(
    data_dir: &Path,
    cwd: &WorkspacePath,
    asset_id: &AssetId,
) -> Result<AssetData, SessionError> {
    let dir = assets_dir(data_dir, cwd);
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(SessionError::AssetNotFound {
                asset_id: asset_id.as_str().to_owned(),
            });
        }
        Err(source) => return Err(SessionError::Io { path: dir, source }),
    };

    let prefix = format!("{}.", asset_id.as_str());
    for entry_res in entries {
        let entry = match entry_res {
            Ok(entry) => entry,
            Err(source) => return Err(SessionError::Io { path: dir, source }),
        };
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if !name.starts_with(&prefix) {
            continue;
        }
        let path = entry.path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(source) => return Err(SessionError::Io { path, source }),
        };
        let mime_type = sniff_mime_type(&bytes)
            .map_or("application/octet-stream", |(mime, _)| mime)
            .to_owned();
        return Ok(AssetData {
            asset_id: asset_id.clone(),
            mime_type,
            bytes,
        });
    }

    Err(SessionError::AssetNotFound {
        asset_id: asset_id.as_str().to_owned(),
    })
}

fn write_bytes_noclobber(dir: &Path, path: &Path, bytes: &[u8]) -> Result<(), SessionError> {
    let mut temp = NamedTempFile::new_in(dir).map_err(|source| SessionError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    temp.write_all(bytes).map_err(|source| SessionError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    temp.as_file()
        .sync_all()
        .map_err(|source| SessionError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    // 内容寻址资产不可变：并发写冲突返回 AlreadyExists 视为幂等去重成功
    match temp.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(SessionError::Io {
            path: path.to_path_buf(),
            source: err.error,
        }),
    }
}
