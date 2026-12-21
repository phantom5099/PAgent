//! 根据原始字节识别音频容器，避免依赖外部提供的文件后缀和媒体类型。

use crate::error::TranscriptionError;

/// 单次语音转写允许的最大音频字节数（25 MiB）。
pub(crate) const MAX_AUDIO_BYTES: usize = 25 * 1024 * 1024;

/// 经二进制魔数嗅探识别出的闭合音频格式枚举。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AudioFormat {
    /// RIFF WAVE (`audio/wav`)。
    Wav,
    /// MPEG Audio Layer III (`audio/mpeg`)。
    Mp3,
    /// Ogg 容器 (`audio/ogg`)。
    Ogg,
    /// FLAC 无损音频 (`audio/flac`)。
    Flac,
    /// ISO Base Media / M4A / MP4 (`audio/mp4`)。
    Mp4,
    /// Matroska / `WebM` (`audio/webm`)。
    Webm,
}

impl AudioFormat {
    pub(crate) const fn mime_type(self) -> &'static str {
        match self {
            Self::Wav => "audio/wav",
            Self::Mp3 => "audio/mpeg",
            Self::Ogg => "audio/ogg",
            Self::Flac => "audio/flac",
            Self::Mp4 => "audio/mp4",
            Self::Webm => "audio/webm",
        }
    }

    pub(crate) const fn filename(self) -> &'static str {
        match self {
            Self::Wav => "audio.wav",
            Self::Mp3 => "audio.mp3",
            Self::Ogg => "audio.ogg",
            Self::Flac => "audio.flac",
            Self::Mp4 => "audio.m4a",
            Self::Webm => "audio.webm",
        }
    }
}

/// 已通过通用大小和文件头检查的音频。服务仍会检查驱动支持的格式和大小。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedAudio {
    bytes: Vec<u8>,
    format: AudioFormat,
}

impl ValidatedAudio {
    /// 接管解码后的原始字节，识别 WAV、Ogg、FLAC、WebM、MP3 和 MP4/M4A 文件头。
    ///
    /// 空输入返回 [`TranscriptionError::InvalidInput`]，超过 25 MiB 返回
    /// [`TranscriptionError::PayloadTooLarge`]，无法识别时返回 [`TranscriptionError::UnsupportedFormat`]。
    /// 这里只读取文件头，不解码音轨，无法保证内容完整或可转写。
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, TranscriptionError> {
        if bytes.is_empty() {
            return Err(TranscriptionError::InvalidInput {
                reason: "audio payload must be non-empty".to_owned(),
            });
        }
        if bytes.len() > MAX_AUDIO_BYTES {
            return Err(TranscriptionError::PayloadTooLarge {
                bytes: bytes.len(),
                max_bytes: MAX_AUDIO_BYTES,
            });
        }
        let format = sniff_audio_format(&bytes).ok_or(TranscriptionError::UnsupportedFormat)?;
        Ok(Self { bytes, format })
    }

    pub(crate) const fn format(&self) -> AudioFormat {
        self.format
    }

    pub(crate) const fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

fn sniff_audio_format(bytes: &[u8]) -> Option<AudioFormat> {
    if let [
        b'R',
        b'I',
        b'F',
        b'F',
        _,
        _,
        _,
        _,
        b'W',
        b'A',
        b'V',
        b'E',
        ..,
    ] = bytes
    {
        return Some(AudioFormat::Wav);
    }
    if bytes.starts_with(b"OggS") {
        return Some(AudioFormat::Ogg);
    }
    if bytes.starts_with(b"fLaC") {
        return Some(AudioFormat::Flac);
    }
    if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return Some(AudioFormat::Webm);
    }
    if let [s0, s1, s2, s3, b'f', b't', b'y', b'p', b0, b1, b2, b3, ..] = bytes {
        let box_size = u32::from_be_bytes([*s0, *s1, *s2, *s3]);
        let valid_brand = matches!(
            &[*b0, *b1, *b2, *b3],
            b"M4A " | b"M4B " | b"mp41" | b"mp42" | b"isom" | b"iso2" | b"iso5" | b"dash" | b"qt  "
        );
        if (12..=1024).contains(&box_size) && valid_brand {
            return Some(AudioFormat::Mp4);
        }
    }
    if bytes.starts_with(b"ID3")
        || matches!(bytes, [0xFF, 0xFB | 0xF3 | 0xF2 | 0xFA | 0xE3 | 0xE2, ..])
    {
        return Some(AudioFormat::Mp3);
    }
    None
}
