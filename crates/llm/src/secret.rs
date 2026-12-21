//! 脱敏模型凭据 Newtype（禁止派生 `Debug` / `Serialize`，明文读取严格封锁在 `crates/llm` 内部）。

use std::fmt;

use crate::error::LlmError;

/// 模型供应商 API Key 脱敏封装。
pub(crate) struct ApiKey(String);

impl ApiKey {
    /// 校验并封装非空、仅含可见 ASCII 字符的 API Key（杜绝控制字符、空格与非 ASCII 字节进入鉴权头）。
    pub(crate) fn parse(raw: String) -> Result<Self, LlmError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(LlmError::InvalidApiKey);
        }
        Ok(Self(if trimmed.len() == raw.len() {
            raw
        } else {
            trimmed.to_owned()
        }))
    }

    pub(crate) fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}
