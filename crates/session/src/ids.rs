//! 会话域边界铅封 Newtype（私有字段 + `try_from` 反序列化校验 + 零分配序列化）。

use std::{
    fmt,
    hash::{Hash, Hasher},
    num::NonZeroU64,
    path::Path,
    sync::Arc,
};

use serde::{Deserialize, Serialize, Serializer};
use uuid::Uuid;

use crate::error::SessionError;

const MAX_SESSION_ID_LEN: usize = 64;
const ASSET_ID_HEX_LEN: usize = 64;
const MAX_AGENT_NAME_LEN: usize = 32;
const MAX_AGENT_PATH_LEN: usize = 512;
const LEAD_AGENT_NAME: &str = "lead";

/// 铅封会话标识（`1..=64` 位 ASCII 字母、数字、`-` 或 `_`，拒绝路径穿越与 Windows 保留设备名）。
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct SessionId(Arc<str>);

impl SessionId {
    /// 生成一个新的随机 UUID v4 会话标识。
    #[must_use]
    pub fn generate() -> Self {
        let mut buf = Uuid::encode_buffer();
        let text = Uuid::new_v4().hyphenated().encode_lower(&mut buf);
        Self(Arc::from(text as &str))
    }

    /// 校验并解析会话标识（同时拦截 Windows 保留设备名 `CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9`）。
    pub fn parse(raw: &str) -> Result<Self, SessionError> {
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed.len() > MAX_SESSION_ID_LEN
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(SessionError::InvalidInput {
                field: "session_id",
                reason: "must be 1..=64 ASCII alphanumeric, '-' or '_' characters".to_owned(),
            });
        }
        if is_windows_reserved_name(trimmed) {
            return Err(SessionError::InvalidInput {
                field: "session_id",
                reason: "reserved OS device name is not allowed".to_owned(),
            });
        }
        Ok(Self(Arc::from(trimmed)))
    }

    /// 返回只读字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for SessionId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for SessionId {
    type Error = SessionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

/// 铅封回合编号（从 `1` 起单调递增的非零无符号整数）。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct TurnId(NonZeroU64);

impl TurnId {
    /// 首回合编号 `1`。
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    /// 从整数构造回合编号（拒绝 `0`）。
    pub fn parse(raw: u64) -> Result<Self, SessionError> {
        NonZeroU64::new(raw)
            .map(Self)
            .ok_or_else(|| SessionError::InvalidInput {
                field: "turn_id",
                reason: "turn_id must be >= 1".to_owned(),
            })
    }

    /// 返回原始整数值。
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// 计算下一个回合编号（饱和防溢出）。
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for TurnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl TryFrom<u64> for TurnId {
    type Error = SessionError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<TurnId> for u64 {
    fn from(value: TurnId) -> Self {
        value.0.get()
    }
}

/// 铅封内容寻址媒体资产标识（64 位小写 SHA-256 十六进制串）。
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct AssetId(Arc<str>);

impl AssetId {
    /// 校验并解析 64 位小写十六进制 SHA-256 资产标识。
    pub fn parse(raw: &str) -> Result<Self, SessionError> {
        let trimmed = raw.trim();
        if trimmed.len() != ASSET_ID_HEX_LEN
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(SessionError::InvalidInput {
                field: "asset_id",
                reason: "must be 64 lowercase hexadecimal characters".to_owned(),
            });
        }
        Ok(Self(Arc::from(trimmed)))
    }

    /// 返回只读字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for AssetId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl fmt::Display for AssetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for AssetId {
    type Error = SessionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

/// 铅封工作区目录路径（非空 UTF-8 且统一去尾部斜杠归一化；保留原始展示拼法，身份比较与磁盘工作区键规则严格一致）。
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "String")]
pub struct WorkspacePath(Arc<str>);

impl WorkspacePath {
    /// 校验并归一化工作区目录路径（拒绝空白或含空字符的路径）。
    pub fn parse(raw: &str) -> Result<Self, SessionError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.bytes().any(|b| b == 0) {
            return Err(SessionError::InvalidInput {
                field: "cwd",
                reason: "workspace path must be non-empty and contain no NUL bytes".to_owned(),
            });
        }
        let normalized = normalize_workspace_str(trimmed);
        Ok(Self(Arc::from(normalized)))
    }

    /// 返回只读路径引用。
    #[must_use]
    pub fn as_path(&self) -> &Path {
        Path::new(self.as_str())
    }

    /// 返回用于磁盘元数据与展示的 UTF-8 路径文本。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl PartialEq for WorkspacePath {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(windows)]
        {
            self.0.eq_ignore_ascii_case(&other.0)
        }
        #[cfg(not(windows))]
        {
            self.0 == other.0
        }
    }
}

impl Eq for WorkspacePath {}

impl Hash for WorkspacePath {
    fn hash<H: Hasher>(&self, state: &mut H) {
        #[cfg(windows)]
        {
            for byte in self.0.bytes() {
                state.write_u8(byte.to_ascii_lowercase());
            }
            state.write_u8(0xff);
        }
        #[cfg(not(windows))]
        {
            self.0.hash(state);
        }
    }
}

impl Serialize for WorkspacePath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl fmt::Display for WorkspacePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl TryFrom<String> for WorkspacePath {
    type Error = SessionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

/// 铅封子智能体同级短名（1–32 位小写字母/数字/连字符，必须以小写字母开头且不可为保留根名 `lead`）。
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct AgentName(Arc<str>);

fn validate_agent_name_exact(seg: &str) -> Result<(), SessionError> {
    if seg.is_empty() || seg.len() > MAX_AGENT_NAME_LEN {
        return Err(SessionError::InvalidInput {
            field: "agent_name",
            reason: format!("must be 1..={MAX_AGENT_NAME_LEN} lowercase ASCII characters"),
        });
    }
    if seg == LEAD_AGENT_NAME {
        return Err(SessionError::InvalidInput {
            field: "agent_name",
            reason: "'lead' is reserved for the root session".to_owned(),
        });
    }
    if is_windows_reserved_name(seg) {
        return Err(SessionError::InvalidInput {
            field: "agent_name",
            reason: format!("'{seg}' is a reserved device name"),
        });
    }
    let Some(&first) = seg.as_bytes().first() else {
        return Err(SessionError::InvalidInput {
            field: "agent_name",
            reason: "must be non-empty".to_owned(),
        });
    };
    if !first.is_ascii_lowercase()
        || !seg
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(SessionError::InvalidInput {
            field: "agent_name",
            reason: "must start with a lowercase letter and contain only [a-z0-9-]".to_owned(),
        });
    }
    Ok(())
}

impl AgentName {
    /// 校验并解析子智能体短名。
    pub fn parse(raw: &str) -> Result<Self, SessionError> {
        let trimmed = raw.trim();
        validate_agent_name_exact(trimmed)?;
        Ok(Self(Arc::from(trimmed)))
    }

    /// 返回只读短名切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for AgentName {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl fmt::Display for AgentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for AgentName {
    type Error = SessionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

/// 铅封会话树完整名称路径（根会话固定为 `lead`，子会话为 `a/b/c`）。
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct AgentPath(Arc<str>);

impl AgentPath {
    /// 返回根会话固定路径 `lead`。
    #[must_use]
    pub fn lead() -> Self {
        Self(Arc::from(LEAD_AGENT_NAME))
    }

    /// 校验并解析会话树完整路径（`lead` 或以 `/` 分隔的严格无空白合法 [`AgentName`] 段，总长不超过 512 字节）。
    pub fn parse(raw: &str) -> Result<Self, SessionError> {
        let trimmed = raw.trim();
        if trimmed == LEAD_AGENT_NAME {
            return Ok(Self::lead());
        }
        if trimmed.is_empty() || trimmed.len() > MAX_AGENT_PATH_LEN {
            return Err(SessionError::InvalidInput {
                field: "agent_path",
                reason: format!("agent path must be 1..={MAX_AGENT_PATH_LEN} bytes"),
            });
        }
        for seg in trimmed.split('/') {
            validate_agent_name_exact(seg)?;
        }
        Ok(Self(Arc::from(trimmed)))
    }

    /// 是否为根会话路径 `lead`。
    #[must_use]
    pub fn is_lead(&self) -> bool {
        self.as_str() == LEAD_AGENT_NAME
    }

    /// 在当前节点下追加一个直接子代短名，生成子代完整路径（严格校验总长不超过 512 字节，防止超长路径落盘后反序列化失败）。
    pub fn child(&self, name: &AgentName) -> Result<Self, SessionError> {
        if self.is_lead() {
            return Ok(Self(Arc::from(name.as_str())));
        }
        let next = format!("{}/{}", self.as_str(), name.as_str());
        if next.len() > MAX_AGENT_PATH_LEN {
            return Err(SessionError::InvalidInput {
                field: "agent_path",
                reason: format!("agent path must be 1..={MAX_AGENT_PATH_LEN} bytes"),
            });
        }
        Ok(Self(Arc::from(next)))
    }

    /// 返回当前节点的直接父路径（根节点 `lead` 返回 `None`）。
    #[must_use]
    pub fn parent_path(&self) -> Option<Self> {
        if self.is_lead() {
            return None;
        }
        match self.as_str().rsplit_once('/') {
            Some((prefix, _)) => Some(Self(Arc::from(prefix))),
            None => Some(Self::lead()),
        }
    }

    /// 判断 `self` 是否为 `other` 的严格祖先（自身不视作自身祖先；`lead` 是全部非根节点的祖先）。
    #[must_use]
    pub fn is_ancestor_of(&self, other: &Self) -> bool {
        if self == other || other.is_lead() {
            return false;
        }
        if self.is_lead() {
            return true;
        }
        other.as_str().starts_with(self.as_str())
            && other.as_str().as_bytes().get(self.as_str().len()) == Some(&b'/')
    }

    /// 按路径段前缀过滤（例如 `reviewer` 匹配 `reviewer` 与 `reviewer/checker`，不误匹配 `reviewer2`）。
    #[must_use]
    pub fn matches_prefix(&self, raw_prefix: &str) -> bool {
        let prefix = raw_prefix.trim().trim_end_matches('/');
        if prefix.is_empty() {
            return true;
        }
        if prefix == LEAD_AGENT_NAME {
            return true;
        }
        self.as_str() == prefix
            || (self.as_str().starts_with(prefix)
                && self.as_str().as_bytes().get(prefix.len()) == Some(&b'/'))
    }

    /// 返回只读路径切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for AgentPath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl fmt::Display for AgentPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for AgentPath {
    type Error = SessionError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

fn is_windows_reserved_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    match bytes.len() {
        3 => {
            name.eq_ignore_ascii_case("CON")
                || name.eq_ignore_ascii_case("PRN")
                || name.eq_ignore_ascii_case("AUX")
                || name.eq_ignore_ascii_case("NUL")
        }
        4 => {
            let Some(prefix) = name.get(..3) else {
                return false;
            };
            let Some(&digit) = bytes.get(3) else {
                return false;
            };
            matches!(digit, b'1'..=b'9')
                && (prefix.eq_ignore_ascii_case("COM") || prefix.eq_ignore_ascii_case("LPT"))
        }
        _ => false,
    }
}

fn normalize_workspace_str(raw: &str) -> String {
    normalize_workspace_str_for(raw, cfg!(windows))
}

pub(crate) fn normalize_workspace_str_for(raw: &str, convert_backslash: bool) -> String {
    let mut s = if convert_backslash {
        raw.replace('\\', "/")
    } else {
        raw.to_owned()
    };
    while s.len() > 1 && s.ends_with('/') && !(s.len() == 3 && s.as_bytes().get(1) == Some(&b':')) {
        s.pop();
    }
    s
}
