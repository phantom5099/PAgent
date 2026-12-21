//! 配置入口一次性确定转写协议、终点和所需凭据名。

use reqwest::Url;
use serde::Deserialize;

/// 指向单个服务的转写配置。默认使用 OpenAI。关闭时仍校验配置，但请求不读取凭据。
///
/// 反序列化时，若 `baseUrl` 的协议、主机或有效端口与驱动默认值不同，
/// 必须显式提供 `apiKeyEnv`，避免把默认凭据发往其他来源。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawConfig")]
pub struct TranscriptionConfig(pub(super) Option<Provider>);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Provider {
    pub(super) driver: Driver,
    pub(super) endpoint: String,
    pub(super) api_key_env: String,
    pub(super) model: String,
    pub(super) language: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Driver {
    #[default]
    #[serde(rename = "openai-compatible")]
    OpenAiCompatible,
    DeepSeek,
    MiMo,
}

impl Driver {
    fn defaults(self) -> Provider {
        let (endpoint, api_key_env, model) = match self {
            Self::OpenAiCompatible => (
                "https://api.openai.com/v1/audio/transcriptions",
                "OPENAI_API_KEY",
                "whisper-1",
            ),
            Self::DeepSeek => (
                "https://api.deepseek.com/v1/tools/asr",
                "DEEPSEEK_API_KEY",
                "",
            ),
            Self::MiMo => (
                "https://api.xiaomimimo.com/v1/chat/completions",
                "MIMO_API_KEY",
                "mimo-v2.5-asr",
            ),
        };
        Provider {
            driver: self,
            endpoint: endpoint.to_owned(),
            api_key_env: api_key_env.to_owned(),
            model: model.to_owned(),
            language: String::new(),
        }
    }

    fn endpoint(self, base: &Url) -> String {
        let path = base.path().trim_end_matches('/');
        let suffix = match self {
            Self::OpenAiCompatible if path.ends_with("/audio/transcriptions") => "",
            Self::OpenAiCompatible => "/audio/transcriptions",
            Self::DeepSeek if path.ends_with("/tools/asr") => "",
            Self::DeepSeek if path.ends_with("/tools") => "/asr",
            Self::DeepSeek if path.ends_with("/v1") => "/tools/asr",
            Self::DeepSeek => "/v1/tools/asr",
            Self::MiMo if path.ends_with("/chat/completions") => "",
            Self::MiMo if path.is_empty() => "/v1/chat/completions",
            Self::MiMo => "/chat/completions",
        };
        format!("{}{suffix}", base.as_str().trim_end_matches('/'))
    }
}

impl Default for TranscriptionConfig {
    fn default() -> Self {
        Self(Some(Driver::default().defaults()))
    }
}

const fn default_enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawConfig {
    #[serde(default = "default_enabled")]
    enabled: bool,
    #[serde(default)]
    driver: Driver,
    #[serde(default)]
    base_url: String,
    #[serde(default)]
    api_key_env: String,
    #[serde(default)]
    model: String,
    #[serde(default)]
    language: String,
}

impl TryFrom<RawConfig> for TranscriptionConfig {
    type Error = &'static str;

    fn try_from(raw: RawConfig) -> Result<Self, Self::Error> {
        let mut provider = raw.driver.defaults();
        let key = raw.api_key_env.trim();
        let base = raw.base_url.trim();
        if !base.is_empty() {
            let url = Url::parse(base).map_err(|_| "invalid transcription baseUrl")?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(
                    "transcription baseUrl must be HTTP(S) without credentials, query or fragment",
                );
            }
            // 同源路径可复用默认变量，换主机、端口或协议必须显式指定凭据来源。
            let default = Url::parse(&provider.endpoint).map_err(|_| "invalid default endpoint")?;
            if key.is_empty() && url.origin() != default.origin() {
                return Err("transcription apiKeyEnv is required for a different origin");
            }
            provider.endpoint = raw.driver.endpoint(&url);
        }
        if !key.is_empty() {
            if key.starts_with(|c: char| c.is_ascii_digit())
                || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err("invalid transcription apiKeyEnv");
            }
            key.clone_into(&mut provider.api_key_env);
        }
        if !raw.model.trim().is_empty() {
            raw.model.trim().clone_into(&mut provider.model);
        }
        raw.language.trim().clone_into(&mut provider.language);
        Ok(Self(raw.enabled.then_some(provider)))
    }
}
