//! 配置入口只解析一次驱动、访问地址及有序搜索计划。

use std::{collections::HashSet, sync::Arc};

use reqwest::Url;
use serde::Deserialize;

use crate::CheckedWebUrl;

/// 经反序列化校验的网络配置。默认只启用网页抓取。
///
/// `search.primary` 选择首选服务，`search.fallbacks` 按首次出现顺序去重。
/// `providers` 只提供参数。更换服务来源时必须显式指定 `apiKeyEnv`。
///
/// ```
/// use tools_web::WebConfig;
///
/// let custom = r#"{"search":{"primary":"brave","providers":{
///     "brave":{"baseUrl":"https://search.example.org"}
/// }}}"#;
/// assert!(serde_json::from_str::<WebConfig>(custom).is_err());
/// let explicit = r#"{"search":{"primary":"brave","providers":{
///     "brave":{"baseUrl":"https://search.example.org","apiKeyEnv":"EXAMPLE_SEARCH_KEY"}
/// }}}"#;
/// let config: WebConfig = serde_json::from_str(explicit)?;
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawWeb")]
pub struct WebConfig {
    pub(super) providers: Arc<[Provider]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Provider {
    OpenAi { service: Service, model: String },
    DeepSeek(Service),
    Brave(Service),
    Tavily(Service),
    DuckDuckGo,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Service {
    pub(super) endpoint: Url,
    pub(super) key_env: String,
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Service").finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWeb {
    #[serde(default)]
    search: Search,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
enum Search {
    #[default]
    Disabled,
    #[serde(untagged)]
    On {
        primary: Driver,
        #[serde(default)]
        fallbacks: Vec<Driver>,
        #[serde(default)]
        providers: Box<Providers>,
    },
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Providers {
    openai: Option<OpenAiOptions>,
    deepseek: Option<ServiceOptions>,
    brave: Option<ServiceOptions>,
    tavily: Option<ServiceOptions>,
    #[serde(rename = "duckduckgo")]
    _duckduckgo: NoOptions,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
enum Driver {
    OpenAi,
    DeepSeek,
    Brave,
    Tavily,
    DuckDuckGo,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct OpenAiOptions {
    base_url: Option<String>,
    api_key_env: Option<String>,
    model: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct NoOptions {}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct ServiceOptions {
    base_url: Option<String>,
    api_key_env: Option<String>,
}

impl ServiceOptions {
    fn resolve(self, base: &str, suffix: &str, key: &'static str) -> Result<Service, String> {
        let default = Url::parse(base).map_err(|_| "invalid built-in search origin")?;
        let mut endpoint = match self.base_url {
            None => default,
            Some(raw) => {
                let url = CheckedWebUrl::parse(&raw)?.into_url();
                if url.query().is_some() || url.fragment().is_some() {
                    return Err("search baseUrl cannot contain query or fragment".into());
                }
                if url.origin() != default.origin() && self.api_key_env.is_none() {
                    return Err("search apiKeyEnv required for a different origin".into());
                }
                url
            }
        };
        endpoint.set_path(&format!(
            "{}/{suffix}",
            endpoint.path().trim_end_matches('/')
        ));
        let key_env = self.api_key_env.unwrap_or_else(|| key.to_owned());
        if key_env.is_empty()
            || key_env.starts_with(|c: char| c.is_ascii_digit())
            || !key_env
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err("invalid search apiKeyEnv".into());
        }
        Ok(Service { endpoint, key_env })
    }
}

impl OpenAiOptions {
    fn resolve(self) -> Result<Provider, String> {
        let model = self.model.unwrap_or_else(|| "gpt-6.3-astra".into());
        if model.trim().is_empty() {
            return Err("empty OpenAI search model".into());
        }
        let service = ServiceOptions {
            base_url: self.base_url,
            api_key_env: self.api_key_env,
        }
        .resolve("https://api.openai.com/v1", "responses", "OPENAI_API_KEY")?;
        Ok(Provider::OpenAi { service, model })
    }
}

impl TryFrom<RawWeb> for WebConfig {
    type Error = String;

    fn try_from(raw: RawWeb) -> Result<Self, Self::Error> {
        let (primary, fallbacks, providers) = match raw.search {
            Search::Disabled => return Ok(Self::default()),
            Search::On {
                primary,
                fallbacks,
                providers,
            } => (primary, fallbacks, providers),
        };
        let Providers {
            openai,
            deepseek,
            brave,
            tavily,
            _duckduckgo,
        } = *providers;
        let deepseek_options = |options: ServiceOptions| {
            options.resolve(
                "https://api.deepseek.com/v1/tools",
                "search",
                "DEEPSEEK_API_KEY",
            )
        };
        let brave_options = |options: ServiceOptions| {
            options.resolve(
                "https://api.search.brave.com/res/v1",
                "web/search",
                "BRAVE_SEARCH_API_KEY",
            )
        };
        let tavily_options = |options: ServiceOptions| {
            options.resolve("https://api.tavily.com", "search", "TAVILY_API_KEY")
        };

        // 校验所有显式配置。仅为实际入选且未提供配置的服务填入默认值。
        let mut openai = openai.map(OpenAiOptions::resolve).transpose()?;
        let mut deepseek = deepseek.map(deepseek_options).transpose()?;
        let mut brave = brave.map(brave_options).transpose()?;
        let mut tavily = tavily.map(tavily_options).transpose()?;
        let mut seen = HashSet::new();
        let mut plan = Vec::new();
        for driver in std::iter::once(primary).chain(fallbacks) {
            if !seen.insert(driver) {
                continue;
            }
            plan.push(match driver {
                Driver::OpenAi => openai
                    .take()
                    .map_or_else(|| OpenAiOptions::default().resolve(), Ok)?,
                Driver::DeepSeek => Provider::DeepSeek(
                    deepseek
                        .take()
                        .map_or_else(|| deepseek_options(ServiceOptions::default()), Ok)?,
                ),
                Driver::Brave => Provider::Brave(
                    brave
                        .take()
                        .map_or_else(|| brave_options(ServiceOptions::default()), Ok)?,
                ),
                Driver::Tavily => Provider::Tavily(
                    tavily
                        .take()
                        .map_or_else(|| tavily_options(ServiceOptions::default()), Ok)?,
                ),
                Driver::DuckDuckGo => Provider::DuckDuckGo,
            });
        }
        Ok(Self {
            providers: plan.into(),
        })
    }
}
