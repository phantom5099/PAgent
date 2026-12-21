//! `models.json` 模型目录解析、路由查找与多模态能力准入判定。

use std::{collections::HashMap, error::Error};

use serde::Deserialize;
use thiserror::Error;

use crate::error::LlmError;

#[cfg(test)]
mod tests;

/// 模型选择结果（已确认默认模型与可选压缩模型均存在于目录中）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelSelection {
    /// 已确认存在于目录中的默认模型 ID。
    pub default_model: String,
    /// 可选的已确认存在于目录中的压缩模型 ID。
    pub compaction_model: Option<String>,
}

/// 模型目录默认模型与压缩模型选择失败原因（纯领域语义，不绑定宿主配置文件或序列化字段名）。
#[derive(Debug, Error)]
pub enum ModelSelectionError {
    /// 未指定默认模型且目录中无可用默认模型。
    #[error("model catalog has no default model")]
    EmptyCatalog,
    /// 指定的默认模型在目录中查找失败。
    #[error("default model selection failed: {0}")]
    DefaultModel(#[source] LlmError),
    /// 指定的压缩模型在目录中查找失败。
    #[error("compaction model selection failed: {0}")]
    CompactionModel(#[source] LlmError),
}

const BUILTIN_MODELS_JSON: &str = include_str!("../models.json");

/// 供应商协议驱动分类（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
pub(crate) enum ProviderProtocol {
    /// `OpenAI` Responses API。
    #[serde(rename = "openai-responses")]
    OpenAiResponses,
    /// `OpenAI` Chat Completions 兼容协议。
    #[serde(rename = "openai-chat")]
    OpenAiChat,
    /// `DeepSeek` Chat 协议（带 `reasoning_content` 思考链字段）。
    #[serde(rename = "deepseek-chat")]
    DeepSeekChat,
    /// Google Gemini 协议。
    #[serde(rename = "gemini")]
    Gemini,
}

impl ProviderProtocol {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiResponses => "openai-responses",
            Self::OpenAiChat => "openai-chat",
            Self::DeepSeekChat => "deepseek-chat",
            Self::Gemini => "gemini",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CapabilitySupport {
    Supported,
    #[default]
    Unsupported,
}

/// 单个模型的多模态与推理能力声明。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ModelCapabilities {
    /// 是否支持图像输入。
    pub vision: bool,
    /// 是否支持音频输入。
    pub audio: bool,
    /// 是否支持思考链输出。
    pub reasoning: bool,
}

/// 目录中的单个模型条目。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelEntry {
    /// 完整模型 ID，由供应商名称、`/` 和上游模型 ID 组成。
    pub id: String,
    /// 展示名称。
    pub name: String,
    /// 所属供应商名称。
    pub provider: String,
    /// 上下文窗口 token 上限。
    pub context_window: u64,
    /// 单次最大输出 token。
    pub max_output_tokens: u64,
    /// 能力声明。
    pub capabilities: ModelCapabilities,
}

impl ModelEntry {
    /// 按 `image/` 或 `audio/` 前缀检查能力声明，其他类型或未声明支持时返回 [`LlmError::UnsupportedMedia`]。
    /// 此处不解码媒体，也不保证协议支持具体子类型。
    pub fn assert_media_allowed(&self, mime_type: &str) -> Result<(), LlmError> {
        let allowed = if mime_type.starts_with("image/") {
            self.capabilities.vision
        } else if mime_type.starts_with("audio/") {
            self.capabilities.audio
        } else {
            false
        };
        if !allowed {
            return Err(LlmError::UnsupportedMedia {
                model_id: self.id.clone(),
                mime_type: mime_type.to_owned(),
            });
        }
        Ok(())
    }
}

/// 单个供应商配置信息。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProviderConfig {
    /// 供应商名称。
    pub(crate) name: String,
    /// 协议类型。
    pub(crate) protocol: ProviderProtocol,
    /// 基础 API URL。
    pub(crate) base_url: String,
    /// 对应的 API Key 环境变量名。
    pub(crate) api_key_env: String,
    /// 该供应商的默认模型在目录中的位置。
    default_model_index: usize,
}

#[derive(Clone, Debug)]
struct ModelRoute {
    provider_index: usize,
    model_index: usize,
    upstream_id: String,
}

/// 由完整模型 ID 确定的供应商、模型元数据和上游请求标识。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedModel<'a> {
    /// 所属供应商配置。
    pub(crate) provider: &'a ProviderConfig,
    /// 模型条目。
    pub(crate) model: &'a ModelEntry,
    /// 发往供应商的原始模型 ID，可能含有 `/`。
    pub(crate) upstream_id: &'a str,
}

#[derive(Deserialize)]
struct RawCatalog {
    providers: Vec<RawProvider>,
}

#[derive(Deserialize)]
struct RawProvider {
    name: String,
    protocol: ProviderProtocol,
    base_url: String,
    api_key_env: String,
    default_model: String,
    models: Vec<RawModel>,
}

#[derive(Deserialize)]
struct RawModel {
    id: String,
    name: String,
    context_window: u64,
    max_output_tokens: u64,
    #[serde(default)]
    capabilities: RawCapabilities,
}

#[derive(Default, Deserialize)]
struct RawCapabilities {
    #[serde(default)]
    vision: CapabilitySupport,
    #[serde(default)]
    audio: CapabilitySupport,
    #[serde(default)]
    reasoning: CapabilitySupport,
}

/// 已解析并建立索引的模型目录。
#[derive(Clone, Debug)]
pub struct ModelCatalog {
    providers: Vec<ProviderConfig>,
    models: Vec<ModelEntry>,
    index: HashMap<String, ModelRoute>,
}

fn invalid_catalog(source: impl Into<Box<dyn Error + Send + Sync>>) -> LlmError {
    LlmError::InvalidCatalog {
        source: source.into(),
    }
}

impl ModelCatalog {
    /// 解析内嵌的 `models.json` 并构建完整 ID 索引。目录格式、唯一性或默认项无效时返回 [`LlmError::InvalidCatalog`]。
    pub fn load_builtin() -> Result<Self, LlmError> {
        Self::from_json_str(BUILTIN_MODELS_JSON)
    }

    fn from_json_str(raw: &str) -> Result<Self, LlmError> {
        let parsed: RawCatalog = serde_json::from_str(raw).map_err(invalid_catalog)?;
        let mut providers: Vec<ProviderConfig> = Vec::with_capacity(parsed.providers.len());
        let mut models = Vec::new();
        let mut index = HashMap::new();

        for mut rp in parsed.providers {
            if rp.name.is_empty() || rp.name.trim() != rp.name || rp.name.contains('/') {
                return Err(invalid_catalog("invalid provider name"));
            }
            if providers.iter().any(|provider| provider.name == rp.name) {
                return Err(invalid_catalog(format!("duplicate provider '{}'", rp.name)));
            }
            while rp.base_url.ends_with('/') {
                rp.base_url.pop();
            }
            if rp.base_url.trim().is_empty() || rp.api_key_env.trim().is_empty() {
                return Err(invalid_catalog(
                    "base_url and api_key_env must be non-empty",
                ));
            }

            let mut default_model_index = None;
            for rm in rp.models {
                if rm.id.is_empty() || rm.id.trim() != rm.id {
                    return Err(invalid_catalog("invalid model id"));
                }
                if rm.id == rp.default_model {
                    default_model_index = Some(models.len());
                }
                let id = format!("{}/{}", rp.name, rm.id);
                let route = ModelRoute {
                    provider_index: providers.len(),
                    model_index: models.len(),
                    upstream_id: rm.id,
                };
                if index.insert(id.clone(), route).is_some() {
                    return Err(invalid_catalog(format!("duplicate model id '{id}'")));
                }
                models.push(ModelEntry {
                    id,
                    name: rm.name,
                    provider: rp.name.clone(),
                    context_window: rm.context_window,
                    max_output_tokens: rm.max_output_tokens,
                    capabilities: ModelCapabilities {
                        vision: matches!(rm.capabilities.vision, CapabilitySupport::Supported),
                        audio: matches!(rm.capabilities.audio, CapabilitySupport::Supported),
                        reasoning: matches!(
                            rm.capabilities.reasoning,
                            CapabilitySupport::Supported
                        ),
                    },
                });
            }

            let default_model_index = default_model_index.ok_or_else(|| {
                invalid_catalog(format!(
                    "default model '{}/{}' not found in catalog",
                    rp.name, rp.default_model
                ))
            })?;

            providers.push(ProviderConfig {
                name: rp.name,
                protocol: rp.protocol,
                base_url: rp.base_url,
                api_key_env: rp.api_key_env,
                default_model_index,
            });
        }

        Ok(Self {
            providers,
            models,
            index,
        })
    }

    /// 返回全部已注册模型切片。
    #[must_use]
    pub fn list_models(&self) -> &[ModelEntry] {
        &self.models
    }

    /// 按完整 ID 选择默认和压缩模型。未指定默认模型时采用首个供应商声明的默认项。
    /// 未指定压缩模型时保留 `None`，调用方可在压缩时采用当前会话的模型。
    /// 此操作只校验目录，不读取凭据，也不发起推理。
    pub fn select_models(
        &self,
        default_override: Option<&str>,
        compaction_override: Option<&str>,
    ) -> Result<ModelSelection, ModelSelectionError> {
        let default_model = match default_override {
            Some(id) => self
                .resolve_model(id)
                .map_err(ModelSelectionError::DefaultModel)?,
            None => self
                .providers
                .first()
                .and_then(|provider| self.models.get(provider.default_model_index))
                .ok_or(ModelSelectionError::EmptyCatalog)?,
        };
        let compaction_model = compaction_override
            .map(|id| self.resolve_model(id))
            .transpose()
            .map_err(ModelSelectionError::CompactionModel)?;
        Ok(ModelSelection {
            default_model: default_model.id.clone(),
            compaction_model: compaction_model.map(|model| model.id.clone()),
        })
    }

    /// 按 `供应商/上游模型 ID` 精确查找并借出条目。裸名、展示名或未知 ID 返回 [`LlmError::ModelNotFound`]。
    pub fn resolve_model(&self, model_id: &str) -> Result<&ModelEntry, LlmError> {
        Ok(self.resolve_route(model_id)?.model)
    }

    pub(crate) fn resolve_route(&self, model_id: &str) -> Result<ResolvedModel<'_>, LlmError> {
        let missing = || LlmError::ModelNotFound {
            model_id: model_id.to_owned(),
        };
        let route = self.index.get(model_id).ok_or_else(missing)?;
        Ok(ResolvedModel {
            provider: self
                .providers
                .get(route.provider_index)
                .ok_or_else(missing)?,
            model: self.models.get(route.model_index).ok_or_else(missing)?,
            upstream_id: &route.upstream_id,
        })
    }
}
