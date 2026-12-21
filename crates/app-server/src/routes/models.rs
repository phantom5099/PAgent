//! `GET /api/models` 只读模型目录路由。

use axum::{Json, extract::State};
use pagent::AssembledRuntime;
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ModelCapabilitiesResponse {
    vision: bool,
    audio: bool,
    reasoning: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ModelEntryResponse {
    id: String,
    name: String,
    provider: String,
    context_window: u64,
    max_output_tokens: u64,
    capabilities: ModelCapabilitiesResponse,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ModelsListResponse {
    models: Vec<ModelEntryResponse>,
}

pub(super) async fn list_models(State(deps): State<AssembledRuntime>) -> Json<ModelsListResponse> {
    let models = deps
        .catalog()
        .list_models()
        .iter()
        .map(|m| ModelEntryResponse {
            id: m.id.clone(),
            name: m.name.clone(),
            provider: m.provider.clone(),
            context_window: m.context_window,
            max_output_tokens: m.max_output_tokens,
            capabilities: ModelCapabilitiesResponse {
                vision: m.capabilities.vision,
                audio: m.capabilities.audio,
                reasoning: m.capabilities.reasoning,
            },
        })
        .collect();
    Json(ModelsListResponse { models })
}
