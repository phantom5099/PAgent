//! 语音转写路由（`POST /api/audio/transcribe`：Base64 解码、音频魔数与体积校验、多供应商转写）。

use axum::{Extension, Json, extract::State};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use pagent::{
    AssembledRuntime,
    transcription::{TranscriptionRequest, ValidatedAudio},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{error::ApiError, middleware::RequestId};

/// 语音转写路由专属最大 HTTP 请求体限制（25 MiB 音频 Base64 膨胀约 33.4 MiB + JSON 封套）。
pub(super) const AUDIO_BODY_LIMIT_BYTES: usize = 36 * 1024 * 1024;

/// `POST /api/audio/transcribe` 请求体。
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TranscribeAudioRequest {
    /// Base64 编码的原始音频二进制载荷（服务端按魔数嗅探真实格式）。
    data_base64: String,
    /// 可选 ISO-639-1 语言提示（如 `zh` / `en`）。
    #[serde(default)]
    language: Option<String>,
    /// 可选模型名覆盖。
    #[serde(default)]
    model: Option<String>,
}

/// `POST /api/audio/transcribe` 响应体。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TranscribeAudioResponse {
    text: String,
    provider: String,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_secs: Option<f64>,
}

/// `POST /api/audio/transcribe`：校验音频魔数与体积后调用已配置的语音转写供应商。
pub(super) async fn transcribe_audio(
    State(deps): State<AssembledRuntime>,
    Extension(req_id): Extension<RequestId>,
    Extension(shutdown): Extension<CancellationToken>,
    Json(req): Json<TranscribeAudioRequest>,
) -> Result<Json<TranscribeAudioResponse>, ApiError> {
    let bytes = STANDARD
        .decode(req.data_base64.trim())
        .map_err(|_| ApiError::invalid_input("invalid base64 audio payload", req_id.clone()))?;
    let audio = ValidatedAudio::from_bytes(bytes)
        .map_err(|err| ApiError::from_transcription(&err, req_id.clone()))?;
    let outcome = deps
        .transcription()
        .transcribe(
            TranscriptionRequest {
                audio,
                language: req.language,
                model: req.model,
            },
            &shutdown,
        )
        .await
        .map_err(|err| ApiError::from_transcription(&err, req_id))?;

    Ok(Json(TranscribeAudioResponse {
        text: outcome.text,
        provider: outcome.provider,
        model: outcome.model,
        language: outcome.language,
        duration_secs: outcome.duration_secs,
    }))
}
