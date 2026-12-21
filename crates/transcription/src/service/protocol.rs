//! 三种语音转写协议的音频约束、请求体与结果转换。

use base64::{Engine as _, engine::general_purpose::STANDARD};
use reqwest::{
    RequestBuilder,
    multipart::{Form, Part},
};
use serde_json::{Value, json};

use super::{Driver, Service, TranscriptionRequest, TranscriptionResult, upstream};
use crate::{TranscriptionError, ValidatedAudio, audio::AudioFormat};

#[cfg(test)]
mod tests;

const DEEPSEEK_MAX_BYTES: usize = 8 * 1024 * 1024;
const MIMO_MAX_ENCODED_BYTES: usize = 10 * 1024 * 1024;

impl Service {
    pub(super) async fn transcribe(
        &self,
        request: TranscriptionRequest,
    ) -> Result<TranscriptionResult, TranscriptionError> {
        let provider = self.provider.as_ref().ok_or(TranscriptionError::Disabled)?;
        let model = choose(request.model.as_deref(), &provider.model);
        let language = choose(request.language.as_deref(), &provider.language);
        let audio = request.audio;
        match provider.driver {
            Driver::OpenAiCompatible => {
                let mut form = upload(audio)?.text("model", model.to_owned());
                if !language.is_empty() {
                    form = form.text("language", language.to_owned());
                }
                let response = send(self.request(provider).await?.multipart(form)).await?;
                Ok(TranscriptionResult {
                    text: text(&response)?,
                    provider: "openai-compatible".to_owned(),
                    model: model.to_owned(),
                    language: response
                        .get("language")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    duration_secs: response.get("duration").and_then(Value::as_f64),
                })
            }
            Driver::DeepSeek => {
                let form = deepseek_upload(audio)?;
                let response = send(self.request(provider).await?.multipart(form)).await?;
                Ok(TranscriptionResult {
                    text: text(&response)?,
                    provider: "deepseek".to_owned(),
                    model: String::new(),
                    language: None,
                    duration_secs: response
                        .get("duration_ms")
                        .and_then(Value::as_f64)
                        .map(|ms| ms / 1000.0),
                })
            }
            Driver::MiMo => {
                let body = mimo_payload(audio, model, language)?;
                let http = self.request(provider).await?.json(&body);
                drop(body);
                let response = send(http).await?;
                Ok(TranscriptionResult {
                    text: mimo_text(&response)?,
                    provider: "mimo".to_owned(),
                    model: model.to_owned(),
                    language: None,
                    duration_secs: None,
                })
            }
        }
    }
}

fn choose<'a>(value: Option<&'a str>, configured: &'a str) -> &'a str {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(configured)
}

async fn send(request: RequestBuilder) -> Result<Value, TranscriptionError> {
    let response = request.send().await.map_err(upstream)?;
    let status = response.status();
    if !status.is_success() {
        return Err(TranscriptionError::Upstream {
            message: format!("transcription provider returned HTTP {}", status.as_u16()),
            source: None,
        });
    }
    response.json().await.map_err(upstream)
}

fn upload(audio: ValidatedAudio) -> Result<Form, TranscriptionError> {
    let format = audio.format();
    let part = Part::bytes(audio.into_bytes())
        .file_name(format.filename())
        .mime_str(format.mime_type())
        .map_err(upstream)?;
    Ok(Form::new().part("file", part))
}

fn deepseek_upload(audio: ValidatedAudio) -> Result<Form, TranscriptionError> {
    if !matches!(audio.format(), AudioFormat::Wav | AudioFormat::Ogg) {
        return Err(TranscriptionError::UnsupportedFormat);
    }
    check_size(audio.len(), DEEPSEEK_MAX_BYTES)?;
    upload(audio)
}

fn check_size(bytes: usize, max_bytes: usize) -> Result<(), TranscriptionError> {
    if bytes > max_bytes {
        return Err(TranscriptionError::PayloadTooLarge { bytes, max_bytes });
    }
    Ok(())
}

fn mimo_payload(
    audio: ValidatedAudio,
    model: &str,
    language: &str,
) -> Result<Value, TranscriptionError> {
    let format = match audio.format() {
        AudioFormat::Wav => "wav",
        AudioFormat::Mp3 => "mp3",
        AudioFormat::Ogg | AudioFormat::Flac | AudioFormat::Mp4 | AudioFormat::Webm => {
            return Err(TranscriptionError::UnsupportedFormat);
        }
    };
    let mut data = format!("data:{};base64,", audio.format().mime_type());
    check_size(
        data.len() + audio.len().div_ceil(3) * 4,
        MIMO_MAX_ENCODED_BYTES,
    )?;
    STANDARD.encode_string(audio.into_bytes(), &mut data);
    let primary = language.split_once('-').map_or(language, |(lang, _)| lang);
    let language = if primary.eq_ignore_ascii_case("zh") {
        "zh"
    } else if primary.eq_ignore_ascii_case("en") {
        "en"
    } else {
        "auto"
    };
    // json! 会再复制一次整段 Base64，这里把已有缓冲区直接移入请求。
    let input = Value::from_iter([("data", Value::String(data)), ("format", format.into())]);
    let part = Value::from_iter([("type", "input_audio".into()), ("input_audio", input)]);
    let message = Value::from_iter([
        ("role", "user".into()),
        ("content", Value::Array(vec![part])),
    ]);
    Ok(Value::from_iter([
        ("model", model.into()),
        ("asr_options", json!({ "language": language })),
        ("messages", Value::Array(vec![message])),
    ]))
}

fn missing_text() -> TranscriptionError {
    TranscriptionError::Upstream {
        message: "missing transcription text in provider response".to_owned(),
        source: None,
    }
}

fn text(response: &Value) -> Result<String, TranscriptionError> {
    let text = response
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(missing_text)?;
    Ok(text.trim().to_owned())
}

fn mimo_text(response: &Value) -> Result<String, TranscriptionError> {
    let content = response
        .pointer("/choices/0/message/content")
        .ok_or_else(missing_text)?;
    if let Some(text) = content.as_str() {
        return Ok(text.trim().to_owned());
    }
    let parts = content.as_array().ok_or_else(missing_text)?;
    let mut segments = parts.iter().filter_map(|part| part.get("text")?.as_str());
    let mut text = segments.next().ok_or_else(missing_text)?.to_owned();
    text.extend(segments);
    Ok(text.trim().to_owned())
}
