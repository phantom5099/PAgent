use std::{
    ptr,
    sync::atomic::{AtomicUsize, Ordering},
};

use reqwest::header::AUTHORIZATION;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::{ProviderApiKey, TranscriptionConfig, TranscriptionRequest, TranscriptionService};
use crate::{TranscriptionError, ValidatedAudio};

#[test]
fn provider_api_key_redacts_debug_and_display() {
    let key = ProviderApiKey::parse("  sk-example\n".to_owned()).unwrap();
    assert_eq!(key.expose_secret(), "sk-example");
    assert_eq!(format!("{key:?}"), "[REDACTED]");
    assert_eq!(format!("{key}"), "[REDACTED]");
    for invalid in ["   ", "sk-bad\nkey", "sk-with space", "sk-密钥"] {
        assert!(ProviderApiKey::parse(invalid.to_owned()).is_err());
    }
}

#[test]
fn default_credentials_are_bound_to_the_driver_origin() {
    let parse = serde_json::from_value::<TranscriptionConfig>;
    for url in [
        "http://api.openai.com/v1",
        "https://api.openai.com:444/v1",
        "https://other.test/v1",
    ] {
        assert!(parse(json!({"baseUrl": url, "apiKeyEnv": " "})).is_err());
        assert!(parse(json!({"baseUrl": url, "apiKeyEnv": "OTHER_KEY"})).is_ok());
    }
    let same = parse(json!({"baseUrl":"https://API.OPENAI.COM:443/custom/"}))
        .unwrap()
        .0
        .unwrap();
    assert_eq!(
        same.endpoint,
        "https://api.openai.com/custom/audio/transcriptions"
    );
    assert_eq!(same.api_key_env, "OPENAI_API_KEY");
    for bad in [
        json!({"enabled": null}),
        json!({"driver": "unknown"}),
        json!({"apiKeyEnv":"0KEY"}),
        json!({"apiKeyEnv":"A B"}),
        json!({"baseUrl":"ftp://example.test", "apiKeyEnv":"OTHER_KEY"}),
        json!({"baseUrl":"https://user:key@api.openai.com/v1"}),
        json!({"baseUrl":"https://api.openai.com/v1?token=key"}),
        json!({"baseUrl":"https://api.openai.com/v1#secret"}),
    ] {
        assert!(parse(bad).is_err());
    }
}

#[tokio::test]
async fn cloned_handles_share_the_client_but_only_read_the_selected_key_per_request() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let config = serde_json::from_value(json!({
        "driver":"deepseek", "baseUrl": "https://api.deepseek.com/v1/tools/", "model":"",
    }))
    .unwrap();
    let service = TranscriptionService::new(config, |name| {
        assert_eq!(name, "DEEPSEEK_API_KEY");
        Some(format!("key{}", CALLS.fetch_add(1, Ordering::Relaxed)))
    });
    let other = service.clone();
    assert_eq!(CALLS.load(Ordering::Relaxed), 0);
    for (handle, auth) in [(&service, "Bearer key0"), (&other, "Bearer key1")] {
        let provider = handle.0.provider.as_ref().unwrap();
        let req = handle.0.request(provider).await.unwrap().build().unwrap();
        assert_eq!(req.headers()[AUTHORIZATION], auth);
        assert_eq!(req.url().path(), "/v1/tools/asr");
    }
    assert!(ptr::eq(
        service.0.http.get().unwrap(),
        other.0.http.get().unwrap()
    ));
}

#[tokio::test]
async fn cancelled_disabled_and_missing_key_requests_do_not_initialize_http() {
    let request = || TranscriptionRequest {
        audio: ValidatedAudio::from_bytes(b"OggS".to_vec()).unwrap(),
        language: None,
        model: None,
    };
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let unexpected: fn(&str) -> Option<String> = |_| panic!("unexpected credential lookup");
    let service = TranscriptionService::new(TranscriptionConfig::default(), unexpected);
    assert!(matches!(
        service.transcribe(request(), &cancelled).await,
        Err(TranscriptionError::Cancelled)
    ));
    assert!(!service.0.http.initialized());
    let config = serde_json::from_value(json!({"enabled": false})).unwrap();
    let disabled = TranscriptionService::new(config, unexpected);
    let cancel = CancellationToken::new();
    assert!(matches!(
        disabled.transcribe(request(), &cancel).await,
        Err(TranscriptionError::Disabled)
    ));
    let service = TranscriptionService::new(TranscriptionConfig::default(), |name| {
        assert_eq!(name, "OPENAI_API_KEY");
        None
    });
    assert!(matches!(
        service.transcribe(request(), &cancel).await,
        Err(TranscriptionError::NotConfigured)
    ));
    assert!(!service.0.http.initialized());
}

#[tokio::test]
async fn driver_limits_apply_before_credentials_and_encoding() {
    for (driver, header) in [("deepseek", b"OggS".as_slice()), ("mimo", b"ID3")] {
        let config = serde_json::from_value(json!({"driver": driver})).unwrap();
        let service = TranscriptionService::new(config, |_| panic!("unexpected credential lookup"));
        let mut bytes = header.to_vec();
        bytes.resize(8 * 1024 * 1024 + 1, 0);
        let request = TranscriptionRequest {
            audio: ValidatedAudio::from_bytes(bytes).unwrap(),
            language: None,
            model: None,
        };
        assert!(matches!(
            service.transcribe(request, &CancellationToken::new()).await,
            Err(TranscriptionError::PayloadTooLarge { .. })
        ));
    }
}
