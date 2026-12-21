use serde_json::{Value, json};

use super::{ModelCatalog, ModelSelectionError, ProviderProtocol};
use crate::error::LlmError;

#[test]
fn builtin_catalog_routes_by_protocol_and_enforces_multimodal_admission() {
    let catalog = ModelCatalog::load_builtin().unwrap();
    let openai_route = catalog.resolve_route("openai/gpt-5.4").unwrap();
    assert_eq!(
        openai_route.provider.protocol,
        ProviderProtocol::OpenAiResponses
    );
    assert!(openai_route.model.assert_media_allowed("image/png").is_ok());

    let flash = catalog.resolve_route("deepseek/deepseek-flash").unwrap();
    assert_eq!(flash.provider.name, "deepseek");
    assert_eq!(flash.provider.protocol, ProviderProtocol::DeepSeekChat);
    assert!(flash.model.assert_media_allowed("image/png").is_ok());

    let deepseek_pro = catalog.resolve_model("deepseek/deepseek-v4-pro").unwrap();
    for mime_type in ["image/png", "audio/wav"] {
        assert!(matches!(
            deepseek_pro.assert_media_allowed(mime_type),
            Err(LlmError::UnsupportedMedia { model_id, .. }) if model_id == deepseek_pro.id
        ));
    }
}

fn provider(name: &str, default: &str, ids: &[&str]) -> Value {
    let models: Vec<_> = ids
        .iter()
        .map(|id| {
            json!({
                "id": id, "name": "Display", "context_window": 100, "max_output_tokens": 10
            })
        })
        .collect();
    json!({
        "name": name, "protocol": "openai-chat", "base_url": "https://example.invalid",
        "api_key_env": "KEY", "default_model": default, "models": models
    })
}

#[test]
fn same_upstream_id_routes_and_selects_by_exact_catalog_id() {
    let first = provider("a", "family/chat", &["other", "family/chat"]);
    let mut second = provider("b", "family/chat", &["family/chat"]);
    second["protocol"] = json!("openai-responses");
    second["models"][0]["capabilities"] = json!({"vision":"supported"});
    let raw = json!({"providers": [first, second]});
    let catalog = ModelCatalog::from_json_str(&raw.to_string()).unwrap();

    let selection = catalog.select_models(None, Some("b/family/chat")).unwrap();
    assert_eq!(selection.default_model, "a/family/chat");
    assert_eq!(selection.compaction_model.as_deref(), Some("b/family/chat"));
    let a = catalog.resolve_route(&selection.default_model).unwrap();
    let b = catalog.resolve_route("b/family/chat").unwrap();
    assert_eq!(a.upstream_id, "family/chat");
    assert_eq!(b.upstream_id, "family/chat");
    assert_eq!(a.provider.protocol, ProviderProtocol::OpenAiChat);
    assert_eq!(b.provider.protocol, ProviderProtocol::OpenAiResponses);
    assert!(!a.model.capabilities.vision);
    assert!(b.model.capabilities.vision);
    let explicit = catalog.select_models(Some("b/family/chat"), None).unwrap();
    assert_eq!(explicit.default_model, "b/family/chat");

    for id in [
        "family/chat",
        "other",
        "Display",
        "a/Display",
        "A/family/chat",
    ] {
        assert!(matches!(
            catalog.resolve_model(id),
            Err(LlmError::ModelNotFound { .. })
        ));
    }
    assert!(matches!(
        catalog.select_models(Some("family/chat"), None),
        Err(ModelSelectionError::DefaultModel(
            LlmError::ModelNotFound { .. }
        ))
    ));
    assert!(matches!(
        catalog.select_models(None, Some("other")),
        Err(ModelSelectionError::CompactionModel(
            LlmError::ModelNotFound { .. }
        ))
    ));
}

#[test]
fn catalog_rejects_ambiguous_ids_and_nonlocal_defaults() {
    for providers in [
        vec![provider("a", "m", &["m", "m"])],
        vec![provider("a", "m", &["m"]), provider("a", "n", &["n"])],
        vec![provider("a", "m", &["m"]), provider("b", "m", &["n"])],
        vec![provider("a/b", "m", &["m"])],
        vec![provider("a ", "m", &["m"])],
        vec![provider("a", " m", &[" m"])],
    ] {
        let raw = json!({"providers": providers});
        assert!(matches!(
            ModelCatalog::from_json_str(&raw.to_string()),
            Err(LlmError::InvalidCatalog { .. })
        ));
    }
}
