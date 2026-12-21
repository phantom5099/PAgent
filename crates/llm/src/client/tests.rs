use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;

use super::{HttpModelClient, ModelClient};
use crate::{CompletionRequest, LlmError, ModelCatalog};

#[tokio::test]
async fn credentials_are_queried_on_demand_before_http_initialization() {
    static LOOKUPS: AtomicUsize = AtomicUsize::new(0);

    let catalog = Arc::new(ModelCatalog::load_builtin().unwrap());
    let client = HttpModelClient::new(catalog, |name| {
        assert_eq!(name, "DEEPSEEK_API_KEY");
        (LOOKUPS.fetch_add(1, Ordering::Relaxed) > 0).then(|| "invalid key".to_owned())
    });
    let call = async |id: &str, cancel: &CancellationToken| {
        let request = CompletionRequest {
            model_id: id.to_owned(),
            system: String::new(),
            messages: Vec::new(),
            tools: Vec::new(),
        };
        client
            .stream_completion(&request, &mut |_| {}, cancel)
            .await
            .unwrap_err()
    };
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        call("openai/gpt-5.4", &cancelled).await,
        LlmError::Cancelled
    ));
    let active = CancellationToken::new();
    assert!(matches!(
        call("deepseek-flash", &active).await,
        LlmError::ModelNotFound { .. }
    ));
    assert!(matches!(
        call("gemini/gemini-4-carbon", &active).await,
        LlmError::UnsupportedProtocol { model_id, .. } if model_id == "gemini/gemini-4-carbon"
    ));
    assert_eq!(LOOKUPS.load(Ordering::Relaxed), 0);
    assert!(matches!(
        call("deepseek/deepseek-flash", &active).await,
        LlmError::MissingApiKey { .. }
    ));
    assert!(matches!(
        call("deepseek/deepseek-flash", &active).await,
        LlmError::InvalidApiKey
    ));
    assert_eq!(LOOKUPS.load(Ordering::Relaxed), 2);
    assert!(!client.http.initialized());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_providers_share_http_but_keep_request_credentials_separate() {
    let catalog = Arc::new(ModelCatalog::load_builtin().unwrap());
    let client = Arc::new(HttpModelClient::new(catalog, |name| Some(name.to_owned())));
    let barrier = Arc::new(Barrier::new(2));
    let start = |id| {
        let client = Arc::clone(&client);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            let route = client.catalog.resolve_route(id).unwrap();
            let (http, key) = client.prepare_request(route.provider).await.unwrap();
            assert_eq!(key.expose_secret(), route.provider.api_key_env);
            std::ptr::from_ref(http).addr()
        })
    };
    let openai = start("openai/gpt-5.4");
    let deepseek = start("deepseek/deepseek-flash");
    assert_eq!(openai.await.unwrap(), deepseek.await.unwrap());
}
