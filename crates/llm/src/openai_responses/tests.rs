use super::build_responses_payload;
use crate::{CompletionRequest, ModelCatalog};

#[test]
fn responses_sends_upstream_model_id() {
    let catalog = ModelCatalog::load_builtin().unwrap();
    let request = CompletionRequest {
        model_id: "openai/gpt-5.4".to_owned(),
        system: String::new(),
        messages: Vec::new(),
        tools: Vec::new(),
    };
    let route = catalog.resolve_route(&request.model_id).unwrap();
    let body = build_responses_payload(&request, &route).unwrap();
    assert_eq!(body["model"], "gpt-5.4");
}
