use super::build_chat_payload;
use crate::{CompletionRequest, ModelCatalog};

#[test]
fn chat_and_deepseek_send_upstream_model_ids() {
    let catalog = ModelCatalog::load_builtin().unwrap();
    for (id, upstream) in [
        ("kimi/kimi-k3", "kimi-k3"),
        ("deepseek/deepseek-flash", "deepseek-flash"),
    ] {
        let request = CompletionRequest {
            model_id: id.to_owned(),
            system: String::new(),
            messages: Vec::new(),
            tools: Vec::new(),
        };
        let route = catalog.resolve_route(&request.model_id).unwrap();
        let body = build_chat_payload(&request, &route).unwrap();
        assert_eq!(body["model"], upstream);
    }
}
