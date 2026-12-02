use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::{Request, State},
    http::StatusCode,
};
use model_router::router;
use serde_json::{Value, json};

use crate::common::*;

#[tokio::test]
async fn configured_capabilities_override_provider_defaults_without_probes() {
    async fn source(
        State(requests): State<Arc<Mutex<Vec<String>>>>,
        request: Request,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(request.uri().path().to_owned());
        Json(json!({"data":[
            {"id":"worker", "capabilities":{"tool_search":true}},
            {"id":"other", "capabilities":{"images":false}}
        ], "paths":{"/v1/tools":{"get":{}}}}))
    }
    let fixture = Fixture::new().await;
    std::fs::write(
        fixture.root.path().join("donor.json"),
        json!({"models":[{
            "slug":"donor", "use_responses_lite":true, "supports_search_tool":true,
            "supports_reasoning_effort_updates":true, "input_modalities":["text","image"]
        }]})
        .to_string(),
    )
    .unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let source = serve(Router::new().fallback(source).with_state(requests.clone())).await;
    let config = parse_config(&json!({
        "clients":{"openai":{"provider":"custom","format":"codex"}},
        "providers":{
            "donor":{"base_url":source.url,"auth":"none","catalog":{"file":"donor.json","format":"codex"}},
            "custom":{"base_url":source.url,"auth":"none","catalog":{"path":"/catalog","format":"openai"},
                "capabilities":{"tool_search":true,"responses_lite":true},
                "defaults":{"extends":{"provider":"donor","model":"donor"},
                    "capabilities":{"tool_search":false,"responses_lite":false}},
                "models":{"worker":{"capabilities":{"tool_search":true,"responses_lite":true}}}}
        },
        "routes":[{"method":"GET","path":"/models","action":"catalog"},{"action":"model"}]
    }).to_string(), fixture.root.path()).unwrap();
    let gateway = serve(router(config).unwrap()).await;
    let response = fixture
        .client
        .get(format!("{}/models", gateway.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let catalog: Value = response.json().await.unwrap();
    let models = catalog["models"].as_array().unwrap();
    let worker = models.iter().find(|row| row["slug"] == "worker").unwrap();
    let other = models.iter().find(|row| row["slug"] == "other").unwrap();
    assert_eq!(worker["supports_search_tool"], true);
    assert_eq!(worker["use_responses_lite"], true);
    assert_ne!(other["supports_search_tool"], true);
    assert_ne!(other["use_responses_lite"], true);
    assert_eq!(other["supports_reasoning_effort_updates"], true);
    assert_eq!(other["input_modalities"], json!(["text", "image"]));
    assert_eq!(*requests.lock().unwrap(), vec!["/catalog"]);
}
