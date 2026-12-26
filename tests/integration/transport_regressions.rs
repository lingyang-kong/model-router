use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::common;

#[tokio::test]
async fn explicit_ownership_survives_discovery() {
    let a = common::serve(Router::new().fallback(|| async { Json(json!({"provider":"a"})) })).await;
    let b = common::serve(Router::new().fallback(|request: Request| async move {
        if request.uri().path() == "/models" {
            Json(json!({"data":[{"id":"worker"}]}))
        } else {
            Json(json!({"provider":"b"}))
        }
    }))
    .await;
    let gateway = common::serve_router(json!({
        "clients": {"openai": {"provider": "b"}},
        "providers": {
            "a": {"base_url": a.url, "auth": "none", "models": {"worker": {}}},
            "b": {"base_url": b.url, "auth": "none", "catalog": {"path": "/models", "format": "openai"}}
        },
        "routes": [{"path": "/models", "action": "catalog"}, {"action": "model"}]
    })).await;
    let client = common::http_client();
    let assert_owner = async || {
        let response: Value = client
            .post(format!("{}/responses", gateway.url))
            .json(&json!({"model": "worker"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["provider"], "a");
    };
    assert_owner().await;
    let refresh = client
        .get(format!("{}/models", gateway.url))
        .send()
        .await
        .unwrap();
    assert_eq!(refresh.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_owner().await;
}

#[tokio::test]
async fn sse_content_type_is_case_insensitive() {
    let event = json!({
        "type": "response.output_item.done",
        "item": {
            "type": "function_call",
            "namespace": "collaboration_compat",
            "name": "collaboration_compat.spawn_agent",
            "arguments": "{\"message\":\"unchanged\"}"
        }
    });
    let body = format!("data: {event}\n\n");
    let backend = common::serve(Router::new().fallback(move || {
        let body = body.clone();
        async move {
            Response::builder()
                .header("content-type", "Text/Event-Stream")
                .body(Body::from(body))
                .unwrap()
        }
    }))
    .await;
    let gateway = common::serve_router(json!({
        "clients": {"codex": {"provider": "a"}},
        "providers": {"a": {"base_url": backend.url, "auth": "none", "models": {"worker": {}}}},
        "routes": [{"action": "model"}]
    }))
    .await;
    let response = common::http_client()
        .post(format!("{}/responses", gateway.url))
        .header("originator", "codex_cli_rs")
        .json(&json!({"model": "worker", "input": [], "stream": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "Text/Event-Stream");
    let body = response.text().await.unwrap();
    let restored: Value = serde_json::from_str(
        body.strip_prefix("data: ")
            .unwrap()
            .strip_suffix("\n\n")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(restored["type"], "response.output_item.done");
    assert_eq!(restored["item"]["namespace"], "collaboration");
    assert_eq!(restored["item"]["name"], "spawn_agent");
    assert_eq!(restored["item"]["arguments"], event["item"]["arguments"]);
}
