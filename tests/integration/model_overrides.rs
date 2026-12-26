use std::collections::BTreeMap;
use std::time::Duration;

use axum::extract::ws::Message;
use axum::extract::{FromRequestParts, Request, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, body};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::time;
use tokio_tungstenite::tungstenite;

use crate::common;
use crate::common::Server;

async fn capture(name: &'static str, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    let hint = parts
        .headers
        .get("x-codex-routing-hint")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    if parts.headers.contains_key("upgrade") {
        return WebSocketUpgrade::from_request_parts(&mut parts, &())
            .await
            .unwrap()
            .on_upgrade(move |mut socket| async move {
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let body: Value = serde_json::from_str(&text).unwrap();
                    let result = json!({"provider": name, "hint": hint, "body": body});
                    socket
                        .send(Message::Text(result.to_string().into()))
                        .await
                        .unwrap();
                }
            });
    }
    let headers = parts
        .headers
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.to_string(), v.to_string())))
        .collect::<BTreeMap<_, _>>();
    let body = body::to_bytes(body, usize::MAX).await.unwrap();
    Json(json!({"provider": name, "headers": headers, "body": String::from_utf8_lossy(&body)}))
        .into_response()
}

async fn fixture() -> (Server, Server, Server) {
    let old = common::serve(Router::new().fallback(|request| capture("old", request))).await;
    let new = common::serve(Router::new().fallback(|request| capture("new", request))).await;
    let gateway = common::serve_router(json!({
        "model_overrides": {
            "gpt-5.6-luna": "gpt-6-luna",
            "gpt-5.6-sol": "gpt-6-sol",
            "gpt-6-sol": "gpt-6.2-sol",
            "gpt-6.1-sol": "gpt-6.2-sol",
            "worker-luna": "gpt-6-luna",
            "quick": "Qwen",
            "Qwen": "qwen-inference",
            "retired": "hidden",
            "hidden": ""
        },
        "providers": {
            "old": {"base_url": old.url, "auth": "none", "capabilities":{"websocket":true}, "models": {"gpt-5.6-luna": {}}},
            "new": {
                "base_url": new.url, "auth": "none", "capabilities":{"websocket":true},
                "models": {"gpt-6-luna": {}, "gpt-6.2-sol": {"capabilities":{"reasoning_effort_updates":false}}, "Qwen": {}}
            }
        },
        "clients": {"codex": {"provider": "old"}, "openai": {"provider": "old"}, "anthropic": {"provider": "old"}},
        "routes": [{"path": "/responses", "action": "model"}, {"action": "forward"}]
    })).await;
    (gateway, old, new)
}

#[tokio::test]
async fn http_overrides_follow_final_ownership_and_preserve_forward_requests() {
    let (gateway, _old, _new) = fixture().await;
    let client = common::http_client();
    for (header, value) in [
        ("originator", "codex_cli_rs"),
        ("originator", "other"),
        ("anthropic-version", "2023-06-01"),
    ] {
        for (model, target, provider) in [
            ("gpt-5.6-luna", "gpt-6-luna", "new"),
            ("gpt-5.6-sol", "gpt-6.2-sol", "new"),
            ("gpt-6.1-sol", "gpt-6.2-sol", "new"),
            ("worker-luna", "gpt-6-luna", "new"),
            ("worker-unknown", "worker-unknown", "old"),
            ("Worker-luna", "Worker-luna", "old"),
            ("quick", "qwen-inference", "old"),
            ("retired", "hidden", "old"),
            ("hidden", "hidden", "old"),
        ] {
            let response: Value = client
                .post(gateway.url.clone() + "/responses")
                .header(header, value)
                .header("x-codex-routing-hint", "other=kept;model=gpt-5.6-luna")
                .json(&json!({"model":model,"input":"hello"}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(response["provider"], provider);
            if value == "codex_cli_rs" {
                assert_eq!(
                    response["headers"]["x-codex-routing-hint"],
                    "other=kept;model=gpt-6-luna"
                );
            }
            let body: Value = serde_json::from_str(response["body"].as_str().unwrap()).unwrap();
            assert_eq!(body["model"], target);
            assert_eq!(body["input"], "hello");
        }
    }
    for (path, input) in [
        ("/responses", "{ \"model\": \"other\", \"input\": 1 }"),
        ("/other", "{ \"model\": \"gpt-5.6-luna\" }"),
    ] {
        let response: Value = client
            .post(gateway.url.clone() + path)
            .body(input)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["provider"], "old");
        assert_eq!(response["body"], input);
    }
    let input = br#"{"model":"gpt-5.6-luna","input":"compressed"}"#;
    let compressed = common::gzip(input).await;
    for originator in ["codex_cli_rs", "other"] {
        let response: Value = client
            .post(gateway.url.clone() + "/responses")
            .header("originator", originator)
            .header("content-encoding", "gzip")
            .header("content-md5", "stale")
            .body(compressed.clone())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["provider"], "new");
        assert!(response["headers"].get("content-encoding").is_none());
        assert!(response["headers"].get("content-md5").is_none());
        let body: Value = serde_json::from_str(response["body"].as_str().unwrap()).unwrap();
        assert_eq!(body["model"], "gpt-6-luna");
    }
}

#[tokio::test]
async fn websocket_override_rewrites_hint_and_frames_and_switches_provider() {
    let (gateway, _old, _new) = fixture().await;
    let request = common::codex_ws_request(&gateway, Some("gpt-5.6-sol"));
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    let mut send = async |body: Value| {
        socket
            .send(tungstenite::Message::Text(body.to_string().into()))
            .await
            .unwrap();
        let response = time::timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_slice::<Value>(&response.into_data()).unwrap()
    };
    let retry = send(json!({"type":"response.create","previous_response_id":"prev"})).await;
    assert_eq!(retry["error"]["code"], "previous_response_not_found");
    for (body, expected_provider, expected_model, expected_hint) in [
        (
            json!({"type":"response.create", "model":"gpt-5.6-luna"}),
            "new",
            Some("gpt-6-luna"),
            "model=gpt-6.2-sol",
        ),
        (
            json!({"type":"response.create"}),
            "new",
            None,
            "model=gpt-6.2-sol",
        ),
        (
            json!({"type":"response.create", "model":"worker-luna"}),
            "new",
            Some("gpt-6-luna"),
            "model=gpt-6.2-sol",
        ),
        (
            json!({"type":"response.create", "model":"gpt-5.6-sol"}),
            "new",
            Some("gpt-6.2-sol"),
            "model=gpt-6.2-sol",
        ),
        (
            json!({"type":"response.create", "model":"retired"}),
            "old",
            Some("hidden"),
            "model=hidden",
        ),
        (
            json!({"type":"response.create", "model":"hidden"}),
            "old",
            Some("hidden"),
            "model=hidden",
        ),
        (
            json!({"type":"response.create", "model":"gpt-5.6-luna"}),
            "new",
            Some("gpt-6-luna"),
            "model=gpt-6-luna",
        ),
        (
            json!({"type":"response.create", "model":"gpt-5.6-sol"}),
            "new",
            Some("gpt-6.2-sol"),
            // Both models use this connection; its handshake remains fixed.
            "model=gpt-6-luna",
        ),
    ] {
        let response = send(body).await;
        assert_eq!(response["provider"], expected_provider);
        assert_eq!(response["hint"], expected_hint);
        assert_eq!(response["body"]["model"], json!(expected_model));
    }
}
