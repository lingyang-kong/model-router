use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::ws::Message;
use axum::extract::{State, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::{SinkExt, StreamExt, stream};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time;
use tokio_tungstenite::tungstenite;

use crate::common;
use crate::common::Server;

fn deep_schema() -> String {
    let depth = 140;
    let mut schema = String::from(r#"{"type":"object","properties":{"#);
    schema.push_str(&r#""level":{"type":"object","properties":{"#.repeat(depth));
    schema.push_str(r#""leaf":{"type":"string"}"#);
    schema.push_str(&"}".repeat(depth * 2 + 2));
    schema
}

async fn gateway(upstream: &Server) -> Server {
    common::serve_router(json!({
        "clients": {"codex": {"provider":"api"}, "openai": {"provider":"api"}},
        "providers": {"api": {
            "base_url": upstream.url, "auth": "none", "capabilities": {"websocket": true},
            "models": {"publisher/model": {}}
        }},
        "routes": [{"action": "model"}]
    }))
    .await
}

async fn forwarded_body(body: &str) -> String {
    let upstream = common::serve(Router::new().fallback(|bytes: Bytes| async move { bytes })).await;
    let gateway = gateway(&upstream).await;
    common::http_client()
        .post(format!("{}/responses", gateway.url))
        .header("originator", "codex_cli_rs")
        .body(body.to_owned())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap()
}

fn ordinary_tool() -> String {
    format!(
        r#"{{"type":"function","name":"ordinary","parameters":{}}}"#,
        deep_schema()
    )
}

const COLLABORATION: &str = r#"{"type":"namespace","name":"collaboration","tools":[
    {"type":"function","name":"spawn_agent","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}}
]}"#;

fn assert_adapted(wire: &str) {
    assert!(wire.contains(r#""name":"collaboration_compat""#));
    assert!(wire.contains(r#""name":"ordinary""#));
    assert!(wire.contains(&deep_schema()));
    assert!(!wire.contains(r#""encrypted""#));
}

#[tokio::test]
async fn marked_http_request_with_only_ordinary_deep_schema_forwards_exactly() {
    let body = format!(
        r#"{{"model":"gpt-test","input":"line\nvalue","tools":[{}]}}"#,
        ordinary_tool()
    );
    assert_eq!(forwarded_body(&body).await, body);
}

#[tokio::test]
async fn marked_http_requests_adapt_collaboration_and_preserve_deep_ordinary_schema() {
    let body = format!(
        r#"{{"model":"gpt-test","input":"line\nvalue","tools":[{COLLABORATION},{}]}}"#,
        ordinary_tool()
    );
    let wire = forwarded_body(&body).await;
    assert_adapted(&wire);
    assert!(wire.contains(r#""input":"line\nvalue""#));
}

#[tokio::test]
async fn marked_websocket_response_create_adapts_collaboration_beside_deep_schema() {
    let (sender, mut receiver) = mpsc::channel(1);
    let upstream = common::serve(Router::new().fallback(move |ws: WebSocketUpgrade| {
        let sender = sender.clone();
        async move {
            ws.on_upgrade(move |mut socket| async move {
                if let Some(Ok(Message::Text(text))) = socket.recv().await {
                    sender.send(text).await.unwrap();
                    let _ = socket.recv().await;
                }
            })
        }
    }))
    .await;
    let gateway = gateway(&upstream).await;
    let request = common::codex_ws_request(&gateway, Some("publisher/model"));
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    let body = format!(
        r#"{{"type":"response.create","model":"publisher/model","tools":[{},{COLLABORATION}]}}"#,
        ordinary_tool()
    );
    socket
        .send(tungstenite::Message::Text(body.into()))
        .await
        .unwrap();
    let wire = time::timeout(Duration::from_secs(2), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_adapted(&wire);
    socket.close(None).await.unwrap();
}

#[tokio::test]
async fn http_response_restoration_preserves_deep_opaque_output() {
    let deep = format!(r#"{{"opaque":{}}}"#, deep_schema());
    let response_body = format!(
        r#"{{"object":"response","output":[
        {{"type":"function_call","namespace":"collaboration_compat","name":"spawn_agent","call_id":"c1","arguments":"{{}}"}},
        {{"type":"opaque","payload":{deep}}}
    ]}}"#
    );
    let upstream = common::serve(
        Router::new()
            .fallback(|State(body): State<String>| async move {
                ([("content-type", "application/json")], body)
            })
            .with_state(response_body),
    )
    .await;
    let gateway = gateway(&upstream).await;
    let response = common::http_client()
        .post(format!("{}/responses", gateway.url))
        .header("originator", "codex_cli_rs")
        .body(r#"{"model":"gpt-test","input":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let output = response.text().await.unwrap();
    type Object<'a> = BTreeMap<String, &'a RawValue>;
    let root: Object = serde_json::from_str(&output).unwrap();
    let items: Vec<&RawValue> = serde_json::from_str(root["output"].get()).unwrap();
    let function: Value = serde_json::from_str(items[0].get()).unwrap();
    assert_eq!(function["namespace"], "collaboration");
    assert_eq!(function["name"], "spawn_agent");
    let opaque: Object = serde_json::from_str(items[1].get()).unwrap();
    assert_eq!(opaque["payload"].get(), deep);
}

async fn read_open_sse(first: &'static [u8], codex: bool, terminator: &[u8]) -> Vec<u8> {
    let upstream = common::serve(Router::new().fallback(move || async move {
        let prefix = stream::once(async move { Ok::<_, io::Error>(Bytes::from_static(first)) });
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(prefix.chain(stream::pending())))
            .unwrap()
    }))
    .await;
    let gateway = gateway(&upstream).await;
    let mut request = common::http_client()
        .post(format!("{}/responses", gateway.url))
        .body(r#"{"model":"gpt-test","input":[]}"#);
    if codex {
        request = request.header("originator", "codex_cli_rs");
    }
    time::timeout(Duration::from_secs(2), async {
        let mut response = request.send().await.unwrap().error_for_status().unwrap();
        let mut arrived = Vec::new();
        while !arrived.ends_with(terminator) {
            let chunk = response
                .chunk()
                .await
                .unwrap()
                .expect("SSE ended before dispatch");
            arrived.extend_from_slice(&chunk);
        }
        arrived
    })
    .await
    .expect("SSE dispatch waited for more upstream bytes")
}

#[tokio::test]
async fn sse_comment_and_cr_only_event_are_dispatched_without_waiting_for_lf_or_eof() {
    assert_eq!(read_open_sse(b":ping\n", true, b"\n").await, b":ping\n");
    let event = b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"namespace\":\"collaboration_compat\",\"name\":\"spawn_agent\",\"arguments\":\"{}\"}}\r\r";
    let arrived = read_open_sse(event, true, b"\n\n").await;
    let data = arrived.strip_prefix(b"data: ").unwrap();
    let value: Value = serde_json::from_slice(data).unwrap();
    assert_eq!(value["item"]["namespace"], "collaboration");
}

#[tokio::test]
async fn unmarked_sse_preserves_original_line_endings() {
    let first = b"data: one\r: heartbeat\n\ndata: two\n\n";
    assert_eq!(read_open_sse(first, false, b"two\n\n").await, first);
}
