use std::io::Cursor;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use async_compression::tokio::bufread::GzipEncoder;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{FromRequestParts, Request, State},
    http::HeaderMap,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use model_router::router;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, BufReader};
use tokio::{sync::Notify, time::timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{self, client::IntoClientRequest},
};

use crate::common::{Server, parse_config, serve};

#[derive(Clone)]
struct Captured {
    body: Vec<u8>,
    path: String,
    headers: HeaderMap,
}

type Captures = Arc<Mutex<Vec<Captured>>>;

#[derive(Clone)]
struct Upstream {
    seen: Captures,
    calls: Arc<AtomicUsize>,
    mode: Arc<Mutex<String>>,
    entered: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
    compatibility_mode: Arc<Mutex<String>>,
    close_websocket: Arc<Notify>,
}

async fn endpoint(State(state): State<Upstream>, request: Request) -> Response {
    if request.headers().get("upgrade").is_some() {
        let (mut parts, _) = request.into_parts();
        let upgrade = axum::extract::WebSocketUpgrade::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        let headers = parts.headers;
        return upgrade.on_upgrade(move |mut socket| async move {
            use axum::extract::ws::Message;
            loop {
                let incoming = tokio::select! {
                    _ = state.close_websocket.notified() => {
                        let _ = socket.send(Message::Close(None)).await;
                        break;
                    }
                    incoming = socket.recv() => incoming,
                };
                let Some(Ok(message)) = incoming else { break };
                let bytes = match message { Message::Text(t) => t.as_bytes().to_vec(), Message::Binary(b) => b.to_vec(), Message::Close(_) => break, _ => continue };
                state.seen.lock().unwrap().push(Captured { body: bytes.clone(), path: String::new(), headers: headers.clone() });
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                if state.compatibility_mode.lock().unwrap().as_str() == "native-text-agent"
                    && has_agent_message(&value)
                {
                    let response = json!({"type":"error","status":400,"error":{"message":"Unsupported Responses API input item type: 'agent_message'"}});
                    if socket.send(Message::Text(response.to_string().into())).await.is_err() { break; }
                    continue;
                }
                let response = json!({"type":"response.created","stream_id":value.get("stream_id"),"response":{"id":"upstream-response"}});
                if socket.send(Message::Text(response.to_string().into())).await.is_err() { break; }
                let response = json!({"type":"response.completed","response":{"id":"upstream-response","status":"completed"}});
                if socket.send(Message::Text(response.to_string().into())).await.is_err() { break; }
            }
        });
    }
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().to_owned();
    let headers = parts.headers;
    let has_idempotency_key = headers.contains_key("idempotency-key");
    let bytes = to_bytes(body, usize::MAX).await.unwrap().to_vec();
    state.seen.lock().unwrap().push(Captured {
        body: bytes.clone(),
        path,
        headers,
    });
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(
        !value["input"].as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item["type"] == "__model_router_capability_check__")
        }),
        "unexpected capability probe"
    );
    let call = state.calls.fetch_add(1, Ordering::SeqCst);
    if state.compatibility_mode.lock().unwrap().as_str() == "native-text-agent"
        && has_agent_message(&value)
    {
        return (StatusCode::BAD_REQUEST, Json(json!({"error":{"message":"Unsupported Responses API input item type: 'agent_message'"}}))).into_response();
    }
    let mode = state.mode.lock().unwrap().clone();
    if state.compatibility_mode.lock().unwrap().as_str() != "custom" {
        let mut response = Response::new(Body::from(bytes));
        response
            .headers_mut()
            .insert("content-type", "application/json".parse().unwrap());
        return response;
    }
    if value["input"].as_array().is_some_and(|a| {
        a.last().is_some_and(|v| {
            v["type"] == "compaction_trigger"
                || v.to_string().contains("Summarize the preceding history")
        })
    }) || (value["store"] == false && value["tools"] == json!([]))
    {
        state.entered.notify_one();
        if mode == "overflow" && has_idempotency_key {
            return (
                StatusCode::CONFLICT,
                Json(json!({"error":{"message":"internal summary reused caller idempotency key"}})),
            )
                .into_response();
        }
        if mode == "delay" {
            struct Guard(Arc<AtomicBool>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _guard = Guard(state.cancelled.clone());
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        if mode == "overflow" && call == 0 {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":{"code":"context_length_exceeded","message":"too long"}})),
            )
                .into_response();
        }
        if mode == "http_error" {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":{"message":"failed"}})),
            )
                .into_response();
        }
        if mode == "gzip_400" || mode == "gzip_503" {
            let mut compressed = Vec::new();
            GzipEncoder::new(BufReader::new(Cursor::new(
                br#"{"error":{"message":"unavailable"}}"#.to_vec(),
            )))
            .read_to_end(&mut compressed)
            .await
            .unwrap();
            let status = if mode == "gzip_400" {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            return Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .header("content-encoding", "gzip")
                .header("retry-after", "30")
                .body(Body::from(compressed))
                .unwrap();
        }
        if mode == "empty" {
            return Json(json!({"status":"completed","output":[]})).into_response();
        }
        if mode == "refusal" {
            return Json(json!({"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"refusal","refusal":"no"}]}]})).into_response();
        }
        if mode == "incomplete" {
            return Json(json!({"status":"incomplete","output":[]})).into_response();
        }
        if mode == "tool" {
            return Json(
                json!({"status":"completed","output":[{"type":"function_call","call_id":"x"}]}),
            )
            .into_response();
        }
        return Json(json!({"id":"upstream-summary","model":"provider-default","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"remembered state"}]}]})).into_response();
    }
    let mut response = Response::new(Body::from(bytes));
    response
        .headers_mut()
        .insert("content-type", "application/json".parse().unwrap());
    response
}

fn has_agent_message(value: &Value) -> bool {
    value["input"]
        .as_array()
        .is_some_and(|items| items.iter().any(|item| item["type"] == "agent_message"))
}

struct Fixture {
    pub server: Server,
    _backend: Server,
    pub upstream: Upstream,
    pub client: reqwest::Client,
}
async fn fixture(mode: &str, compatibility_mode: &str) -> Fixture {
    fixture_with_provider(
        mode,
        compatibility_mode,
        json!({"http_headers":{"x-provider-secret":"local-secret"}}),
    )
    .await
}

async fn fixture_with_provider(
    mode: &str,
    compatibility_mode: &str,
    mut provider: Value,
) -> Fixture {
    let upstream = Upstream {
        seen: Arc::new(Mutex::new(Vec::new())),
        calls: Arc::new(AtomicUsize::new(0)),
        mode: Arc::new(Mutex::new(mode.into())),
        entered: Arc::new(Notify::new()),
        cancelled: Arc::new(AtomicBool::new(false)),
        compatibility_mode: Arc::new(Mutex::new(compatibility_mode.into())),
        close_websocket: Arc::new(Notify::new()),
    };
    let backend = serve(
        Router::new()
            .fallback(endpoint)
            .with_state(upstream.clone()),
    )
    .await;
    let root = tempfile::tempdir().unwrap();
    if provider.get("capabilities").is_none() {
        provider["capabilities"] = json!({});
    }
    if compatibility_mode != "unknown"
        && provider["capabilities"].get("compaction_trigger").is_none()
    {
        provider["capabilities"]["compaction_trigger"] = json!(compatibility_mode != "custom");
    }
    if compatibility_mode == "native-text-agent" {
        provider["capabilities"]["agent_message"] = json!(false);
    }
    provider["base_url"] = json!(backend.url);
    provider["capabilities"]["websocket"] = json!(true);
    if provider.get("auth").is_none() {
        provider["auth"] = json!("none");
    }
    let config = parse_config(&json!({"clients":{"codex":{"provider":"api"},"openai":{"provider":"api"},"anthropic":{"provider":"api"}},"providers":{"api":provider},"routes":[{"action":"model"}]}).to_string(),root.path()).unwrap();
    let server = serve(router(config).unwrap()).await;
    Fixture {
        server,
        _backend: backend,
        upstream,
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
    }
}

fn request(input: Value, stream: bool) -> Value {
    json!({"model":"gpt-test","instructions":"retain this","stream":stream,"tools":[{"type":"function","name":"extra"}],"tool_choice":"auto","reasoning":{"effort":"high"},"max_output_tokens":512,"input":input})
}
fn trigger() -> Value {
    json!({"type":"compaction_trigger"})
}

fn summary_requests(seen: &[Captured]) -> Vec<Value> {
    seen.iter()
        .filter_map(|capture| serde_json::from_slice::<Value>(&capture.body).ok())
        .filter(|value| {
            !value["input"].as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|item| item["type"] == "__model_router_capability_check__")
            })
        })
        .collect()
}

fn is_probe(capture: &Captured) -> bool {
    serde_json::from_slice::<Value>(&capture.body)
        .ok()
        .and_then(|value| value["input"].as_array().cloned())
        .is_some_and(|items| {
            items
                .iter()
                .any(|item| item["type"] == "__model_router_capability_check__")
        })
}

#[tokio::test]
async fn text_trigger_summarizes_on_same_provider_and_streams_one_checkpoint_event() {
    let f = fixture_with_provider(
        "ok",
        "custom",
        json!({
            "http_headers":{"x-provider-secret":"local-secret"},
            "capabilities":{"compaction_trigger":false}
        }),
    )
    .await;
    let body = request(
        json!([{"type":"message","role":"user","content":"question"},{"type":"function_call","call_id":"call-1","name":"lookup"},{"type":"function_call_output","call_id":"call-1","output":"found"},trigger()]),
        true,
    );
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .header("idempotency-key", "logical-compaction")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let text = response.text().await.unwrap();
    let events: Vec<Value> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let done: Vec<_> = events
        .iter()
        .filter(|v| v["type"] == "response.output_item.done")
        .collect();
    assert_eq!(done.len(), 1);
    assert_eq!(
        done[0]["item"]["encrypted_content"],
        "model-router:compaction:v1:remembered state"
    );
    assert_eq!(
        events
            .iter()
            .filter(|v| v["type"] == "response.completed")
            .count(),
        1
    );
    let seen = f.upstream.seen.lock().unwrap();
    assert_eq!(summary_requests(&seen).len(), 1);
    assert_eq!(seen.len(), 1);
    let summary = summary_requests(&seen)[0].clone();
    assert_eq!(summary["stream"], false);
    assert_eq!(summary["store"], false);
    assert_eq!(summary["tools"], json!([]));
    assert_eq!(summary["tool_choice"], "none");
    assert_eq!(summary["instructions"], "retain this");
    assert_eq!(summary["reasoning"]["effort"], "high");
    assert_eq!(summary["max_output_tokens"], 512);
    let summary_capture = seen.iter().find(|capture| !is_probe(capture)).unwrap();
    assert_eq!(summary_capture.path, "/responses");
    assert!(!summary_capture.headers.contains_key("idempotency-key"));
    assert_eq!(
        summary_capture.headers.get("x-provider-secret").unwrap(),
        "local-secret"
    );
    assert!(summary_capture.headers.get("authorization").is_none());
    let input = summary["input"].as_array().unwrap();
    assert_eq!(input[1]["type"], "function_call");
    assert_eq!(input[2]["type"], "function_call_output");
    assert_eq!(input.last().unwrap()["role"], "user");
    assert!(
        input.last().unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("CONTEXT CHECKPOINT COMPACTION")
    );
    assert!(!String::from_utf8_lossy(&summary_capture.body).contains("compaction_trigger"));
}

#[tokio::test]
async fn compressed_summary_errors_are_decoded_and_keep_retry_advice() {
    for (mode, status) in [
        ("gzip_400", StatusCode::BAD_REQUEST),
        ("gzip_503", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let f = fixture(mode, "custom").await;
        let client = reqwest::Client::builder()
            .no_proxy()
            .no_gzip()
            .build()
            .unwrap();
        let response = client
            .post(format!("{}/responses", f.server.url))
            .header("originator", "codex_cli_rs")
            .json(&request(
                json!([{"type":"message","role":"user","content":"question"},trigger()]),
                false,
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert!(response.headers().get("content-encoding").is_none());
        assert_eq!(response.headers()["retry-after"], "30");
        assert_eq!(
            response.json::<Value>().await.unwrap(),
            json!({"error":{"message":"unavailable"}})
        );
    }
}

#[tokio::test]
async fn internal_requests_filter_provider_headers_for_the_selected_model() {
    let f = fixture_with_provider(
        "ok",
        "custom",
        json!({
            "http_headers":{"idempotency-key":"provider-static","x-provider-secret":"local-secret",
                "x-openai-internal-codex-responses-lite":"true"},
            "models":{"gpt-test":{"capabilities":{"responses_lite":false}}}
        }),
    )
    .await;
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .header("idempotency-key", "caller-key")
        .json(&request(json!([trigger()]), false))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let seen = f.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let headers = &seen[0].headers;
    assert!(!headers.contains_key("idempotency-key"));
    assert!(!headers.contains_key("x-openai-internal-codex-responses-lite"));
    assert_eq!(headers["x-provider-secret"], "local-secret");
}

#[tokio::test]
async fn omitted_http_model_summarizes_using_provider_default() {
    let f = fixture("ok", "custom").await;
    let mut body = request(
        json!([{"type":"message","role":"user","content":"history"},trigger()]),
        false,
    );
    body.as_object_mut().unwrap().remove("model");
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .header("idempotency-key", "default-model-compaction")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["model"], "provider-default");
    assert_eq!(response["output"][0]["type"], "compaction");
    let seen = f.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(!is_probe(&seen[0]));
    for capture in seen.iter() {
        let body: Value = serde_json::from_slice(&capture.body).unwrap();
        assert!(body.get("model").is_none());
        assert!(!capture.headers.contains_key("idempotency-key"));
    }
}

#[tokio::test]
async fn omitted_http_model_native_preserves_bytes_and_caller_key() {
    for compatibility_mode in ["native", "unknown"] {
        let f = fixture("ok", compatibility_mode).await;
        let raw = br#"{ "input": [{"type":"compaction_trigger"}], "stream":false }"#;
        let response = f
            .client
            .post(format!("{}/responses", f.server.url))
            .header("originator", "codex_cli_rs")
            .header("idempotency-key", "original-operation")
            .body(raw.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{compatibility_mode}");
        assert_eq!(
            response.bytes().await.unwrap().as_ref(),
            raw,
            "{compatibility_mode}"
        );
        let seen = f.upstream.seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "{compatibility_mode}");
        assert_eq!(seen[0].body, raw);
        assert_eq!(
            seen[0].headers.get("idempotency-key").unwrap(),
            "original-operation"
        );
    }
}

#[tokio::test]
async fn native_trigger_and_ordinary_native_request_are_forwarded_unchanged() {
    let f = fixture("ok", "native").await;
    let raw = br#"{ "model":"gpt-test", "input":[{"type":"compaction_trigger"}], "stream":false }"#;
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .body(raw.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(response.bytes().await.unwrap().as_ref(), raw);
    let seen = f.upstream.seen.lock().unwrap();
    assert!(!seen.iter().any(is_probe));
    assert_eq!(
        seen.iter().find(|capture| !is_probe(capture)).unwrap().body,
        raw
    );
}

#[tokio::test]
async fn filters_incompatible_replay_for_http_websocket_and_synthetic_compaction() {
    let f = fixture_with_provider(
        "ok",
        "custom",
        json!({"drop_input_item_types":["provider_call"],"capabilities":{"responses_lite":false},
            "models":{"gpt-test":{"capabilities":{"tool_call_namespace":false}}}}),
    )
    .await;
    let mut body = request(
        json!([
            {"type":"additional_tools","role":"developer","tools":[{"name":"parent-only"}]},
            {"type":"provider_call","call_id":"old-call","role":{"provider":"custom"}},
            {"type":"function_call_output","call_id":"old-call","output":"old result"},
            {"type":"message","role":"user","content":"provider_call"},
            {"type":"function_call","name":"collaboration.spawn_agent","call_id":"spawn","arguments":"{}"},
            {"type":"function_call_output","name":"collaboration.spawn_agent","call_id":"spawn","output":"done"}
        ]),
        false,
    );
    let mut expected_input = body["input"].as_array().unwrap()[3..].to_vec();
    for item in &mut expected_input[1..] {
        item["name"] = json!("spawn_agent");
    }
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .body(
            body.to_string()
                .replace("provider_call", r"provider\u005fcall"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let mut handshake = format!("{}/responses", f.server.url.replace("http:", "ws:"))
        .into_client_request()
        .unwrap();
    handshake
        .headers_mut()
        .insert("originator", "codex_cli_rs".parse().unwrap());
    let (mut socket, _) = connect_async(handshake).await.unwrap();
    socket
        .send(tungstenite::Message::Text(body.to_string().into()))
        .await
        .unwrap();
    timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    body["input"].as_array_mut().unwrap().push(trigger());
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let seen = f.upstream.seen.lock().unwrap();
    let forwarded = summary_requests(&seen);
    assert_eq!(forwarded.len(), 3);
    for request in &forwarded[..2] {
        assert_eq!(request["input"], json!(expected_input));
        assert_eq!(request["tools"], body["tools"]);
    }
    let summary_input = forwarded[2]["input"].as_array().unwrap();
    assert_eq!(&summary_input[..summary_input.len() - 1], expected_input);
}

#[tokio::test]
async fn lite_only_input_uses_configured_capability_without_probing() {
    let message = json!({"type":"message","role":"user","content":"child task"});
    let body = json!({"input":[
            {"type":"additional_tools","role":"developer","tools":[]},
            message
    ]});
    for capabilities in [json!({}), json!({"responses_lite":false})] {
        let f = fixture_with_provider("ok", "custom", json!({"capabilities":capabilities})).await;
        let response = f
            .client
            .post(format!("{}/responses", f.server.url))
            .header("originator", "codex_cli_rs")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let expected = if capabilities["responses_lite"] == false {
            json!({"input":[message]})
        } else {
            body.clone()
        };
        assert_eq!(response.json::<Value>().await.unwrap(), expected);
        assert_eq!(f.upstream.seen.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn configured_filter_applies_to_responses_without_a_codex_originator() {
    let f = fixture_with_provider(
        "ok",
        "unknown",
        json!({"drop_input_item_types":["provider_call"]}),
    )
    .await;
    let input = json!([{"type":"provider_call","call_id":"old"},
        {"type":"function_call_output","call_id":"old","output":"done"},
        {"type":"message","role":"user","content":"continue"}]);
    let response = f
        .client
        .post(format!("{}/v1/responses", f.server.url))
        .json(&json!({"input":input}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"input":[input[2]]})
    );
    assert_eq!(f.upstream.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn mixed_tool_declarations_are_forwarded_when_lite_is_unspecified() {
    let f = fixture("ok", "unknown").await;
    let body =
        r#"{ "tools":[], "input":[{"type":"additional_tools","role":"developer","tools":[]}] }"#;
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.bytes().await.unwrap(), body.as_bytes());
    let seen = f.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(!is_probe(&seen[0]));
}

#[tokio::test]
async fn native_compaction_composes_multiagent_adaptation_over_http_and_websocket() {
    for websocket in [false, true] {
        let f = fixture("ok", "native-text-agent").await;
        let mut socket = if websocket {
            let mut handshake = format!("{}/responses", f.server.url.replace("http:", "ws:"))
                .into_client_request()
                .unwrap();
            handshake
                .headers_mut()
                .insert("originator", "codex_cli_rs".parse().unwrap());
            handshake
                .headers_mut()
                .insert("x-codex-routing-hint", "model=gpt-test".parse().unwrap());
            Some(connect_async(handshake).await.unwrap().0)
        } else {
            None
        };
        for compact in [false, true] {
            let mut body = json!({"model":"gpt-test", "tools":[{"type":"namespace","name":"collaboration","tools":[]}], "input":[
                {"type":"agent_message","author":"worker","recipient":"parent","content":[{"type":"input_text","text":"history"}]},
                {"type":"function_call","namespace":"collaboration","name":"send_message","call_id":"c1","arguments":"{}"},
                {"type":"function_call_output","call_id":"c1","output":"done"}
            ]});
            if compact {
                body["input"].as_array_mut().unwrap().push(trigger());
            }
            if let Some(socket) = socket.as_mut() {
                socket
                    .send(tungstenite::Message::Text(body.to_string().into()))
                    .await
                    .unwrap();
                for expected in ["response.created", "response.completed"] {
                    let reply = timeout(Duration::from_secs(2), socket.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    let event: Value = serde_json::from_slice(&reply.into_data()).unwrap();
                    assert_eq!(event["type"], expected);
                }
            } else {
                let response = f
                    .client
                    .post(format!("{}/responses", f.server.url))
                    .header("originator", "codex_cli_rs")
                    .json(&body)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
            }
            let seen = f.upstream.seen.lock().unwrap();
            let forwarded = summary_requests(&seen);
            let adapted = forwarded.last().unwrap();
            assert_eq!(adapted["input"][0]["type"], "message");
            assert!(adapted["input"][0].to_string().contains("history"));
            assert_eq!(adapted["tools"][0]["name"], "collaboration_compat");
            assert_eq!(adapted["input"][1]["namespace"], "collaboration_compat");
            assert_eq!(adapted["input"][2], body["input"][2]);
            assert_eq!(
                adapted["input"].as_array().unwrap().len(),
                if compact { 4 } else { 3 }
            );
            if compact {
                assert_eq!(adapted["input"][3], trigger());
            }
            // Native WebSocket requests use the upstream WebSocket.
            assert_eq!(
                f.upstream.calls.load(Ordering::SeqCst),
                if websocket { 0 } else { forwarded.len() }
            );
        }
        if let Some(mut socket) = socket {
            socket.close(None).await.unwrap();
        }
    }
}

#[tokio::test]
async fn checkpoints_rehydrate_for_repeat_text_compaction_and_native_mode_switch() {
    let f = fixture("ok", "custom").await;
    let first = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .json(&request(
            json!([{"type":"message","role":"user","content":"first"},trigger()]),
            false,
        ))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let saved = first["output"][0].clone();
    let repeated = request(
        json!([saved.clone(),{"type":"message","role":"user","content":"second"},trigger()]),
        false,
    );
    f.client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .json(&repeated)
        .send()
        .await
        .unwrap();
    let seen = f.upstream.seen.lock().unwrap().clone();
    let summaries = summary_requests(&seen);
    assert_eq!(summaries.len(), 2);
    let second = summaries[1].clone();
    assert!(
        second["input"][0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("remembered state")
    );
    let native = fixture("ok", "native").await;
    let response = native.client.post(format!("{}/responses", native.server.url)).header("originator", "codex_cli_rs").json(&json!({"model":"gpt-test","input":[saved,{"type":"message","role":"user","content":"continue"}]})).send().await.unwrap();
    let native_input: Value = summary_requests(&native.upstream.seen.lock().unwrap())[0].clone();
    assert_eq!(native_input["input"][0]["type"], "message");
    assert!(
        native_input["input"][0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("remembered state")
    );
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn failures_never_emit_a_checkpoint_and_only_context_overflow_retries_after_safe_trim() {
    for mode in ["http_error", "empty", "refusal", "incomplete", "tool"] {
        let f = fixture(mode, "custom").await;
        let response = f
            .client
            .post(format!("{}/responses", f.server.url))
            .header("originator", "codex_cli_rs")
            .json(&request(
                json!([{"type":"message","role":"user","content":"latest"},trigger()]),
                false,
            ))
            .send()
            .await
            .unwrap();
        assert!(
            !response
                .text()
                .await
                .unwrap()
                .contains("model-router:compaction:v1:"),
            "{mode}"
        );
        assert_eq!(
            summary_requests(&f.upstream.seen.lock().unwrap()).len(),
            1,
            "{mode}"
        );
    }
    let f = fixture("overflow", "custom").await;
    let input = json!([{"type":"message","role":"system","content":"system"},{"type":"message","role":"developer","content":"developer"},{"type":"function_call","call_id":"c1","name":"old"},{"type":"message","role":"user","content":"middle"},{"type":"function_call_output","call_id":"c1","output":"old result"},{"type":"message","role":"user","content":"latest"},trigger()]);
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .header("idempotency-key", "overflow-compaction")
        .json(&request(input, false))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let seen = f.upstream.seen.lock().unwrap().clone();
    let summaries = summary_requests(&seen);
    assert_eq!(summaries.len(), 2);
    assert!(
        seen.iter()
            .all(|capture| !capture.headers.contains_key("idempotency-key"))
    );
    let retried = summaries[1].clone();
    let input = retried["input"].as_array().unwrap();
    assert_eq!(input[0]["content"], "system");
    assert_eq!(input[1]["content"], "developer");
    assert_eq!(input.iter().filter(|v| v["call_id"] == "c1").count(), 0);
    assert_eq!(input.iter().filter(|v| v["content"] == "latest").count(), 1);
}

#[tokio::test]
async fn unknown_checkpoint_without_trigger_is_passed_to_provider() {
    let body =
        json!({"model":"gpt-test","input":[{"type":"compaction","encrypted_content":"opaque"}]});
    let custom = fixture("ok", "custom").await;
    let raw = serde_json::to_vec(&body).unwrap();
    let response = custom
        .client
        .post(format!("{}/responses", custom.server.url))
        .header("originator", "codex_cli_rs")
        .body(raw.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(custom.upstream.seen.lock().unwrap()[0].body, raw);
    let native = fixture("ok", "native").await;
    native
        .client
        .post(format!("{}/responses", native.server.url))
        .header("originator", "codex_cli_rs")
        .body(raw.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(native.upstream.seen.lock().unwrap()[0].body, raw);
}

#[tokio::test]
async fn dropping_sse_cancels_pending_summary_request() {
    let f = fixture("delay", "custom").await;
    let client = f.client.clone();
    let url = format!("{}/responses", f.server.url);
    let task = tokio::spawn(async move {
        client
            .post(url)
            .header("originator", "codex_cli_rs")
            .json(&request(
                json!([{"type":"message","role":"user","content":"x"},trigger()]),
                true,
            ))
            .send()
            .await
    });
    timeout(Duration::from_secs(2), f.upstream.entered.notified())
        .await
        .unwrap();
    // The response begins with a heartbeat while the summary is pending.
    let response = task.await.unwrap().unwrap();
    let mut stream = response.bytes_stream();
    let _ = timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap();
    drop(stream);
    timeout(Duration::from_secs(2), async {
        while !f.upstream.cancelled.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn websocket_summary_uses_handshake_model_unless_body_overrides_it() {
    for body_model in [None, Some("body-model")] {
        let f = fixture("ok", "custom").await;
        let mut handshake = format!("{}/responses", f.server.url.replace("http:", "ws:"))
            .into_client_request()
            .unwrap();
        handshake
            .headers_mut()
            .insert("originator", "codex_cli_rs".parse().unwrap());
        handshake.headers_mut().insert(
            "x-codex-routing-hint",
            "model=handshake-model".parse().unwrap(),
        );
        handshake
            .headers_mut()
            .insert("idempotency-key", "websocket-operation".parse().unwrap());
        let (mut socket, _) = timeout(Duration::from_secs(2), connect_async(handshake))
            .await
            .unwrap()
            .unwrap();
        let mut body =
            json!({"input":[{"type":"message","role":"user","content":"history"},trigger()]});
        if let Some(model) = body_model {
            body["model"] = json!(model);
        }
        socket
            .send(tungstenite::Message::Text(body.to_string().into()))
            .await
            .unwrap();
        loop {
            let message = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let event: Value = serde_json::from_slice(&message.into_data()).unwrap();
            assert_ne!(event["type"], "error", "{event}");
            if event["type"] == "response.completed" {
                break;
            }
        }
        let seen = f.upstream.seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert!(!is_probe(&seen[0]));
        for capture in &seen {
            assert_eq!(capture.path, "/responses");
            let body: Value = serde_json::from_slice(&capture.body).unwrap();
            assert_eq!(body["model"], body_model.unwrap_or("handshake-model"));
            assert!(!capture.headers.contains_key("idempotency-key"));
        }
        timeout(Duration::from_secs(2), socket.close(None))
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn websocket_trigger_uses_http_summary_and_native_messages_still_forward() {
    let f = fixture("ok", "custom").await;
    let url = format!("{}/responses", f.server.url.replace("http:", "ws:"));
    let mut request = url.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", "Bearer client".parse().unwrap());
    request
        .headers_mut()
        .insert("originator", "codex_cli_rs".parse().unwrap());
    request
        .headers_mut()
        .insert("x-codex-routing-hint", "model=gpt-test".parse().unwrap());
    let (mut socket, _) = connect_async(request).await.unwrap();
    socket.send(tungstenite::Message::Text(json!({"model":"gpt-test","stream_id":"s-1","input":[{"type":"message","role":"user","content":"history"},trigger()]}).to_string().into())).await.unwrap();
    let event: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(event["type"], "response.created");
    assert_eq!(event["stream_id"], "s-1");
    let synthetic_id = event["response"]["id"].as_str().unwrap().to_owned();
    let event: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(event["type"], "response.output_item.added");
    assert_eq!(event["item"]["type"], "compaction");
    let done: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(done["type"], "response.output_item.done");
    let completed: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(completed["type"], "response.completed");
    let native = json!({"model":"gpt-test","input":[{"type":"message","role":"user","content":"ordinary native websocket request"}]});
    socket
        .send(tungstenite::Message::Text(native.to_string().into()))
        .await
        .unwrap();
    let reply: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(reply["type"], "response.created");
    let seen = f.upstream.seen.lock().unwrap().clone();
    assert_eq!(
        serde_json::from_slice::<Value>(&seen.last().unwrap().body).unwrap(),
        native
    );
    let native_completed: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(native_completed["type"], "response.completed");
    socket
        .send(tungstenite::Message::Text(
            json!({"model":"gpt-test","previous_response_id":synthetic_id,"input":[]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let error: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(error["error"]["code"], "previous_response_not_found");
    socket.send(tungstenite::Message::Text(json!({"model":"gpt-test","input":[{"type":"message","role":"user","content":"full replay"},trigger()]}).to_string().into())).await.unwrap();
    let replay: Value =
        serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(replay["type"], "response.created");
    socket.close(None).await.unwrap();
}

#[tokio::test]
async fn closing_either_websocket_hop_cancels_pending_http_summary() {
    for upstream in [false, true] {
        let f = fixture("delay", "custom").await;
        let url = format!("{}/responses", f.server.url.replace("http:", "ws:"));
        let mut request = url.into_client_request().unwrap();
        request
            .headers_mut()
            .insert("originator", "codex_cli_rs".parse().unwrap());
        request
            .headers_mut()
            .insert("x-codex-routing-hint", "model=gpt-test".parse().unwrap());
        let (mut socket, _) = connect_async(request).await.unwrap();
        socket.send(tungstenite::Message::Text(json!({"model":"gpt-test","stream_id":"cancel-1","input":[{"type":"message","role":"user","content":"history"},trigger()]}).to_string().into())).await.unwrap();
        timeout(Duration::from_secs(2), f.upstream.entered.notified())
            .await
            .unwrap();
        if upstream {
            f.upstream.close_websocket.notify_one();
            let close = timeout(Duration::from_secs(2), socket.next())
                .await
                .expect("upstream closure was hidden by pending compaction")
                .unwrap()
                .unwrap();
            assert!(close.is_close());
        } else {
            socket.close(None).await.unwrap();
        }
        timeout(Duration::from_secs(2), async {
            while !f.upstream.cancelled.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn lite_follows_the_resolved_model_over_http_and_a_reused_websocket() {
    const HEADER: &str = "x-openai-internal-codex-responses-lite";
    const MARKER: &str = "ws_request_header_x_openai_internal_codex_responses_lite";
    for provider_lite in [true, false] {
        let headers = if provider_lite {
            json!({(HEADER):"true"})
        } else {
            json!({})
        };
        let f = fixture_with_provider(
            "ok",
            "native",
            json!({
                "auth":"passthrough",
                "http_headers":headers,
                "capabilities":{"responses_lite":provider_lite},
                "models":{"exception":{"capabilities":{"responses_lite":!provider_lite}}}
            }),
        )
        .await;
        let mut handshake = format!("{}/responses", f.server.url.replace("http:", "ws:"))
            .into_client_request()
            .unwrap();
        handshake
            .headers_mut()
            .insert("originator", "codex_cli_rs".parse().unwrap());
        handshake
            .headers_mut()
            .insert(HEADER, "true".parse().unwrap());
        let (mut socket, _) = connect_async(handshake).await.unwrap();
        for (model, lite) in [("default", provider_lite), ("exception", !provider_lite)] {
            let mut body = json!({"model":model,"input":[],"reasoning":{"context":"all_turns"}});
            let response = f
                .client
                .post(format!("{}/responses", f.server.url))
                .header("originator", "codex_cli_rs")
                .header(HEADER, "true")
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            body["type"] = json!("response.create");
            body["client_metadata"] = json!({(MARKER):"true"});
            socket
                .send(tungstenite::Message::Text(body.to_string().into()))
                .await
                .unwrap();
            for _ in 0..2 {
                timeout(Duration::from_secs(2), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            }
            let seen = f.upstream.seen.lock().unwrap();
            let [http, ws] = seen.last_chunk().unwrap();
            assert_eq!(http.headers.contains_key(HEADER), lite);
            assert!(!ws.headers.contains_key(HEADER));
            let http: Value = serde_json::from_slice(&http.body).unwrap();
            let ws: Value = serde_json::from_slice(&ws.body).unwrap();
            assert_eq!(
                http["reasoning"],
                if lite {
                    json!({"context":"all_turns"})
                } else {
                    json!({})
                }
            );
            assert_eq!(ws["reasoning"], http["reasoning"]);
            assert_eq!(
                ws["client_metadata"][MARKER].as_str(),
                lite.then_some("true")
            );
        }
    }
}

#[tokio::test]
async fn lite_tool_declarations_are_promoted_for_classic_responses() {
    let f = fixture_with_provider(
        "ok",
        "native",
        json!({"capabilities":{"responses_lite":false,"tool_search":false,"web_search":false}}),
    )
    .await;
    let call = json!({"type":"function","name":"exec","parameters":{"type":"object"}});
    let namespace = json!({"type":"namespace","name":"external","description":"External tools",
        "tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]});
    let input = json!([
        {"type":"additional_tools","role":"developer","tools":[
            {"type":"namespace","name":"functions","tools":[call]},
            namespace,
            {"type":"web_search"},
            {"type":"tool_search","execution":"client"}
        ]},
        {"type":"message","role":"user","content":"use tools"}
    ]);
    let expected_tools = json!([call, namespace]);
    let mut handshake = format!("{}/responses", f.server.url.replace("http:", "ws:"))
        .into_client_request()
        .unwrap();
    handshake
        .headers_mut()
        .insert("originator", "codex_cli_rs".parse().unwrap());
    handshake.headers_mut().insert(
        "x-openai-internal-codex-responses-lite",
        "true".parse().unwrap(),
    );
    let (mut socket, _) = connect_async(handshake).await.unwrap();

    for declared_tools in [
        None,
        Some(Value::Null),
        Some(json!([])),
        Some(json!([call.clone()])),
    ] {
        let mut body = json!({"model":"gpt-test","input":input,
            "reasoning":{"effort":"medium","context":"all_turns"},
            "client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true","unrelated":"keep"}});
        if let Some(tools) = declared_tools.clone() {
            body["tools"] = tools;
        }
        let expected = declared_tools
            .filter(|tools| !tools.is_null())
            .unwrap_or(expected_tools.clone());
        let response = f
            .client
            .post(format!("{}/responses", f.server.url))
            .header("originator", "codex_cli_rs")
            .header("x-openai-internal-codex-responses-lite", "true")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let http: Value = response.json().await.unwrap();
        assert_eq!(http["tools"], expected);
        assert_eq!(http["input"], json!([input[1]]));
        assert_eq!(http["reasoning"], json!({"effort":"medium"}));
        assert_eq!(http["client_metadata"]["unrelated"], "keep");
        assert!(
            http["client_metadata"]
                .get("ws_request_header_x_openai_internal_codex_responses_lite")
                .is_none()
        );
        {
            let seen = f.upstream.seen.lock().unwrap();
            assert!(
                !seen
                    .last()
                    .unwrap()
                    .headers
                    .contains_key("x-openai-internal-codex-responses-lite")
            );
        }

        body["type"] = json!("response.create");
        socket
            .send(tungstenite::Message::Text(body.to_string().into()))
            .await
            .unwrap();
        timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let seen = f.upstream.seen.lock().unwrap();
        let capture = seen.last().unwrap();
        assert!(
            !capture
                .headers
                .contains_key("x-openai-internal-codex-responses-lite")
        );
        let ws: Value = serde_json::from_slice(&capture.body).unwrap();
        assert_eq!(ws["tools"], expected);
        assert_eq!(ws["input"], json!([input[1]]));
        assert_eq!(ws["reasoning"], json!({"effort":"medium"}));
        assert!(
            ws["client_metadata"]
                .get("ws_request_header_x_openai_internal_codex_responses_lite")
                .is_none()
        );
    }

    let captured = f.upstream.seen.lock().unwrap().len();
    let continued = json!({"type":"response.create","model":"gpt-test",
        "previous_response_id":"upstream-response","input":[],
        "client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}});
    socket
        .send(tungstenite::Message::Text(continued.to_string().into()))
        .await
        .unwrap();
    let error: Value = serde_json::from_slice(
        &timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data(),
    )
    .unwrap();
    assert_eq!(error["error"]["code"], "previous_response_not_found");
    assert_eq!(f.upstream.seen.lock().unwrap().len(), captured);

    let unknown = fixture("ok", "unknown").await;
    let body = json!({"model":"gpt-test","input":input});
    let response = unknown
        .client
        .post(format!("{}/responses", unknown.server.url))
        .header("originator", "codex_cli_rs")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.json::<Value>().await.unwrap(), body);

    let fresh = json!({"model":"gpt-test","input":[
        {"type":"additional_tools","id":"at_12345678-1234-5678-1234-123456789012",
            "role":"developer","tools":[call]},
        input[1],
        {"type":"additional_tools","role":"developer","tools":[namespace]}
    ]});
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .json(&fresh)
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.json::<Value>().await.unwrap()["tools"],
        json!([call])
    );
}

#[tokio::test]
async fn lite_incremental_tool_removals_and_replacements_are_replayed() {
    let f = fixture_with_provider(
        "ok",
        "native",
        json!({"capabilities":{"responses_lite":false}}),
    )
    .await;
    let old = json!({"type":"function","name":"removed","parameters":{"type":"object"}});
    let initial = json!({"type":"function","name":"retained","description":"old","parameters":{"type":"object"}});
    let updated = json!({"type":"function","name":"retained","description":"new","parameters":{"type":"object"}});
    let other = json!({"type":"namespace","name":"oldns","tools":[
        {"type":"function","name":"one","parameters":{"type":"object"}}]});
    let body = json!({"model":"gpt-test","input":[
        {"type":"additional_tools","role":"developer","tools":[
            {"type":"namespace","name":"functions","tools":[old,initial]}, other]},
        {"type":"message","role":"user","content":"continue"},
        {"type":"message","role":"developer","content":[{"type":"input_text","text":
            "The following namespaces are no longer available. Do not call tools in them unless those tools are declared in a later update:\n- oldns\n\nThe following tools are no longer available. Do not call them:\n- functions.removed"}]},
        {"type":"additional_tools","role":"developer","tools":[
            {"type":"namespace","name":"functions","tools":[updated]}]}
    ]});
    let response = f
        .client
        .post(format!("{}/responses", f.server.url))
        .header("originator", "codex_cli_rs")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let forwarded: Value = response.json().await.unwrap();
    assert_eq!(forwarded["tools"], json!([updated]));
    assert!(
        forwarded["input"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["type"] != "additional_tools")
    );
}
