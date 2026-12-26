use std::sync::{Arc, Mutex};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Router, body};
use serde_json::{Value, json};

use crate::common;
use crate::common::{Mock, Server};

#[tokio::test]
async fn omitted_model_uses_provider_capability() {
    let api = Mock::new("api", "unused");
    let upstream = api.serve().await;
    let gateway = common::serve_router(json!({
        "clients":{"codex":{"provider":"api"}},
        "providers":{"api":{"base_url":upstream.url,"auth":"none","capabilities":{"agent_message":false}}},
        "routes":[{"action":"model"}]
    }))
    .await;
    let response = common::http_client()
        .post(format!("{}/responses", gateway.url))
        .header("originator", "codex_cli_rs")
        .json(&json!({"input":[{"type":"agent_message","author":"/root",
            "content":[{"type":"input_text","text":"task"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let seen = api.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let request: Value = serde_json::from_str(seen[0]["body"].as_str().unwrap()).unwrap();
    assert!(request.get("model").is_none());
    assert_eq!(request["input"][0]["type"], "message");
    assert_eq!(request["input"][0]["role"], "user");
}

struct CapturedRequest {
    body: Value,
    headers: HeaderMap,
}

#[derive(Clone)]
struct Upstream {
    key: &'static str,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
}

async fn capture(State(upstream): State<Upstream>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    assert_eq!(parts.headers["x-upstream-key"], upstream.key);
    let bytes = body::to_bytes(body, usize::MAX).await.unwrap();
    if bytes.is_empty() {
        return common::json_response(
            StatusCode::OK,
            json!({
                "provider": upstream.key, "method": parts.method.as_str(), "path": parts.uri.path()
            }),
            false,
        )
        .await;
    }
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let parent = body["model"] == "parent-model";
    upstream.requests.lock().unwrap().push(CapturedRequest {
        body,
        headers: parts.headers,
    });
    let mut response = if parent {
        common::json_response(
            StatusCode::ACCEPTED,
            json!({"object":"response","output":[{"type":"function_call","namespace":"collaboration_compat","name":"spawn_agent","call_id":"call-1","arguments":"{}"}]}),
            true,
        )
        .await
    } else {
        common::json_response(
            StatusCode::OK,
            json!({"object":"response","output":[]}),
            false,
        )
        .await
    };
    response
        .headers_mut()
        .insert("x-upstream-result", upstream.key.parse().unwrap());
    response
}

async fn spawn_upstream(key: &'static str) -> (Upstream, Server) {
    let upstream = Upstream {
        key,
        requests: Arc::new(Mutex::new(Vec::new())),
    };
    let server = common::serve(Router::new().fallback(capture).with_state(upstream.clone())).await;
    (upstream, server)
}

struct Harness {
    gateway: Server,
    parent: Upstream,
    worker: Upstream,
    unknown: Upstream,
    client: reqwest::Client,
    _servers: [Server; 3],
}

impl Harness {
    fn post(&self) -> reqwest::RequestBuilder {
        self.client
            .post(format!("{}/responses", self.gateway.url))
            .header("originator", "codex_cli_rs")
    }
}

async fn harness() -> Harness {
    let (parent, parent_server) = spawn_upstream("parent-secret").await;
    let (worker, worker_server) = spawn_upstream("worker-secret").await;
    let (unknown, unknown_server) = spawn_upstream("unknown-secret").await;
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("parent.json"),
        json!({"models":[{"slug":"parent-model","supported_reasoning_levels":[{"effort":"high"}]}]}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("worker.json"),
        json!({"models":[{"slug":"worker-model"},{"slug":"hidden-worker-model"}]}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("unknown.json"),
        json!({"models":[{"slug":"unknown-model"}]}).to_string(),
    )
    .unwrap();
    let provider = |server: &Server, upstream: &Upstream, file: &str| {
        json!({
            "base_url": server.url, "auth": "none",
            "http_headers": {"x-upstream-key": upstream.key},
            "catalog": {"file": file, "format": "codex"}
        })
    };
    let mut worker_config = provider(&worker_server, &worker, "worker.json");
    worker_config["capabilities"] = json!({"agent_message": false});
    let gateway = common::serve_router_in(
        json!({
            "clients":{"codex":{"provider":"parent"},"openai":{"provider":"parent","format":"codex"}},
            "providers":{
                "parent": provider(&parent_server, &parent, "parent.json"),
                "worker": worker_config,
                "unknown": provider(&unknown_server, &unknown, "unknown.json")
            },
            "model_overrides":{"hidden-worker-model":""},
            "routes":[{"path":"/models","action":"catalog"},{"path_prefix":"/responses","action":"model"}]
        }),
        root.path(),
    )
    .await;
    Harness {
        gateway,
        parent,
        worker,
        unknown,
        client: common::raw_client(),
        _servers: [parent_server, worker_server, unknown_server],
    }
}

async fn assert_visible_models(harness: &Harness) {
    let catalog: Value = harness
        .client
        .get(format!("{}/models", harness.gateway.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let models = catalog["models"].as_array().unwrap();
    for slug in ["parent-model", "worker-model", "unknown-model"] {
        assert!(
            models.iter().any(|model| model["slug"] == slug),
            "missing {slug}"
        );
    }
    assert!(
        !models
            .iter()
            .any(|model| model["slug"] == "hidden-worker-model")
    );
}

#[tokio::test]
async fn parent_request_is_rewritten_and_response_restored() {
    let harness = harness().await;
    assert_visible_models(&harness).await;
    let initial = json!({"model":"parent-model","tools":[{"type":"namespace","name":"collaboration","tools":[
        {"type":"function","name":"spawn_agent","description":"Old native model prefix. Spawns an agent for delegated work.","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}}
    ]}],"input":[{"type":"additional_tools","tools":[{"type":"namespace","name":"collaboration","tools":[
        {"type":"function","name":"send_message","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}}
    ]}]}]});
    let response = harness
        .post()
        .header("content-encoding", "gzip")
        .header("digest", "sha-256=stale")
        .body(
            common::gzip(
                initial
                    .to_string()
                    .replace("collaboration", r"collab\u006fration")
                    .as_bytes(),
            )
            .await,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(response.headers()["x-upstream-result"], "parent-secret");
    assert!(!response.headers().contains_key("content-encoding"));
    let restored: Value = response.json().await.unwrap();
    assert_eq!(restored["output"][0]["namespace"], "collaboration");
    assert_eq!(restored["output"][0]["name"], "spawn_agent");
    assert_eq!(restored["output"][0]["encrypted_function_args"], json!([]));

    let replay = json!({"model":"parent-model", "input":[
        {"type":"function_call", "namespace":"collaboration", "name":"spawn_agent", "call_id":"call-1", "arguments":"{}"},
        {"type":"function_call_output", "call_id":"call-1", "output":"done"}
    ]});
    harness
        .post()
        .json(&replay)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_visible_models(&harness).await;
    let captured = harness.parent.requests.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(
        captured[1].body["input"][0]["namespace"],
        "collaboration_compat"
    );
    assert_eq!(captured[1].body["input"][0]["name"], "spawn_agent");
    assert_eq!(captured[1].body["input"][1], replay["input"][1]);
    let request = &captured[0];
    assert!(!request.headers.contains_key("content-encoding"));
    assert!(!request.headers.contains_key("digest"));
    assert_eq!(request.body["tools"][0]["name"], "collaboration_compat");
    assert!(
        request.body["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
            .get("encrypted")
            .is_none()
    );
    assert_eq!(
        request.body["tools"][0]["tools"][0]["description"],
        "Old native model prefix. Spawns an agent for delegated work."
    );
    assert_eq!(
        request.body["input"][0]["tools"][0]["name"],
        "collaboration_compat"
    );
    assert!(
        request.body["input"][0]["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
            .get("encrypted")
            .is_none()
    );
}

#[tokio::test]
async fn worker_agent_message_is_rewritten_and_idempotency_retained() {
    let harness = harness().await;
    let message = json!({"model": "worker-model", "input": [{
        "type": "agent_message", "author": "worker-1", "recipient": "parent",
        "internal_chat_message_metadata_passthrough": {"opaque": true},
        "content": [{"type": "input_text", "text": "finished"}]
    }]});
    let response = harness
        .post()
        .header("idempotency-key", "retain-on-inference")
        .json(&message)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    {
        let captured = harness.worker.requests.lock().unwrap();
        let request = &captured[0];
        assert_eq!(request.body["input"][0]["type"], "message");
        assert_eq!(request.body["input"][0]["role"], "user");
        assert!(request.body["input"][0].get("author").is_none());
        assert!(
            request.body["input"][0]
                .get("internal_chat_message_metadata_passthrough")
                .is_none()
        );
        assert_eq!(request.headers["idempotency-key"], "retain-on-inference");
    }

    let unmarked = json!({"model": "worker-model", "input": [{
        "type": "agent_message", "author": "worker-1",
        "content": [{"type": "input_text", "text": "native"}]
    }]});
    harness
        .post()
        .json(&unmarked)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let captured = harness.worker.requests.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[1].body["input"][0]["type"], "message");
    assert_eq!(captured[1].body["input"][0]["role"], "user");
}

#[tokio::test]
async fn native_and_unspecified_capabilities_preserve_messages() {
    let harness = harness().await;
    let native = json!({"model": "parent-model", "input": [{
        "type": "agent_message", "author": "worker-1",
        "content": [{"type": "encrypted_content", "encrypted_content": "plain payload"}]
    }]});
    let unknown_message = json!({"model": "unknown-model", "input": [{
        "type": "agent_message", "author": "worker-1", "recipient": "root",
        "extra": {"nested": true}, "content": [{"type": "input_text", "text": "hello"}]
    }]});
    let ordinary = json!({"model": "worker-model", "input": [
        {"type": "message", "role": "user", "content": [
            {"type": "input_text", "text": "agent_message is just prose"}
        ]},
        {"type": "function_call_output", "output": {"type": "agent_message"}}
    ]});
    for (upstream, body) in [
        (&harness.parent, &native),
        (&harness.unknown, &unknown_message),
        (&harness.unknown, &unknown_message),
        (&harness.worker, &ordinary),
    ] {
        harness
            .post()
            .json(body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let requests = std::mem::take(&mut *upstream.requests.lock().unwrap());
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].body["input"], body["input"]);
    }
}

#[tokio::test]
async fn responses_route_by_method_and_path() {
    let harness = harness().await;
    for (method, path) in [
        (reqwest::Method::GET, "/responses/resp-1"),
        (reqwest::Method::DELETE, "/responses/resp-1"),
        (reqwest::Method::POST, "/responses/resp-1/cancel"),
    ] {
        let response = harness
            .client
            .request(method.clone(), format!("{}{}", harness.gateway.url, path))
            .header("originator", "codex_cli_rs")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.json::<Value>().await.unwrap(),
            json!({
                "provider":"parent-secret", "method":method.as_str(), "path":path
            })
        );
    }
}
