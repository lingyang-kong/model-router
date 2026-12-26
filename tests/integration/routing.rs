use std::sync::Arc;
use std::time::Duration;

use axum::body::{self, Bytes};
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time;

use crate::common;
use crate::common::{Fixture, Mock};

async fn capture(request: Request) -> Json<Value> {
    let (parts, body) = request.into_parts();
    let bytes = body::to_bytes(body, usize::MAX).await.unwrap();
    let header = |name: &str| parts.headers.get(name).map(|v| v.to_str().unwrap());
    Json(json!({
        "method": parts.method.as_str(), "path": parts.uri.path(),
        "query": parts.uri.query(), "bytes": bytes.to_vec(),
        "authorization": header("authorization"), "cookie": header("cookie"),
        "encoding": header("content-encoding")
    }))
}

#[tokio::test]
async fn auxiliary_routes_use_each_clients_provider_without_model_inspection() {
    let backend = common::serve(Router::new().fallback(capture)).await;
    let gateway = common::serve_router(json!({
        "providers": {
            "remote": {"base_url": format!("{}/remote", backend.url), "auth": "passthrough"},
            "local": {"base_url": format!("{}/v1", backend.url), "auth": "none",
                      "models": {"vendor/model": {}}}
        },
        "clients": {
            "codex": {"provider": {"subscription": "remote"}},
            "openai": {"provider": "local"},
            "anthropic": {"provider": "remote"}
        },
        "routes": [{"path_prefix": "/responses", "action": "model"}, {"action": "forward"}]
    }))
    .await;
    let client = common::http_client();
    let model_body = br#"{"model":"vendor/model"}"#;
    for (header, value, prefix, credentials) in [
        ("originator", "codex_cli_rs", "/remote", true),
        ("originator", "router_test_host", "/v1", false),
        ("anthropic-version", "2023-06-01", "/remote", true),
    ] {
        let request = |method, path: &str| {
            client
                .request(method, gateway.url.clone() + path)
                .header(header, value)
                .header("chatgpt-account-id", "account")
                .bearer_auth("client-token")
                .header("cookie", "client-cookie")
        };
        for (method, path, body) in [
            (
                Method::POST,
                "/webtools?query=a%2Fb&query=c",
                br#"{"search_query":[{"q":"test"}]}"#.as_slice(),
            ),
            (Method::POST, "/webtools", model_body),
            (Method::POST, "/tools/execute", br#"{"model":7}"#),
            (Method::PUT, "/files/upload", b"\x00\xff\x03\r"),
            (Method::GET, "/tools?list=1", b""),
            (Method::DELETE, "/files/id", b""),
        ] {
            let response = request(method.clone(), path)
                .body(body.to_vec())
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{value}: {path}");
            let response: Value = response.json().await.unwrap();
            let (path, query) = path
                .split_once('?')
                .map_or((path, None), |(p, q)| (p, Some(q)));
            assert_eq!(response["path"], format!("{prefix}{path}"));
            assert_eq!(response["query"], json!(query));
            assert_eq!(response["method"], method.as_str());
            assert_eq!(response["bytes"], json!(body));
            assert_eq!(
                response["authorization"],
                json!(credentials.then_some("Bearer client-token"))
            );
            assert_eq!(
                response["cookie"],
                json!(credentials.then_some("client-cookie"))
            );
        }
        let inference = || request(Method::POST, "/responses");
        let response: Value = inference()
            .body(model_body.as_slice())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["path"], "/v1/responses");
        assert!(response["authorization"].is_null());
        assert_eq!(
            inference()
                .body(r#"{"model":7}"#)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let response: Value = client
        .post(gateway.url.clone() + "/webtools")
        .header("originator", "codex_cli_rs")
        .header("chatgpt-account-id", "account")
        .bearer_auth("client-token")
        .header("content-encoding", "custom")
        .body(vec![0, 255, 3])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["encoding"], "custom");
    assert_eq!(response["bytes"], json!([0, 255, 3]));
}

#[tokio::test]
async fn forward_requires_a_route_or_selected_client_provider() {
    let backend = common::serve(Router::new().fallback(|| async { StatusCode::NO_CONTENT })).await;
    let gateway = common::serve_router(json!({
        "providers":{"api":{"base_url":backend.url,"auth":"none"}},
        "clients":{"codex":{"provider":"api"},"anthropic":{"format":"anthropic"}},
        "routes":[
            {"path":"/explicit","action":"forward","provider":"api"},
            {"action":"forward"}
        ]
    }))
    .await;
    let client = common::http_client();
    for (header, value) in [
        ("originator", "router_test_host"),
        ("anthropic-version", "2023-06-01"),
    ] {
        let response = client
            .post(gateway.url.clone() + "/webtools")
            .header(header, value)
            .body(r#"{"model":"anything"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("selected client profile")
        );
        assert_eq!(
            client
                .post(gateway.url.clone() + "/explicit")
                .header(header, value)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );
    }
}

#[tokio::test]
async fn path_normalization_cannot_escape_route_or_provider_prefix() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = seen.clone();
    let backend = common::serve(Router::new().fallback(move |request: Request| {
        let captured = captured.clone();
        async move {
            captured.lock().unwrap().push(request.uri().to_string());
            StatusCode::OK
        }
    }))
    .await;
    let gateway = common::serve_router(json!({
        "providers": {"api": {
            "base_url": format!("{}/v1", backend.url), "auth": "none",
            "http_headers": {"authorization": "Bearer test-key"}
        }},
        "routes": [{"path_prefix": "/safe/", "action": "forward", "provider": "api"}]
    }))
    .await;
    // Raw HTTP avoids a client URL parser normalizing the path before sending it.
    for (path, status) in [
        ("/safe/ok?next=/../admin", 200),
        ("/safe/a%2Fb", 200),
        ("/admin", 404),
        ("/safe/../../admin", 400),
        ("/safe/%2e%2e/%2E%2E/admin", 400),
        ("/safe/.%2e/%2e./admin", 400),
        ("/safe/./ok", 400),
        (r"/safe/..\..\admin", 400),
    ] {
        let mut stream = TcpStream::connect(gateway.url.trim_start_matches("http://"))
            .await
            .unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        time::timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status} ")),
            "{path}: {response}"
        );
    }
    assert_eq!(
        *seen.lock().unwrap(),
        ["/v1/safe/ok?next=/../admin", "/v1/safe/a%2Fb"]
    );
}

#[tokio::test]
async fn empty_model_requests_use_only_the_client_profile_fallback() {
    async fn capture(request: Request) -> Json<Value> {
        let (parts, body) = request.into_parts();
        let bytes = body::to_bytes(body, usize::MAX).await.unwrap();
        Json(
            json!({"method":parts.method.as_str(),"path":parts.uri.path(),"body":String::from_utf8_lossy(&bytes)}),
        )
    }
    let backend = common::serve(Router::new().fallback(capture)).await;
    let gateway = common::serve_router(json!({
        "clients": {"openai": {"provider": "api"}},
        "providers": {"api": {"base_url": backend.url, "auth": "none"}},
        "routes": [{"action": "model"}]
    }))
    .await;
    let client = common::http_client();
    for (method, path) in [
        (Method::GET, "/responses/id"),
        (Method::DELETE, "/responses/id"),
        (Method::POST, "/responses/id/cancel"),
    ] {
        let response = client
            .request(method.clone(), gateway.url.clone() + path)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response: Value = response.json().await.unwrap();
        assert_eq!(
            response,
            json!({"method":method.as_str(),"path":path,"body":""})
        );
    }
    for (originator, body) in [
        ("codex_cli_rs", ""),
        ("router_test_host", " "),
        ("router_test_host", "{bad"),
    ] {
        assert_eq!(
            client
                .post(gateway.url.clone() + "/responses")
                .header("originator", originator)
                .body(body)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
}

#[tokio::test]
async fn other_originators_preserve_payloads_that_resemble_codex_requests() {
    let fixture = Fixture::new().await;
    let original = r#"{ "model": "gpt-test", "tools": [{"type":"namespace","name":"collaboration","tools":[]}], "input": [{"type":"agent_message","content":[{"type":"encrypted_content","encrypted_content":"plain text"}]}] }"#;
    for originator in ["claude-code", "router_test_host"] {
        let response: Value = fixture
            .client
            .post(fixture.routed.url.clone() + "/responses")
            .header("x-route-provider", "service-a")
            .header("originator", originator)
            .body(original)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["body"], original);
    }
}

#[tokio::test]
async fn providers_sharing_an_endpoint_keep_distinct_credential_scopes() {
    let fixture = Fixture::new().await;
    let gateway = common::serve_router_in(
        json!({
            "clients": {"openai": {"provider": "first"}},
            "providers": {
                "first": {"base_url": fixture.live_server.url, "auth": "passthrough"},
                "second": {
                    "base_url": fixture.live_server.url, "auth": "passthrough",
                    "catalog": {"file": "models.json", "format": "codex"}
                }
            },
            "routes": [
                {"path": "/direct", "action": "forward", "provider": "second"},
                {"action": "model"}
            ]
        }),
        fixture.root.path(),
    )
    .await;
    let response = fixture
        .client
        .post(gateway.url.clone() + "/responses")
        .bearer_auth("first-token")
        .json(&json!({"model":"publisher/model"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["headers"]["authorization"], "Bearer first-token");
    assert_eq!(fixture.live.seen.lock().unwrap().len(), 1);
    let response = fixture
        .client
        .post(gateway.url.clone() + "/direct")
        .bearer_auth("first-token")
        .json(&json!({"model":"publisher/model"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(fixture.live.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn routes_opaque_ids_and_keeps_request_bytes_and_credentials() {
    let fixture = Fixture::new().await;
    let original = "{ \"model\" : \"publisher/model\", \"input\" : \"Unicode 🐚\" }\n";
    let response = fixture
        .client
        .post(format!("{}/v1/responses?query=1", fixture.routed.url))
        .header("x-route-provider", "service-b")
        .bearer_auth("client-token")
        .header("cookie", "client-cookie")
        .header("chatgpt-account-id", "client-account")
        .header("connection", "x-remove")
        .header("x-remove", "secret")
        .body(original)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["provider"], "service-b");
    assert_eq!(response["body"], original);
    assert_eq!(response["path"], "/v1/responses");
    assert_eq!(response["query"], "query=1");
    assert!(response["headers"].get("authorization").is_none());
    assert!(response["headers"].get("cookie").is_none());
    assert!(response["headers"].get("chatgpt-account-id").is_none());
    assert!(response["headers"].get("x-remove").is_none());
    assert_eq!(response["headers"]["x-api-key"], "configured-key");
    let response: Value = fixture
        .post("service-a", "gpt-test")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(response["provider"], "service-a");
    assert_eq!(response["headers"]["authorization"], "Bearer client-token");
    assert_eq!(response["headers"]["cookie"], "client-cookie");
    assert_eq!(
        fixture
            .post("unknown-provider", "unknown/model")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn one_messages_client_can_route_main_and_workers_without_headers() {
    let root = tempfile::tempdir().unwrap();
    let messages = Mock::new("messages", "claude-native").serve().await;
    let inference = Mock::new("inference", "vendor/native").serve().await;
    std::fs::write(
        root.path().join("models.json"),
        json!({"data":[{"id":"vendor/native"}]}).to_string(),
    )
    .unwrap();
    let gateway = common::serve_router_in(
        json!({
            "clients": {"openai": {"provider": "messages"}},
            "providers": {
                "messages": {"base_url": messages.url, "auth": "passthrough"},
                "inference": {
                    "base_url": inference.url, "auth": "none",
                    "catalog": {"file": "models.json", "format": "anthropic"}
                }
            },
            "routes": [{"path_prefix": "/v1/messages", "action": "model"}]
        }),
        root.path(),
    )
    .await;
    let client = common::http_client();
    for (model, owner) in [
        ("claude-native", "messages"),
        ("vendor/native", "inference"),
    ] {
        for path in ["/v1/messages", "/v1/messages/count_tokens"] {
            let original = format!("{{ \"model\":\"{model}\",\"messages\":[] }}\n");
            let response: Value = client
                .post(gateway.url.clone() + path)
                .header("x-api-key", "session-key")
                .body(original.clone())
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(response["provider"], owner);
            assert_eq!(response["body"], original);
            if owner == "inference" {
                assert!(response["headers"].get("x-api-key").is_none());
            } else {
                assert_eq!(response["headers"]["x-api-key"], "session-key");
            }
        }
    }
}

#[tokio::test]
async fn compressed_model_requests_route_without_reencoding_the_body() {
    let original = br#"{ "model" : "native", "input" : "preserved" }"#;
    let encoded = common::gzip(original).await;
    let backend = common::serve(Router::new().fallback(capture)).await;
    let gateway = common::serve_router(json!({
        "providers": {"api": {"base_url": backend.url, "auth": "none", "models": {"native": {}}}},
        "routes": [{"action": "model"}]
    }))
    .await;
    let response: Value = common::http_client()
        .post(gateway.url.clone() + "/responses")
        .header("content-encoding", "gzip")
        .body(encoded.clone())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["encoding"], "gzip");
    assert_eq!(response["bytes"], json!(encoded));
}

#[tokio::test]
async fn model_routing_waits_for_the_complete_body_without_rewriting_it() {
    use tokio::sync::Notify;
    let arrived = Arc::new(Notify::new());
    async fn receive(State(arrived): State<Arc<Notify>>, request: Request) -> Json<Value> {
        arrived.notify_one();
        let bytes = body::to_bytes(request.into_body(), usize::MAX)
            .await
            .unwrap();
        Json(json!({"body":String::from_utf8_lossy(&bytes)}))
    }
    let backend = common::serve(Router::new().fallback(receive).with_state(arrived.clone())).await;
    let gateway = common::serve_router(json!({
        "clients": {"openai": {"provider": "api"}},
        "providers": {"api": {"base_url": backend.url, "auth": "none"}},
        "routes": [{"action": "model"}]
    }))
    .await;
    let (release_tx, release_rx) = oneshot::channel();
    let (started_tx, started_rx) = oneshot::channel();
    let stream = futures_util::stream::once(async move {
        started_tx.send(()).unwrap();
        Ok::<_, std::io::Error>(Bytes::from_static(br#"{ "model":"native", "input":""#))
    })
    .chain(futures_util::stream::once(async move {
        release_rx.await.unwrap();
        Ok::<_, std::io::Error>(Bytes::from_static(b"unchanged\" }\n"))
    }));
    let task = tokio::spawn(async move {
        common::http_client()
            .post(gateway.url.clone() + "/responses")
            .body(reqwest::Body::wrap_stream(stream))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    });
    started_rx.await.unwrap();
    assert!(
        time::timeout(Duration::from_millis(50), arrived.notified())
            .await
            .is_err()
    );
    release_tx.send(()).unwrap();
    let response = time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        response["body"],
        "{ \"model\":\"native\", \"input\":\"unchanged\" }\n"
    );
}

#[tokio::test]
async fn headers_select_provider_without_inspecting_model_values() {
    let fixture = Fixture::new().await;
    for (provider, model) in [("service-a", "publisher/model"), ("service-b", "gpt-test")] {
        let response: Value = fixture.post(provider, model).await.json().await.unwrap();
        assert_eq!(response["provider"], provider);
    }
    let response: Value = fixture
        .client
        .post(fixture.routed.url.clone() + "/responses")
        .header("x-route-provider", "service-b")
        .json(&json!({"model":7,"nested":{"model":"ignored"}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["provider"], "service-b");
    assert_eq!(
        fixture
            .client
            .post(fixture.routed.url.clone() + "/responses")
            .header("x-route-provider", "unconfigured")
            .body("arbitrary body")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        fixture
            .client
            .post(fixture.routed.url.clone() + "/responses")
            .body("arbitrary body")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn bearer_keys_are_provider_scoped_and_missing_keys_return_503() {
    let upstream = Mock::new("keyed", "publisher/model").serve().await;
    let client = common::http_client();
    let gateway = common::serve_router(json!({
        "providers": {
            "keyed": {"base_url": upstream.url, "auth": "bearer", "env_key": "USER"},
            "missing": {"base_url": upstream.url, "auth": "bearer", "env_key": "MODEL_ROUTER_TEST_UNCONFIGURED_SECRET"}
        },
        "routes": [
            {"path": "/keyed", "action": "forward", "provider": "keyed"},
            {"path": "/missing", "action": "forward", "provider": "missing"}
        ]
    })).await;
    let request = |path: &str| {
        client
            .post(gateway.url.clone() + path)
            .bearer_auth("incoming-session-token")
            .header("cookie", "incoming-cookie")
            .json(&json!({"model":"publisher/model"}))
            .send()
    };
    let response: Value = request("/keyed").await.unwrap().json().await.unwrap();
    let expected = std::env::var("USER").unwrap();
    assert_eq!(
        response["headers"]["authorization"],
        format!("Bearer {expected}")
    );
    assert!(response["headers"].get("cookie").is_none());
    assert_eq!(
        request("/missing").await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn metadata_routes_forward_non_model_requests_and_protect_other_credentials() {
    let fixture = Fixture::new().await;
    let response = fixture
        .client
        .get(format!("{}/v1/models", fixture.routed.url))
        .header("x-api-key", "client-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = fixture
        .client
        .post(format!("{}/v1/responses", fixture.routed.url))
        .bearer_auth("foreign-token")
        .header("x-route-provider", "service-b")
        .json(&json!({"model":"gpt-test"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["provider"], "service-b");
    assert!(response["headers"].get("authorization").is_none());
}

#[tokio::test]
async fn forwarding_rules_support_arbitrary_paths_methods_and_binary_bodies() {
    let backend = common::serve(Router::new().fallback(capture)).await;
    let root = tempfile::tempdir().unwrap();
    let gateway = common::serve_router_in(
        json!({
            "providers": {"service": {
                "base_url": format!("{}/root/", backend.url), "auth": "none",
                "catalog": {"file": "missing.json", "format": "codex"}
            }},
            "routes": [{"action": "forward", "provider": "service"}]
        }),
        root.path(),
    )
    .await;
    let client = common::http_client();
    let response: Value = client
        .get(format!("{}/health?detail=1", gateway.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["path"], "/root/health");
    assert_eq!(response["query"], "detail=1");
    let response: Value = client
        .get(format!("{}/custom/a%2Fb", gateway.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["path"], "/root/custom/a%2Fb");
    let bytes = vec![0u8, 255, 3, 13];
    let response: Value = client
        .put(format!("{}/custom/upload", gateway.url))
        .body(bytes.clone())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["method"], "PUT");
    assert_eq!(response["path"], "/root/custom/upload");
    assert_eq!(response["bytes"], json!(bytes));
}

#[tokio::test]
async fn ordered_rules_match_methods_paths_headers_and_queries() {
    let server = common::serve(Router::new().fallback(capture)).await;
    let root = tempfile::tempdir().unwrap();
    let gateway = common::serve_router(json!({"providers":{
        "first":{"base_url":format!("{}/first",server.url),"auth":"none"},
        "second":{"base_url":format!("{}/second",server.url),"auth":"none"}
    },"routes":[
        {"method":"GET","path":"/control","headers":{"x-client":"one"},"query":{"kind":"catalog"},"action":"forward","provider":"first"},
        {"method":"GET","path_prefix":"/control","action":"forward","provider":"second"}
    ]})).await;
    let client = common::http_client();
    let matched: Value = client
        .get(gateway.url.clone() + "/control?kind=catalog")
        .header("X-Client", "one")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(matched["path"], "/first/control");
    let fallback: Value = client
        .get(gateway.url.clone() + "/control?kind=other")
        .header("x-client", "one")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fallback["path"], "/second/control");
    let repeated: Value = client
        .get(gateway.url.clone() + "/control?kind=one&kind=two")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(repeated["query"], "kind=one&kind=two");
    assert_eq!(
        client
            .post(gateway.url.clone() + "/control?kind=catalog")
            .header("x-client", "one")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let invalid = json!({"providers":{"known":{"base_url":server.url,"auth":"none"}},"routes":[{"action":"forward","provider":"unknown"}]});
    assert!(common::parse_config(&invalid, root.path()).is_err());
}
