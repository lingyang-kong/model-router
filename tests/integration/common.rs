use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use async_compression::tokio::bufread::GzipEncoder;
use axum::body::{self, Body, Bytes};
use axum::extract::ws::{Message, WebSocket};
use axum::extract::{FromRequestParts, Request, State, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use model_router::Config;
use reqwest::{Client, Response as HttpClientResponse};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request as WebSocketRequest;

pub(crate) struct Server {
    pub(crate) url: String,
    task: JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) async fn serve(state: Router) -> Server {
    let listener = TcpListener::bind(("localhost", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        axum::serve(listener, state).await.unwrap();
    });
    Server {
        url: format!("http://localhost:{port}"),
        task,
    }
}

pub(crate) fn http_client() -> Client {
    Client::builder().no_proxy().build().unwrap()
}

pub(crate) fn raw_client() -> Client {
    Client::builder()
        .no_proxy()
        .no_gzip()
        .no_deflate()
        .no_brotli()
        .no_zstd()
        .build()
        .unwrap()
}

pub(crate) static CONFIG_SCHEMA: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
    let schema = serde_json::from_str(include_str!("../../config.schema.json")).unwrap();
    jsonschema::validator_for(&schema).unwrap()
});

pub(crate) fn parse_config(document: &Value, root: &Path) -> anyhow::Result<Config> {
    let text = toml::to_string(document)?;
    let config = Config::from_toml(&text, root)?;
    CONFIG_SCHEMA
        .validate(&toml::from_str::<Value>(&text).unwrap())
        .unwrap();
    Ok(config)
}

pub(crate) async fn serve_router_in(document: Value, root: &Path) -> Server {
    let config = parse_config(&document, root).unwrap();
    serve(model_router::router(config).unwrap()).await
}

pub(crate) async fn serve_router(document: Value) -> Server {
    serve_router_in(document, Path::new(".")).await
}

pub(crate) async fn forward_to(url: &str) -> Server {
    serve_router(json!({
        "providers": {"api": {"base_url": url, "auth": "none"}},
        "routes": [{"action": "forward", "provider": "api"}]
    }))
    .await
}

pub(crate) fn codex_ws_request(server: &Server, model: Option<&str>) -> WebSocketRequest {
    let mut request = (server.url.replace("http:", "ws:") + "/responses")
        .into_client_request()
        .unwrap();
    let headers = request.headers_mut();
    headers.insert("originator", "codex_cli_rs".parse().unwrap());
    if let Some(model) = model {
        headers.insert(
            "x-codex-routing-hint",
            format!("model={model}").parse().unwrap(),
        );
    }
    request
}

#[derive(Clone)]
pub(crate) struct Mock {
    name: &'static str,
    pub(crate) models: Arc<Mutex<Vec<Value>>>,
    pub(crate) status: Arc<AtomicU16>,
    pub(crate) seen: Arc<Mutex<Vec<Value>>>,
}

impl Mock {
    pub(crate) async fn serve(&self) -> Server {
        serve(Router::new().fallback(mock).with_state(self.clone())).await
    }

    pub(crate) fn new(name: &'static str, model: &str) -> Self {
        Self {
            name,
            models: Arc::new(Mutex::new(vec![
                json!({"slug": model, "display_name":model, "context_window":262144}),
            ])),
            status: Arc::new(AtomicU16::new(200)),
            seen: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

pub(crate) async fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::new();
    GzipEncoder::new(bytes)
        .read_to_end(&mut encoded)
        .await
        .unwrap();
    encoded
}

pub(crate) async fn json_response(status: StatusCode, value: Value, compressed: bool) -> Response {
    if !compressed {
        return (status, Json(value)).into_response();
    }
    let encoded = gzip(value.to_string().as_bytes()).await;
    let mut response = Response::new(Body::from(encoded));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert("content-encoding", "gzip".parse().unwrap());
    response
        .headers_mut()
        .insert("content-type", "application/json".parse().unwrap());
    response
}

async fn mock(State(state): State<Mock>, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    if parts.headers.get(header::UPGRADE).is_some() {
        if let Some(status) = parts
            .headers
            .get("x-reject-status")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u16>().ok())
        {
            let mut response = json_response(
                StatusCode::from_u16(status).unwrap(),
                json!({"error":{"message":"mock rejected"}}),
                parts.headers.contains_key("x-compress"),
            )
            .await;
            response
                .headers_mut()
                .insert("retry-after", "17".parse().unwrap());
            return response;
        }
        let upgrade = WebSocketUpgrade::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        let headers = parts.headers;
        return upgrade.on_upgrade(move |socket| echo(socket, state, headers));
    }
    let bytes = body::to_bytes(body, usize::MAX).await.unwrap();
    let headers = parts
        .headers
        .iter()
        .filter_map(|(name, value)| Some((name.as_str(), value.to_str().ok()?)))
        .collect::<BTreeMap<_, _>>();
    let seen = json!({
        "provider": state.name, "path": parts.uri.path(), "query": parts.uri.query(),
        "body": String::from_utf8_lossy(&bytes), "headers": headers
    });
    state.seen.lock().unwrap().push(seen.clone());
    if parts.uri.path().ends_with("/models") {
        let status = StatusCode::from_u16(state.status.load(Ordering::SeqCst)).unwrap();
        let value = if status == StatusCode::OK {
            if parts.headers.contains_key("x-catalog-data") {
                json!({"object":"list","data":state.models.lock().unwrap().clone(),"description":"Mock catalog","extensions":{"opaque":[1,2]}})
            } else {
                json!({"models":state.models.lock().unwrap().clone()})
            }
        } else {
            json!({"error":{"message":"catalog rejected"}})
        };
        let mut response =
            json_response(status, value, parts.headers.contains_key("x-compress")).await;
        response
            .headers_mut()
            .insert("etag", "\"catalog-tag\"".parse().unwrap());
        response
            .headers_mut()
            .insert("retry-after", "17".parse().unwrap());
        return response;
    }
    Json(seen).into_response()
}

async fn echo(mut socket: WebSocket, state: Mock, headers: HeaderMap) {
    while let Some(Ok(message)) = socket.recv().await {
        let bytes = match message {
            Message::Text(text) => Bytes::from(text),
            Message::Binary(bytes) => bytes,
            Message::Close(_) => break,
            _ => continue,
        };
        let payload: Value = serde_json::from_slice(&bytes).unwrap();
        let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        let response = json!({
            "provider": state.name, "model": payload["model"], "body": String::from_utf8_lossy(&bytes),
            "authorization": header("authorization"), "cookie": header("cookie"), "api-key": header("x-api-key")
        });
        if socket
            .send(Message::Text(response.to_string().into()))
            .await
            .is_err()
        {
            break;
        }
    }
}

pub(crate) struct Fixture {
    pub(crate) root: TempDir,
    pub(crate) live: Mock,
    pub(crate) routed: Server,
    pub(crate) live_server: Server,
    pub(crate) manual_server: Server,
    pub(crate) client: Client,
}

pub(crate) fn ws_request(url: String, provider: &str) -> WebSocketRequest {
    let mut request = url.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("x-route-provider", provider.parse().unwrap());
    request
}

impl Fixture {
    pub(crate) async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let live = Mock::new("service-a", "gpt-test");
        let manual = Mock::new("service-b", "publisher/model");
        let live_server = live.serve().await;
        let manual_server = manual.serve().await;
        let catalog = json!({"models": [{
            "slug": "publisher/model", "display_name": "Manually managed", "context_window": 262144
        }]});
        std::fs::write(root.path().join("models.json"), catalog.to_string()).unwrap();
        let routed = serve_router_in(json!({
            "clients": {"openai": {"provider": "service-a", "format": "codex"}},
            "providers": {
                "service-a": {
                    "base_url": format!("{}/backend-api/codex", live_server.url),
                    "auth": "passthrough",
                    "catalog": {"path": "/models", "format": "codex"}
                },
                "service-b": {
                    "base_url": manual_server.url, "auth": "none",
                    "catalog": {"file": "models.json", "format": "codex"},
                    "http_headers": {"x-api-key": "configured-key"}
                }
            },
            "routes": [
                {"method": "GET", "path": "/models", "action": "catalog"},
                {"method": "GET", "path": "/v1/models", "action": "forward", "provider": "service-b"},
                {"headers": {"x-route-provider": "service-a"}, "action": "forward", "provider": "service-a"},
                {"headers": {"x-route-provider": "service-b"}, "action": "forward", "provider": "service-b"}
            ]
        }), root.path()).await;
        Self {
            root,
            live,
            routed,
            live_server,
            manual_server,
            client: http_client(),
        }
    }

    pub(crate) async fn post(&self, provider: &str, model: &str) -> HttpClientResponse {
        self.client
            .post(format!("{}/v1/responses", self.routed.url))
            .header("x-route-provider", provider)
            .bearer_auth("client-token")
            .header("cookie", "client-cookie")
            .header("chatgpt-account-id", "client-account")
            .json(&json!({"model":model}))
            .send()
            .await
            .unwrap()
    }
}
