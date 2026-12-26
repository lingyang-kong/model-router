use std::sync::{Arc, Mutex};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::common;
use crate::common::Server;

type Requests = Arc<Mutex<Vec<(Uri, HeaderMap)>>>;

async fn catalog_source(State(seen): State<Requests>, request: Request) -> Response {
    let path = request.uri().path();
    let headers = request.headers();
    seen.lock()
        .unwrap()
        .push((request.uri().clone(), headers.clone()));
    let (document, source) = match path {
        "/remote" if !headers.contains_key("authorization") || headers.contains_key("x-reject") => {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        "/remote" => (
            json!({
                "models": [{"slug": "base", "display_name": "Base", "native_codex": true}],
                "codex_extension": true
            }),
            "codex",
        ),
        "/first" => (
            json!({
                "object": "list", "data": [{"id": "other", "object": "model"}], "first_extension": true
            }),
            "openai",
        ),
        "/local" => (
            json!({
                "object": "list", "data": [{
                    "id": "vendor/model", "object": "model", "created": 123, "native_openai": true
                }], "local_extension": true
            }),
            "openai",
        ),
        "/responses" => return Json(json!({})).into_response(),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        [("x-catalog-source", source), ("etag", "\"upstream\"")],
        Json(document),
    )
        .into_response()
}

async fn catalog_server() -> (Server, Requests) {
    let seen = Requests::default();
    let upstream = common::serve(
        Router::new()
            .fallback(catalog_source)
            .with_state(seen.clone()),
    )
    .await;
    (upstream, seen)
}

fn provider(upstream: &Server, path: &str) -> Value {
    let (auth, format) = match path {
        "/remote" => ("passthrough", "codex"),
        _ => ("none", "openai"),
    };
    json!({"base_url": upstream.url, "auth": auth, "catalog": {"path": path, "format": format}})
}

fn row<'a>(rows: &'a [Value], field: &str, id: &str) -> &'a Value {
    rows.iter()
        .find(|row| row[field] == id)
        .unwrap_or_else(|| panic!("missing {id} in {rows:?}"))
}

#[tokio::test]
async fn catalog_projection_and_credentials_follow_the_client_on_each_refresh() {
    let (upstream, seen) = catalog_server().await;
    let local = |path, model: &str, name: &str| {
        let mut source = provider(&upstream, path);
        source["models"] = json!({(model): {
            "name": name, "extends": {"provider": "remote", "model": "base"}
        }});
        source
    };
    let gateway = common::serve_router(json!({
        "providers": {
            "remote": provider(&upstream, "/remote"),
            "local": local("/local", "vendor/model", "Worker"),
            "first": local("/first", "other", "Other")
        },
        "clients": {"codex": {"provider": {"subscription": "remote"}}},
        "routes": [{"path": "/models", "action": "catalog"}]
    }))
    .await;
    let client = common::http_client();
    for (format, reject) in [
        ("codex", false),
        ("openai", false),
        ("anthropic", false),
        ("codex", true),
        ("openai", true),
        ("anthropic", true),
        ("codex", false),
    ] {
        let request = client
            .get(format!("{}/models?client_version=test", gateway.url))
            .bearer_auth("client-token");
        let mut request = match format {
            "codex" => request
                .header("originator", "codex_cli_rs")
                .header("chatgpt-account-id", "account"),
            "anthropic" => request.header("anthropic-version", "2023-06-01"),
            _ => request,
        };
        if reject {
            request = request.header("x-reject", "1");
        }
        let response = request.send().await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{format}, reject={reject}"
        );
        let headers = response.headers();
        assert!(!headers.contains_key("etag"));
        let vary = headers
            .get_all("vary")
            .iter()
            .flat_map(|v| v.to_str().unwrap().split(','))
            .map(|v| v.trim().to_ascii_lowercase())
            .collect::<Vec<_>>();
        for header in ["accept-encoding", "originator", "anthropic-version"] {
            assert!(vary.iter().any(|v| v == header), "{vary:?}");
        }
        let source = match format {
            "codex" if !reject => Some("codex"),
            "openai" => Some("openai"),
            _ => None,
        };
        assert_eq!(
            headers.get("x-catalog-source").map(|v| v.to_str().unwrap()),
            source
        );
        let document: Value = response.json().await.unwrap();
        let requests = std::mem::take(&mut *seen.lock().unwrap());
        let mut paths = Vec::new();
        for (uri, headers) in &requests {
            let path = uri.path();
            paths.push(path);
            assert_eq!(
                uri.query(),
                (path == "/remote").then_some("client_version=test")
            );
            if path == "/remote" {
                assert_eq!(headers["authorization"], "Bearer client-token");
                assert_eq!(headers["chatgpt-account-id"], "account");
            } else {
                assert!(!headers.contains_key("authorization"), "{path}");
                assert!(!headers.contains_key("chatgpt-account-id"), "{path}");
            }
        }
        paths.sort_unstable();
        if format == "codex" {
            assert_eq!(paths, ["/first", "/local", "/remote"]);
        } else {
            assert_eq!(paths, ["/first", "/local"]);
        }

        match format {
            "codex" if reject => assert_eq!(document["models"], json!([])),
            "codex" => {
                let rows = document["models"].as_array().unwrap();
                assert_eq!(rows.len(), 3);
                assert_eq!(document["codex_extension"], true);
                assert!(document.get("local_extension").is_none());
                assert_eq!(row(rows, "slug", "base")["native_codex"], true);
                assert_eq!(row(rows, "slug", "vendor/model")["display_name"], "Worker");
                assert_eq!(row(rows, "slug", "other")["display_name"], "Other");
            }
            "openai" | "anthropic" => {
                let rows = document["data"].as_array().unwrap();
                assert_eq!(rows.len(), 2);
                let worker = row(rows, "id", "vendor/model");
                assert_eq!(worker["display_name"], "Worker");
                assert_eq!(row(rows, "id", "other")["display_name"], "Other");
                if format == "openai" {
                    assert_eq!(document["object"], "list");
                    assert_eq!(document["first_extension"], true);
                    assert!(document.get("local_extension").is_none());
                    assert!(document.get("codex_extension").is_none());
                    assert_eq!(worker["native_openai"], true);
                    assert_eq!(worker["created"], 123);
                } else {
                    assert_eq!(document["has_more"], false);
                    assert_eq!(document["first_id"], rows[0]["id"]);
                    assert_eq!(document["last_id"], rows[1]["id"]);
                    for row in rows {
                        assert_eq!(row["type"], "model");
                        assert!(row.get("native_codex").is_none());
                        assert!(row.get("native_openai").is_none());
                    }
                }
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn catalog_without_a_primary_uses_client_format_and_does_not_forward_client_headers() {
    let (upstream, seen) = catalog_server().await;
    let gateway = common::serve_router(json!({
        "providers": {"remote": provider(&upstream, "/remote"), "local": provider(&upstream, "/local")},
        "routes": [{"path": "/models", "action": "catalog"}]
    })).await;
    let response = common::http_client()
        .get(gateway.url.clone() + "/models")
        .header("anthropic-version", "2023-06-01")
        .bearer_auth("private")
        .header("cookie", "private")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!response.headers().contains_key("x-catalog-source"));
    let document: Value = response.json().await.unwrap();
    assert_eq!(document["data"].as_array().unwrap().len(), 1);
    assert!(document.get("models").is_none());
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (uri, headers) = &requests[0];
    assert_eq!(uri.path(), "/local");
    for header in ["authorization", "cookie", "anthropic-version"] {
        assert!(!headers.contains_key(header));
    }
}

#[tokio::test]
async fn client_provider_and_format_apply_independently_of_catalog_endpoint() {
    let (upstream, seen) = catalog_server().await;
    let gateway = common::serve_router(json!({
        "providers": {"remote": provider(&upstream, "/remote"), "local": provider(&upstream, "/local")},
        "clients": {
            "openai": {"provider": "remote", "format": "openai"},
            "anthropic": {"provider": "remote", "format": "anthropic"}
        },
        "routes": [
            {"path": "/models", "action": "catalog"},
            {"path": "/another-catalog", "action": "catalog"},
            {"path": "/responses", "action": "model"}
        ]
    })).await;
    let client = common::http_client();
    for path in ["/models", "/another-catalog"] {
        for anthropic in [false, true] {
            let mut request = client
                .get(gateway.url.clone() + path)
                .bearer_auth("client-token");
            if anthropic {
                request = request.header("anthropic-version", "2023-06-01");
            }
            let response = request.send().await.unwrap().error_for_status().unwrap();
            let document: Value = response.json().await.unwrap();
            assert!(document.get("models").is_none());
            let models = document["data"].as_array().unwrap();
            assert_eq!(models.len(), 2);
            let base = row(models, "id", "base");
            assert!(base.get("native_codex").is_none());
            if anthropic {
                assert_eq!(document["has_more"], false);
                assert_eq!(base["type"], "model");
            } else {
                assert_eq!(document["object"], "list");
                assert_eq!(base["object"], "model");
                assert_eq!(base["owned_by"], "remote");
            }
        }
    }
    client
        .post(gateway.url.clone() + "/responses")
        .bearer_auth("client-token")
        .json(&json!({"model":"unknown"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let requests = seen.lock().unwrap();
    assert!(requests.iter().any(|(uri, _)| uri.path() == "/responses"));
    for (uri, headers) in requests.iter() {
        if uri.path() == "/local" {
            assert!(!headers.contains_key("authorization"));
        } else {
            assert_eq!(headers["authorization"], "Bearer client-token");
        }
    }
}
