use std::{collections::BTreeSet, sync::Arc, time::Duration};

use axum::http::{HeaderMap, Method, StatusCode, request::Parts};
use futures_util::future::join_all;
use url::Url;

use crate::protocol::{endpoint, field, header, item_type, media_type, pointer, role};
use crate::{
    adapters::CatalogFormat,
    body::response_reader,
    capabilities::{self, Discovery},
    compression::decode_body,
    config::{Provider, remove_body_headers, remove_websocket_headers},
    router::RouterState,
};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn additional_tools_probe() -> serde_json::Value {
    serde_json::json!({
        "type":item_type::ADDITIONAL_TOOLS,
        "role":role::DEVELOPER,
        "tools":[],
    })
}

impl RouterState {
    /// Probe the provider's `/responses` endpoint during catalog projection.
    pub(crate) async fn probe_catalog_item(
        &self,
        provider: &Arc<Provider>,
        origin: Option<&Arc<Provider>>,
        incoming: &HeaderMap,
        model: &str,
        item: serde_json::Value,
    ) -> Option<bool> {
        let (mut parts, _) = axum::http::Request::builder()
            .uri(endpoint::RESPONSES)
            .body(())
            .ok()?
            .into_parts();
        parts.headers = incoming.clone();
        self.probe_response_item(provider, origin, &parts, Some(model), item)
            .await
    }

    /// Return `Some(false)` only for an explicit rejection of the tested item;
    /// all other outcomes remain unknown. The invalid sentinel requests validation
    /// failure, but a permissive server may still generate up to one token.
    pub(crate) async fn probe_response_item(
        &self,
        provider: &Arc<Provider>,
        origin: Option<&Arc<Provider>>,
        parts: &Parts,
        model: Option<&str>,
        item: serde_json::Value,
    ) -> Option<bool> {
        provider.validate_credential_scope(origin).ok()?;
        let item_type = item.get(field::TYPE)?.as_str()?.to_owned();
        let url = provider.upstream_url(&parts.uri).ok()?;
        let mut headers = discovery_headers(provider, &parts.headers, &url)?;
        remove_websocket_headers(&mut headers);
        let mut body = serde_json::json!({
            "input": [item, {"type":"__model_router_capability_check__"}],
            "max_output_tokens": 1,
            "store": false,
        });
        if let Some(model) = model {
            body[field::MODEL] = serde_json::Value::String(model.to_owned());
        }
        tokio::time::timeout(DISCOVERY_TIMEOUT, async {
            let response = self
                .discovery_client(&url)
                .request(Method::POST, url)
                .headers(headers)
                .header(header::CONTENT_TYPE, media_type::JSON)
                .body(body.to_string())
                .send()
                .await
                .ok()?;
            if !matches!(
                response.status(),
                StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
            ) {
                return None;
            }
            let document = read_document(response).await?;
            let message = document.pointer(pointer::ERROR_MESSAGE)?.as_str()?;
            let rejected = message.starts_with(&format!(
                "Unsupported Responses API input item type: '{item_type}'"
            )) || message == format!("Unknown input type: {item_type}")
                || message
                    == format!("The '{item_type}' item type is not supported with this model.");
            rejected.then_some(false)
        })
        .await
        .ok()
        .flatten()
    }

    /// Optional read-only information sources. Unavailable sources supply no facts.
    pub(crate) async fn discover(
        &self,
        provider: &Arc<Provider>,
        incoming: &HeaderMap,
        mut found: Discovery,
        models: &[serde_json::Value],
        format: CatalogFormat,
    ) -> Discovery {
        let mut info = Vec::new();
        let mut tools = Vec::new();
        let mut seen = BTreeSet::new();
        for url in &provider.discovery_urls {
            if !seen.insert(url.clone()) {
                continue;
            }
            if capabilities::is_tools_path(url.path()) {
                tools.push(url.clone());
            } else {
                info.push(url.clone());
            }
        }
        add_tool_paths(
            &provider.base_url,
            &found.tools_paths,
            &mut tools,
            &mut seen,
        );
        let documents = join_all(
            info.iter()
                .map(|url| self.discover_at(provider, incoming, url)),
        )
        .await;
        for (url, document) in info.iter().zip(documents) {
            let Some(document) = document else { continue };
            add_tool_paths(url, &document.tools_paths, &mut tools, &mut seen);
            found.merge(document);
        }
        let unsupported = match provider.capabilities.tool_inventory {
            Some(supported) => !supported,
            None => {
                found.capabilities.tool_inventory == Some(false)
                    || (!models.is_empty()
                        && models.iter().all(|model| {
                            format
                                .model_id(model)
                                .is_ok_and(|id| found.for_model(id).tool_inventory == Some(false))
                        }))
            }
        };
        if !unsupported {
            for document in join_all(
                tools
                    .iter()
                    .map(|url| self.discover_at(provider, incoming, url)),
            )
            .await
            .into_iter()
            .flatten()
            {
                found.merge(document);
            }
        }
        found
    }

    async fn discover_at(
        &self,
        provider: &Provider,
        incoming: &HeaderMap,
        url: &Url,
    ) -> Option<Discovery> {
        // Explicit external sources are read anonymously; advertised links stay same-origin.
        let headers = discovery_headers(provider, incoming, url)?;
        tokio::time::timeout(DISCOVERY_TIMEOUT, async {
            let response = self
                .discovery_client(url)
                .get(url.clone())
                .headers(headers)
                .send()
                .await
                .ok()?;
            if response.status() != StatusCode::OK {
                return None;
            }
            Some(capabilities::parse(&read_document(response).await?))
        })
        .await
        .ok()
        .flatten()
    }
}

fn discovery_headers(provider: &Provider, incoming: &HeaderMap, url: &Url) -> Option<HeaderMap> {
    let mut headers = if url.origin() == provider.base_url.origin() {
        provider.request_headers(incoming).ok()?
    } else {
        HeaderMap::new()
    };
    remove_body_headers(&mut headers);
    for name in [
        header::IDEMPOTENCY_KEY,
        header::IF_NONE_MATCH,
        header::IF_MODIFIED_SINCE,
        header::CONTENT_TYPE,
    ] {
        headers.remove(name);
    }
    Some(headers)
}

async fn read_document(response: reqwest::Response) -> Option<serde_json::Value> {
    let headers = response.headers().clone();
    let bytes = decode_body(response_reader(response), &headers)
        .await
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn add_tool_paths(source: &Url, paths: &[String], tools: &mut Vec<Url>, seen: &mut BTreeSet<Url>) {
    for path in paths {
        if let Ok(endpoint) = source.join(path)
            && endpoint.origin() == source.origin()
            && seen.insert(endpoint.clone())
        {
            tools.push(endpoint);
        }
    }
}
