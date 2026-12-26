use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Version};
use axum::response::{IntoResponse, Response};
use hyper_util::rt::TokioIo;

use crate::adapters::websocket::WebSocketContext;
use crate::adapters::{ClientKind, codex};
use crate::body;
use crate::config::{Provider, RouteAction};
use crate::error::{Error, Result};
use crate::protocol::header;
use crate::router::{self, RouterState};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Tunnel,
    Adapted,
}

pub(crate) async fn forward(
    state: &Arc<RouterState>,
    mut request: Request,
    action: &RouteAction,
    origin: Option<&Arc<Provider>>,
    client: ClientKind,
) -> Result<Response> {
    let (hint, mode) = match action {
        RouteAction::Forward { .. } => (None, Mode::Tunnel),
        RouteAction::Model { .. } if client == ClientKind::Codex => {
            (codex::model_hint(request.headers())?, Mode::Adapted)
        }
        RouteAction::Model { .. } => {
            return Err(Error::bad_request(
                "WebSocket model routes require a supported client",
            ));
        }
        RouteAction::Catalog { .. } => {
            return Err(Error::bad_request("Catalog actions use HTTP requests"));
        }
    };
    let model = hint.map(|id| state.config.model_overrides.target(id).unwrap_or(id));
    let provider = match action {
        RouteAction::Forward {
            provider: Some(name),
        } => Arc::clone(state.config.provider(name)?),
        _ => state.resolve_provider(model, origin).await?,
    };
    if mode == Mode::Adapted && !provider.capabilities.supports_websocket() {
        provider.validate_credential_scope(origin)?;
        return Ok(StatusCode::UPGRADE_REQUIRED.into_response());
    }
    let original_model = hint.map(str::to_owned);
    let mut downstream = hyper::upgrade::on(&mut request);
    let (mut parts, body) = request.into_parts();
    if mode == Mode::Adapted {
        codex::override_model_hint(&mut parts.headers, &state.config.model_overrides)?;
    }
    let opening = connect(
        state,
        &provider,
        origin,
        &parts,
        body::stream_body(body),
        mode,
    );
    let response = tokio::select! {
        response = opening => response?,
        _ = &mut downstream => return Err(Error::bad_request("Client disconnected during WebSocket handshake")),
    };
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        let status = rejection_status(response.status());
        let mut response = router::stream_response(response);
        if response.status() != status {
            response.headers_mut().remove(header::CONTENT_LENGTH);
        }
        *response.status_mut() = status;
        return Ok(response);
    }
    let mut headers = response.headers().clone();
    header::sanitize(&mut headers);
    restore_upgrade_headers(response.headers(), &mut headers);
    let upstream = response.upgrade().await.map_err(Error::bad_gateway)?;
    let adaptation = (mode == Mode::Adapted).then(|| WebSocketContext {
        state: Arc::clone(state),
        provider: Arc::clone(&provider),
        headers: parts.headers,
        uri: parts.uri,
        original_model,
        origin: origin.cloned(),
    });
    tokio::spawn(async move {
        if let Ok(downstream) = downstream.await {
            let downstream = TokioIo::new(downstream);
            if let Some(context) = adaptation {
                crate::adapters::websocket::relay(downstream, upstream, context).await;
            } else {
                let mut downstream = downstream;
                let mut upstream = upstream;
                let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
            }
        }
    });
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    *response.headers_mut() = headers;
    Ok(response)
}

pub(crate) async fn connect(
    state: &RouterState,
    provider: &Arc<Provider>,
    origin: Option<&Arc<Provider>>,
    parts: &Parts,
    body: reqwest::Body,
    mode: Mode,
) -> Result<reqwest::Response> {
    let (client, mut request) = state.prepare_request(provider, origin, parts, body)?;
    restore_upgrade_headers(&parts.headers, request.headers_mut());
    if mode == Mode::Adapted {
        request
            .headers_mut()
            .remove(header::SEC_WEBSOCKET_EXTENSIONS);
        // Codex signals Lite per request in WebSocket client_metadata.
        // https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs
        request.headers_mut().remove(header::CODEX_RESPONSES_LITE);
    }
    *request.version_mut() = Version::HTTP_11;
    let response = client.execute(request).await.map_err(Error::bad_gateway)?;
    if mode == Mode::Adapted && response.status().is_success() {
        return Err(Error::bad_gateway(format!(
            "Upstream returned HTTP {} without upgrading to WebSocket",
            response.status().as_u16()
        )));
    }
    if mode == Mode::Adapted
        && response.status() == StatusCode::SWITCHING_PROTOCOLS
        && response
            .headers()
            .contains_key(header::SEC_WEBSOCKET_EXTENSIONS)
    {
        return Err(Error::bad_gateway(
            "Upstream negotiated an unsupported WebSocket extension",
        ));
    }
    Ok(response)
}

fn rejection_status(status: StatusCode) -> StatusCode {
    if status.is_success() {
        StatusCode::UPGRADE_REQUIRED
    } else {
        status
    }
}

/// Re-establish the upgrade on each HTTP hop; negotiation headers pass through.
fn restore_upgrade_headers(original: &HeaderMap, headers: &mut HeaderMap) {
    const UPGRADE: &str = "upgrade";
    if header::has_token(original, header::CONNECTION, UPGRADE) {
        headers.append(header::CONNECTION, HeaderValue::from_static(UPGRADE));
    }
    headers.remove(header::UPGRADE);
    for value in original.get_all(header::UPGRADE) {
        headers.append(header::UPGRADE, value.clone());
    }
}
