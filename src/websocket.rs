use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Version};
use axum::response::Response;
use hyper_util::rt::TokioIo;

use crate::body;
use crate::error::{Error, Result};
use crate::protocol::header;
use crate::provider::Provider;
use crate::router::{self, RouterState};

#[derive(Clone, Copy)]
pub(crate) enum Mode {
    Tunnel,
    Adapted(fn(&mut HeaderMap)),
}

pub(crate) async fn upgrade<F>(
    state: &RouterState,
    mut request: Request,
    provider: &Arc<Provider>,
    origin: Option<&Arc<Provider>>,
    mode: Mode,
    relay: impl FnOnce(TokioIo<hyper::upgrade::Upgraded>, reqwest::Upgraded, Parts) -> F
    + Send
    + 'static,
) -> Result<Response>
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut downstream = hyper::upgrade::on(&mut request);
    let (parts, body) = request.into_parts();
    let opening = connect(
        state,
        provider,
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
    tokio::spawn(async move {
        if let Ok(downstream) = downstream.await {
            relay(TokioIo::new(downstream), upstream, parts).await;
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
    if let Mode::Adapted(prepare) = mode {
        request
            .headers_mut()
            .remove(header::SEC_WEBSOCKET_EXTENSIONS);
        prepare(request.headers_mut());
    }
    *request.version_mut() = Version::HTTP_11;
    let response = client.execute(request).await.map_err(Error::bad_gateway)?;
    if matches!(mode, Mode::Adapted(_)) && response.status().is_success() {
        return Err(Error::bad_gateway(format!(
            "Upstream returned HTTP {} without upgrading to WebSocket",
            response.status().as_u16()
        )));
    }
    if matches!(mode, Mode::Adapted(_))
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
