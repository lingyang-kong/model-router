use std::sync::Arc;

use axum::{
    body::Body,
    http::{Method, request::Parts},
    response::Response,
};
use futures_util::FutureExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use crate::{
    body::BufferedRequest,
    capabilities::Capabilities,
    config::Provider,
    error::{Error, Result},
    protocol::header,
    router::RouterState,
};

use super::{
    compaction, compaction_transport, history, lite, multiagent, response, tools, websocket,
};
use crate::adapters::websocket::{WebSocketAction, WebSocketContext};

enum RequestPlan {
    Forward(Option<Vec<u8>>),
    Summary(compaction::SummaryRequest),
    Replay(&'static str),
}

pub(crate) async fn forward(
    state: &Arc<RouterState>,
    mut parts: Parts,
    body: Body,
    origin: Option<&Arc<Provider>>,
) -> Result<Response> {
    let buffered = BufferedRequest::collect(body, &parts.headers).await?;
    let (model, overridden) = buffered.resolve_model(&state.config.model_overrides)?;
    let model = model.as_deref();
    super::override_model_hint(&mut parts.headers, &state.config.model_overrides)?;
    let decoded = overridden.as_deref().unwrap_or_else(|| buffered.decoded());
    let provider = state.resolve_provider(model, origin).await?;
    provider.validate_credential_scope(origin)?;
    let capabilities = provider.capabilities_for(model);
    let lite_request = lite::http_enabled(&parts.headers);
    let plan = prepare_request(&provider, decoded, model, &capabilities, lite_request)?;
    let rewritten = match plan {
        RequestPlan::Replay(message) => return Err(Error::bad_request(message)),
        RequestPlan::Forward(rewritten) => rewritten,
        RequestPlan::Summary(summary) => {
            let stream = summary.stream;
            let work = compaction_transport::summarize(
                Arc::clone(state),
                Arc::clone(&provider),
                origin.cloned(),
                parts,
                summary,
            );
            return Ok(if stream {
                compaction_transport::sse(work)
            } else {
                match work.await {
                    Ok(response) => compaction_transport::json(response),
                    Err(response) => *response,
                }
            });
        }
    };
    let body = buffered.into_forward_body(
        rewritten.or(overridden),
        provider.capabilities.requires_uncompressed_requests(),
        &mut parts.headers,
    );
    let (client, mut request) = state.prepare_request(&provider, origin, &parts, body)?;
    lite::filter_http_header(request.headers_mut(), &capabilities);
    let upstream = client.execute(request).await.map_err(Error::bad_gateway)?;
    if parts.method == Method::HEAD {
        return Ok(crate::router::stream_response(upstream));
    }
    response::restore(
        upstream,
        provider.capabilities.encrypted_agent_message == Some(true),
    )
    .await
}

pub(in crate::adapters) fn adapt_websocket_response(message: Message, encrypted: bool) -> Message {
    let Message::Text(text) = message else {
        return message;
    };
    let rewritten = multiagent::restore_bytes_with_encryption(text.as_bytes(), encrypted);
    match rewritten {
        Ok(Some(bytes)) => Message::Text(String::from_utf8(bytes).expect("JSON is UTF-8").into()),
        Ok(None) | Err(_) => Message::Text(text),
    }
}

pub(in crate::adapters) async fn websocket_request(
    text: Utf8Bytes,
    context: &WebSocketContext,
    model: Option<&str>,
    stream_id: Option<Value>,
) -> WebSocketAction {
    let provider = &context.provider;
    let capabilities = provider.capabilities_for(model);
    let prepared = match prepare_request(provider, text.as_bytes(), model, &capabilities, false) {
        Ok(prepared) => prepared,
        Err(error) => return websocket::failure(error, stream_id),
    };
    let summary = match prepared {
        RequestPlan::Replay(message) => {
            return websocket::previous_response_not_found(message, stream_id);
        }
        RequestPlan::Forward(rewritten) => {
            return WebSocketAction::Forward(match rewritten {
                Some(bytes) => {
                    Message::Text(String::from_utf8(bytes).expect("JSON is UTF-8").into())
                }
                None => Message::Text(text),
            });
        }
        RequestPlan::Summary(summary) => summary,
    };
    let mut request = axum::http::Request::builder()
        .uri(context.uri.clone())
        .body(())
        .unwrap();
    *request.headers_mut() = context.headers.clone();
    request.headers_mut().remove(header::CODEX_RESPONSES_LITE);
    let (parts, _) = request.into_parts();
    let state = Arc::clone(&context.state);
    let provider = Arc::clone(provider);
    WebSocketAction::Respond(
        async move {
            let events = match compaction_transport::summarize(
                state,
                Arc::clone(&provider),
                Some(provider),
                parts,
                summary,
            )
            .await
            {
                Ok(response) => compaction::events(&response, stream_id.as_ref()),
                Err(response) => {
                    vec![compaction_transport::failure_event(*response, stream_id.as_ref()).await]
                }
            };
            events
                .into_iter()
                .map(|event| Message::Text(event.to_string().into()))
                .collect()
        }
        .boxed(),
    )
}

fn prepare_request(
    provider: &Provider,
    bytes: &[u8],
    model: Option<&str>,
    capabilities: &Capabilities,
    lite_request: bool,
) -> crate::error::Result<RequestPlan> {
    if capabilities.responses_lite == Some(false) && lite::needs_full_history(bytes, lite_request)?
    {
        return Ok(RequestPlan::Replay(
            "Responses Lite translation requires full input; retry without previous_response_id",
        ));
    }
    let filtered = history::prepare(provider, bytes, capabilities)?;
    let filtered = tools::prepare(
        filtered.as_deref().unwrap_or(bytes),
        capabilities,
        lite_request,
    )?
    .or(filtered);
    let bytes = filtered.as_deref().unwrap_or(bytes);
    let mut prepared = compaction::prepare(bytes, compaction::Mode::Native, model)?;
    let mut mode = compaction::Mode::Native;
    if prepared.native_trigger && capabilities.compaction_trigger == Some(false) {
        mode = compaction::Mode::Text;
    }
    if compaction::needs_full_history(bytes, mode)? {
        return Ok(RequestPlan::Replay(super::FULL_HISTORY_REQUIRED));
    }
    if mode == compaction::Mode::Text {
        prepared = compaction::prepare(bytes, mode, model)?;
    }
    if let Some(summary) = prepared.summary {
        return Ok(RequestPlan::Summary(summary));
    }
    let bytes = prepared.rewritten.as_deref().unwrap_or(bytes);
    if multiagent::request_may_need_adaptation(bytes) {
        let rewritten = prepare_multiagent(provider, bytes)?;
        prepared.rewritten = rewritten.or(prepared.rewritten);
    }
    Ok(RequestPlan::Forward(prepared.rewritten.or(filtered)))
}

pub(super) fn prepare_multiagent(provider: &Provider, bytes: &[u8]) -> Result<Option<Vec<u8>>> {
    multiagent::prepare_bytes_with_encryption(
        bytes,
        provider.capabilities.agent_message == Some(false),
        provider.capabilities.encrypted_agent_message == Some(true),
    )
    .map_err(Error::bad_request)
}
