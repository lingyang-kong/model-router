use std::sync::Arc;

use axum::extract::Request;
use axum::http::{Method, Request as HttpRequest};
use axum::response::Response;
use serde_json::Value;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use super::compaction::{self, RequestPlan};
use super::prompts::Templates;
use super::{
    compaction_transport, event, history, lite, multiagent, replay, response, tools, websocket,
};
use crate::adapters::websocket::{WebSocketAction, WebSocketContext};
use crate::body::BufferedRequest;
use crate::capabilities::Capabilities;
use crate::config::Provider;
use crate::error::{Error, Result};
use crate::protocol::header;
use crate::router::RouterState;

pub(crate) async fn forward(
    state: &Arc<RouterState>,
    request: Request,
    origin: Option<&Arc<Provider>>,
    prompts: &Templates,
) -> Result<Response> {
    let (mut parts, body) = request.into_parts();
    let buffered = BufferedRequest::collect(body, &parts.headers).await?;
    let (model, overridden) = buffered.resolve_model(&state.config.model_overrides)?;
    let model = model.as_deref();
    super::override_model_hint(&mut parts.headers, &state.config.model_overrides)?;
    let decoded = overridden.as_deref().unwrap_or_else(|| buffered.decoded());
    let provider = state.resolve_provider(model, origin).await?;
    provider.validate_credential_scope(origin)?;
    let capabilities = provider.capabilities_for(model);
    let lite_request = lite::http_enabled(&parts.headers);
    let plan = prepare_request(
        &provider,
        decoded,
        model,
        capabilities,
        lite_request,
        prompts,
    )?;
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
    lite::filter_http_header(request.headers_mut(), capabilities);
    let upstream = client.execute(request).await.map_err(Error::bad_gateway)?;
    if parts.method == Method::HEAD {
        return Ok(crate::router::stream_response(upstream));
    }
    response::restore(
        upstream,
        provider.capabilities.supports_encrypted_agent_messages(),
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

pub(super) fn websocket_request(
    text: Utf8Bytes,
    context: &WebSocketContext,
    model: Option<&str>,
    stream_id: Option<Value>,
) -> WebSocketAction {
    use futures_util::FutureExt;

    let provider = &context.provider;
    let capabilities = provider.capabilities_for(model);
    let prompts = context
        .state
        .prompts
        .for_request(&context.headers, &context.uri);
    let prepared = match prepare_request(
        provider,
        text.as_bytes(),
        model,
        capabilities,
        false,
        &prompts,
    ) {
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
    let mut request = HttpRequest::builder()
        .uri(context.uri.clone())
        .body(())
        .expect("WebSocket context URI is valid");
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
                Ok(response) => event::compaction_sequence(&response, stream_id.as_ref()),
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
    prompts: &Templates,
) -> Result<RequestPlan> {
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
    let mode = if capabilities.compaction_trigger == Some(false) {
        compaction::Mode::Text
    } else {
        compaction::Mode::Native
    };
    let plan = compaction::prepare(bytes, mode, model, prompts)?;
    let RequestPlan::Forward(rewritten) = plan else {
        return Ok(plan);
    };
    let replayed = replay::prepare(rewritten.as_deref().unwrap_or(bytes), capabilities)?;
    Ok(RequestPlan::Forward(replayed.or(rewritten).or(filtered)))
}
