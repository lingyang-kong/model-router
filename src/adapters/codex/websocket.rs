use std::sync::Arc;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use futures_util::FutureExt;
use serde::Deserialize;
use tokio_tungstenite::tungstenite::Message;

use super::{ROUTING_HINT_HEADER, compaction_transport, event, transport};
use crate::adapters::websocket::{WebSocketAction, WebSocketContext, WebSocketSwitch};
use crate::body;
use crate::error::Error;

#[derive(Deserialize)]
struct Selector {
    #[serde(rename = "type")]
    kind: Option<String>,
    model: Option<String>,
    previous_response_id: Option<String>,
}

pub(in crate::adapters) async fn route(
    message: Message,
    context: &WebSocketContext,
) -> WebSocketAction {
    let Message::Text(text) = message else {
        return WebSocketAction::Forward(message);
    };
    let Ok(selector) = serde_json::from_str::<Selector>(&text) else {
        return WebSocketAction::Forward(Message::Text(text));
    };
    if selector.kind.as_deref() != Some(event::CREATE) {
        return WebSocketAction::Forward(Message::Text(text));
    }
    let Some(original_model) = selector.model.as_deref().filter(|id| !id.is_empty()) else {
        return failure(Error::bad_request("WebSocket inference requires a model")).await;
    };
    let target = context.state.config.model_overrides.target(original_model);
    let model = target.unwrap_or(original_model);
    let provider = match context
        .state
        .resolve_provider(Some(model), context.origin.as_ref())
        .await
    {
        Ok(provider) => provider,
        Err(error) => return failure(error).await,
    };
    if let Err(error) = provider.validate_credential_scope(context.origin.as_ref()) {
        return failure(error).await;
    }
    if Arc::ptr_eq(&provider, &context.provider) {
        // A continuation can repeat the pinned effort but omit its latest update.
        // https://github.com/openai/codex/blob/main/codex-rs/core/tests/suite/reasoning_effort_override.rs
        if selector.previous_response_id.is_some()
            && target.is_some()
            && provider
                .capabilities_for(Some(model))
                .reasoning_effort_updates
                == Some(false)
        {
            return previous_response_not_found("Reasoning effort translation requires full input");
        }
        let text = match target {
            Some(target) => match body::rewrite_model(text.as_bytes(), target) {
                Ok(bytes) => String::from_utf8(bytes).expect("JSON is UTF-8").into(),
                Err(error) => return failure(error).await,
            },
            None => text,
        };
        return transport::websocket_request(text, context, Some(model)).await;
    }
    if selector.previous_response_id.is_some() {
        return previous_response_not_found("Provider connection changed; retry with full input");
    }
    let mut routed = context.clone();
    routed.provider = provider;
    if let Ok(hint) = format!("model={model}").parse() {
        routed.headers.insert(ROUTING_HINT_HEADER, hint);
    }
    let opening_context = routed.clone();
    WebSocketAction::Switch(Box::new(WebSocketSwitch {
        context: routed,
        request: Message::Text(text),
        opening: open(opening_context).boxed(),
    }))
}

pub(super) async fn failure(error: Error) -> WebSocketAction {
    let event = compaction_transport::failure_event(error.into_response()).await;
    WebSocketAction::Respond(vec![Message::Text(event.to_string().into())])
}

pub(super) fn previous_response_not_found(message: &'static str) -> WebSocketAction {
    let event = serde_json::json!({"type":"error","status":StatusCode::BAD_REQUEST.as_u16(),"error":{
        "code":"previous_response_not_found", "message":message
    }});
    WebSocketAction::Respond(vec![Message::Text(event.to_string().into())])
}

async fn open(context: WebSocketContext) -> Result<reqwest::Upgraded, Vec<Message>> {
    if !context.provider.capabilities.supports_websocket() {
        // Codex retries a closed stream. An application error can stop the retry.
        return Err(vec![Message::Close(None)]);
    }
    let reply = match context.connect().await {
        Ok(reply) => reply,
        Err(error) => return Err(connection_failure(error).await),
    };
    if reply.status() == StatusCode::SWITCHING_PROTOCOLS {
        return match reply.upgrade().await {
            Ok(connection) => Ok(connection),
            Err(error) => Err(connection_failure(Error::bad_gateway(error)).await),
        };
    }
    let event = compaction_transport::failure_event(crate::router::stream_response(reply)).await;
    Err(vec![
        Message::Text(event.to_string().into()),
        Message::Close(None),
    ])
}

async fn connection_failure(error: Error) -> Vec<Message> {
    vec![
        Message::Text(
            compaction_transport::failure_event(error.into_response())
                .await
                .to_string()
                .into(),
        ),
        Message::Close(None),
    ]
}
