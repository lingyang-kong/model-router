use std::sync::Arc;

use axum::{http::StatusCode, response::IntoResponse};
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::{ROUTING_HINT_HEADER, compaction_transport, error_code, event, transport};
use crate::protocol::field;
use crate::{
    adapters::websocket::{WebSocketAction, WebSocketContext, WebSocketSwitch},
    body::rewrite_model,
    error::Error,
};

#[derive(Deserialize)]
struct Selector {
    #[serde(rename = "type")]
    kind: Option<String>,
    model: Option<String>,
    previous_response_id: Option<String>,
    stream_id: Option<Value>,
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
    if selector
        .kind
        .as_deref()
        .is_some_and(|kind| kind != event::CREATE)
    {
        return WebSocketAction::Forward(Message::Text(text));
    }
    let original_model = selector
        .model
        .as_deref()
        .or(context.original_model.as_deref());
    let resolved = match context.state.config.resolve_model(original_model) {
        Ok(resolved) => resolved,
        Err(error) => return failure(error, selector.stream_id),
    };
    let model = resolved.as_deref();
    let provider = match context
        .state
        .resolve_provider(model, context.origin.as_ref())
        .await
    {
        Ok(provider) => provider,
        Err(error) => return failure(error, selector.stream_id),
    };
    if let Err(error) = provider.validate_credential_scope(context.origin.as_ref()) {
        return failure(error, selector.stream_id);
    }
    if Arc::ptr_eq(&provider, &context.provider) {
        let overridden = model != original_model;
        // A continuation can repeat the pinned effort but omit its latest update.
        // https://github.com/openai/codex/blob/main/codex-rs/core/tests/suite/reasoning_effort_override.rs
        if selector.previous_response_id.is_some()
            && overridden
            && provider.capabilities_for(model).reasoning_effort_updates == Some(false)
        {
            return previous_response_not_found(
                "Reasoning effort translation requires full input",
                selector.stream_id,
            );
        }
        let text = match model {
            Some(target) if selector.model.is_some() && overridden => {
                match rewrite_model(text.as_bytes(), target) {
                    Ok(bytes) => String::from_utf8(bytes).expect("JSON is UTF-8").into(),
                    Err(error) => return failure(error, selector.stream_id),
                }
            }
            _ => text,
        };
        return transport::websocket_request(text, context, model, selector.stream_id);
    }
    if selector.previous_response_id.is_some() {
        return previous_response_not_found(
            "Provider connection changed; retry with full input",
            selector.stream_id,
        );
    }
    let mut routed = context.clone();
    routed.provider = provider;
    if let Some(model) = model {
        if let Ok(hint) = format!("model={model}").parse() {
            routed.headers.insert(ROUTING_HINT_HEADER, hint);
        }
    } else {
        routed.headers.remove(ROUTING_HINT_HEADER);
    }
    let opening_context = routed.clone();
    WebSocketAction::Switch(Box::new(WebSocketSwitch {
        context: routed,
        request: Message::Text(text),
        opening: open(opening_context, selector.stream_id).boxed(),
    }))
}

pub(super) fn failure(error: Error, stream_id: Option<Value>) -> WebSocketAction {
    WebSocketAction::Respond(
        async move {
            vec![Message::Text(
                compaction_transport::failure_event(error.into_response(), stream_id.as_ref())
                    .await
                    .to_string()
                    .into(),
            )]
        }
        .boxed(),
    )
}

pub(super) fn previous_response_not_found(
    message: &'static str,
    stream_id: Option<Value>,
) -> WebSocketAction {
    let mut event = serde_json::json!({"type":"error","status":StatusCode::BAD_REQUEST.as_u16(),"error":{
        "code":error_code::PREVIOUS_RESPONSE_NOT_FOUND, "message":message
    }});
    if let Some(stream_id) = stream_id {
        event[field::STREAM_ID] = stream_id;
    }
    WebSocketAction::Respond(async move { vec![Message::Text(event.to_string().into())] }.boxed())
}

async fn open(
    context: WebSocketContext,
    stream_id: Option<Value>,
) -> Result<reqwest::Upgraded, Vec<Message>> {
    if !context.provider.capabilities.supports_websocket() {
        // Codex retries a closed stream. An application error can stop the retry.
        return Err(vec![Message::Close(None)]);
    }
    let reply = match context.connect().await {
        Ok(reply) => reply,
        Err(error) => return Err(connection_failure(error, stream_id.as_ref()).await),
    };
    if reply.status() == StatusCode::SWITCHING_PROTOCOLS {
        return match reply.upgrade().await {
            Ok(connection) => Ok(connection),
            Err(error) => {
                Err(connection_failure(Error::bad_gateway(error), stream_id.as_ref()).await)
            }
        };
    }
    let event = compaction_transport::failure_event(
        crate::router::stream_response(reply),
        stream_id.as_ref(),
    )
    .await;
    Err(vec![
        Message::Text(event.to_string().into()),
        Message::Close(None),
    ])
}

async fn connection_failure(error: Error, stream_id: Option<&Value>) -> Vec<Message> {
    vec![
        Message::Text(
            compaction_transport::failure_event(error.into_response(), stream_id)
                .await
                .to_string()
                .into(),
        ),
        Message::Close(None),
    ]
}
