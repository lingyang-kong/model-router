use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::Stream;
use serde_json::Value;
use tokio_util::io::StreamReader;

use super::compaction::{self, SummaryRequest};
use super::{event, lite, replay, response};
use crate::compression;
use crate::config::Provider;
use crate::error::Error;
use crate::protocol::{field, header};
use crate::router::RouterState;

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

pub(super) async fn summarize(
    state: Arc<RouterState>,
    provider: Arc<Provider>,
    origin: Option<Arc<Provider>>,
    mut parts: Parts,
    mut summary: SummaryRequest,
) -> Result<Value, Box<Response>> {
    parts.method = Method::POST;
    response::clean_rewritten_headers(&mut parts.headers);
    header::remove_websocket_headers(&mut parts.headers);
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(header::APPLICATION_JSON),
    );
    parts.headers.insert(
        header::ACCEPT,
        HeaderValue::from_static(header::APPLICATION_JSON),
    );
    let capabilities = provider.capabilities_for(summary.model.as_deref());
    loop {
        let body = summary.body().map_err(IntoResponse::into_response)?;
        let body = replay::prepare(&body, capabilities)
            .map_err(IntoResponse::into_response)?
            .unwrap_or(body);
        let (client, mut request) = state
            .prepare_request(&provider, origin.as_ref(), &parts, body.into())
            .map_err(IntoResponse::into_response)?;
        // Internal summaries and retries use distinct payloads and cannot share an idempotency key.
        request.headers_mut().remove(header::IDEMPOTENCY_KEY);
        lite::filter_http_header(request.headers_mut(), capabilities);
        let response = client
            .execute(request)
            .await
            .map_err(|error| Error::bad_gateway(error).into_response())?;
        let status = response.status();
        let headers = response.headers().clone();
        let reader = crate::body::response_reader(response);
        let bytes = compression::decode_body(reader, &headers)
            .await
            .map_err(|error| Error::bad_gateway(error).into_response())?;
        if !status.is_success() {
            if compaction::is_context_overflow(status.as_u16(), &bytes) && summary.trim_oldest() {
                continue;
            }
            return Err(Box::new(summary_error(status, headers, bytes)));
        }
        return summary
            .finish(&bytes)
            .map_err(|error| Box::new(error.into_response()));
    }
}

fn summary_error(status: StatusCode, mut headers: HeaderMap, bytes: Vec<u8>) -> Response {
    response::clean_rewritten_headers(&mut headers);
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

pub(super) fn sse(
    work: impl Future<Output = Result<Value, Box<Response>>> + Send + 'static,
) -> Response {
    // Returning the body immediately lets a dropped client cancel summary generation.
    let heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    Response::builder()
        .header(header::CONTENT_TYPE, header::TEXT_EVENT_STREAM)
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(sse_chunks(work, heartbeat)))
        .expect("static SSE response headers are valid")
}

fn sse_chunks(
    work: impl Future<Output = Result<Value, Box<Response>>> + Send + 'static,
    heartbeat: tokio::time::Interval,
) -> impl Stream<Item = Result<Bytes, io::Error>> + Send {
    use futures_util::FutureExt;

    let terminal_event = async move {
        match work.await {
            Ok(response) => encode_sse(event::compaction_sequence(&response, None)),
            Err(response) => encode_sse(vec![sse_failure_event(*response).await]),
        }
    };
    futures_util::stream::unfold(
        (Some(terminal_event.boxed()), heartbeat),
        |(mut terminal_event, mut heartbeat)| async move {
            let pending = terminal_event.as_mut()?;
            let bytes = tokio::select! {
                bytes = pending => {
                    terminal_event = None;
                    bytes
                }
                _ = heartbeat.tick() => Bytes::from_static(b": compacting\n\n"),
            };
            Some((Ok::<_, io::Error>(bytes), (terminal_event, heartbeat)))
        },
    )
}

fn encode_sse(events: Vec<Value>) -> Bytes {
    let mut bytes = Vec::new();
    for event in events {
        bytes.extend_from_slice(response::SSE_DATA_PREFIX);
        serde_json::to_writer(&mut bytes, &event).expect("JSON event serializes");
        bytes.extend_from_slice(b"\n\n");
    }
    bytes.into()
}

async fn sse_failure_event(response: Response) -> Value {
    let (status, error) = failure_details(response).await;
    serde_json::json!({"type":event::FAILED, "status":status, "response":{"status":"failed", "error":error}})
}

pub(super) async fn failure_event(response: Response, stream_id: Option<&Value>) -> Value {
    let (status, error) = failure_details(response).await;
    let mut event = serde_json::json!({"type":"error", "status":status, "error":error});
    if let Some(stream_id) = stream_id {
        event[field::STREAM_ID] = stream_id.clone();
    }
    event
}

async fn failure_details(response: Response) -> (u16, Value) {
    use futures_util::TryStreamExt;

    let (parts, body) = response.into_parts();
    let status = parts.status.as_u16();
    let reader = StreamReader::new(body.into_data_stream().map_err(io::Error::other));
    let body = compression::decode_body(reader, &parts.headers)
        .await
        .unwrap_or_else(|error| error.to_string().into_bytes());
    let mut error = serde_json::from_slice::<Value>(&body)
        .ok()
        .and_then(|body| body.get(field::ERROR).cloned())
        .unwrap_or_else(|| serde_json::json!({"message":String::from_utf8_lossy(&body)}));
    // Codex expects string codes; a numeric code makes it ignore the error event.
    if let Some(code @ Value::Number(_)) = error.get_mut(field::CODE) {
        *code = Value::String(code.to_string());
    }
    if !error.is_object() {
        let message = error
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| error.to_string());
        error = serde_json::json!({"message":message});
    }
    if let Some(value) = parts
        .headers
        .get(axum::http::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        && let Some(object) = error.as_object_mut()
    {
        let headers = object
            .entry("headers")
            .or_insert_with(|| serde_json::json!({}));
        if !headers.is_object() {
            *headers = serde_json::json!({});
        }
        headers["retry-after"] = Value::String(value.into());
    }
    (status, error)
}

pub(super) fn json(response: Value) -> Response {
    Json(response).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use serde_json::json;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn sse_keeps_sending_heartbeats_while_reading_an_error_body() {
        let (reading_body, mut body_started) = oneshot::channel();
        let (release_body, body_ready) = oneshot::channel();
        let body = Body::from_stream(futures_util::stream::once(async move {
            reading_body.send(()).unwrap();
            body_ready.await.unwrap();
            Ok::<_, io::Error>(Bytes::from_static(b"upstream unavailable"))
        }));
        let response = (StatusCode::SERVICE_UNAVAILABLE, body).into_response();
        let heartbeat = tokio::time::interval(Duration::from_millis(10));
        let mut chunks = Box::pin(sse_chunks(async { Err(Box::new(response)) }, heartbeat));

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let chunk = chunks.next().await.unwrap().unwrap();
                assert_eq!(chunk, b": compacting\n\n".as_slice());
                if body_started.try_recv().is_ok() {
                    break;
                }
            }
        })
        .await
        .expect("SSE heartbeat while the error body was pending");

        release_body.send(()).unwrap();
        let body = axum::body::to_bytes(Body::from_stream(chunks), usize::MAX)
            .await
            .unwrap();
        let event: Value = std::str::from_utf8(&body)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .map(|data| serde_json::from_str(data).unwrap())
            .unwrap();
        assert_eq!(event["type"], "response.failed");
        assert_eq!(event["status"], 503);
        assert_eq!(
            event["response"]["error"]["message"],
            "upstream unavailable"
        );
    }

    #[tokio::test]
    async fn transport_errors_preserve_retry_advice() {
        fn response() -> Response {
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header("retry-after", "17")
                .body(Body::from(
                    r#"{"error":{"code":"server_is_overloaded","message":"busy"}}"#,
                ))
                .unwrap()
        }
        assert_eq!(
            sse_failure_event(response()).await,
            json!({"type":"response.failed", "status":503, "response":{"status":"failed", "error":{
                "code":"server_is_overloaded", "message":"busy", "headers":{"retry-after":"17"}
            }}})
        );
        assert_eq!(
            failure_event(response(), Some(&json!("lane"))).await,
            json!({"type":"error", "status":503, "stream_id":"lane",
                "error":{"code":"server_is_overloaded", "message":"busy", "headers":{"retry-after":"17"}}})
        );
    }

    #[tokio::test]
    async fn sse_stream_emits_failure_with_http_date_and_existing_metadata() {
        let response = Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header("retry-after", "Wed, 21 Oct 2026 07:28:00 GMT")
            .body(Body::from(r#"{"error":{"code":"server_is_overloaded","message":"busy","headers":{"x-request-id":"abc"}}}"#))
            .unwrap();
        let stream = sse(async { Err(Box::new(response)) });
        assert_eq!(
            stream.headers()[header::CONTENT_TYPE],
            header::TEXT_EVENT_STREAM
        );
        let bytes = axum::body::to_bytes(stream.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        let data = text
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        let event: Value = serde_json::from_str(data).unwrap();
        assert_eq!(event["type"], "response.failed");
        assert_eq!(
            event["response"]["error"],
            json!({
                "code":"server_is_overloaded", "message":"busy", "headers":{
                    "x-request-id":"abc", "retry-after":"Wed, 21 Oct 2026 07:28:00 GMT"
                }
            })
        );
    }

    #[tokio::test]
    async fn compressed_text_errors_use_the_decoded_message() {
        let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header("content-encoding", "gzip")
            .body(crate::compression::encode_body(
                b"upstream unavailable".to_vec(),
                true,
            ))
            .unwrap();
        assert_eq!(
            failure_event(response, None).await,
            json!({"type":"error", "status":502, "error":{"message":"upstream unavailable"}})
        );
    }

    #[tokio::test]
    async fn failure_events_normalize_numeric_codes_and_preserve_other_fields() {
        for (code, expected) in [
            (json!(400), json!("400")),
            (
                json!("previous_response_not_found"),
                json!("previous_response_not_found"),
            ),
            (Value::Null, Value::Null),
        ] {
            let response = (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":{"code":code,"message":"upstream rejected request","type":"invalid_request_error"}})),
            )
                .into_response();
            let event = tokio::time::timeout(
                Duration::from_secs(1),
                failure_event(response, Some(&json!("lane"))),
            )
            .await
            .expect("upstream errors must be emitted promptly");
            assert_eq!(
                event,
                json!({
                    "type":"error", "status":400, "stream_id":"lane",
                    "error":{"code":expected,"message":"upstream rejected request","type":"invalid_request_error"}
                })
            );
        }
    }
}
