use std::{
    pin::Pin,
    task::{Context, Poll},
};

use crate::compression::decode_body;
use crate::config::remove_body_headers;
use crate::error::{Error, Result as RouterResult};
use crate::model_overrides::ModelOverrides;
use crate::protocol::header;
use axum::{
    body::{Body, Bytes},
    http::HeaderMap,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use http_body_util::{BodyExt, StreamBody};
use serde::Deserialize;
use serde_json::value::RawValue;
use sync_wrapper::SyncWrapper;

#[derive(Deserialize)]
struct ModelSelector {
    model: Option<String>,
}

/// Only Unicode escapes can hide the ASCII letters in inspected JSON tokens.
pub(crate) fn has_json_unicode_escape(bytes: &[u8]) -> bool {
    memchr::memmem::find(bytes, b"\\u").is_some()
}

pub(crate) fn request_model(bytes: &[u8]) -> RouterResult<Option<String>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let selector: ModelSelector = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    if selector.model.as_deref() == Some("") {
        return Err(Error::bad_request("The model must be a nonempty string"));
    }
    Ok(selector.model)
}

/// Replace only the top-level model value, leaving opaque JSON bytes intact.
pub(crate) fn rewrite_model(bytes: &[u8], target: &str) -> RouterResult<Vec<u8>> {
    #[derive(Deserialize)]
    struct Selector<'a> {
        #[serde(borrow)]
        model: &'a RawValue,
    }
    let selector: Selector<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let raw = selector.model.get();
    // RawValue borrows its exact token from bytes, including escaped model IDs.
    let start = raw.as_ptr() as usize - bytes.as_ptr() as usize;
    let value = serde_json::to_vec(target).map_err(Error::bad_request)?;
    let mut rewritten = Vec::with_capacity(bytes.len() - raw.len() + value.len());
    rewritten.extend_from_slice(&bytes[..start]);
    rewritten.extend_from_slice(&value);
    rewritten.extend_from_slice(&bytes[start + raw.len()..]);
    Ok(rewritten)
}

pub(crate) fn rewritten_body(bytes: Vec<u8>, headers: &mut HeaderMap) -> reqwest::Body {
    // Changed bytes invalidate their encoding, length, integrity, and trailers.
    remove_body_headers(headers);
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::TE);
    reqwest::Body::from(bytes)
}

/// Keep the original payload and trailers while exposing decoded inspection bytes.
pub(crate) struct BufferedRequest {
    original: Bytes,
    trailers: Option<HeaderMap>,
    decoded: Option<Vec<u8>>,
}

impl BufferedRequest {
    pub(crate) async fn collect(body: Body, headers: &HeaderMap) -> RouterResult<Self> {
        let collected = body.collect().await.map_err(Error::bad_request)?;
        let trailers = collected.trailers().cloned();
        let original = collected.to_bytes();
        let decoded = if headers.contains_key(header::CONTENT_ENCODING) {
            Some(
                decode_body(std::io::Cursor::new(&original), headers)
                    .await
                    .map_err(Error::bad_request)?,
            )
        } else {
            None
        };
        Ok(Self {
            original,
            trailers,
            decoded,
        })
    }

    pub(crate) fn decoded(&self) -> &[u8] {
        self.decoded.as_deref().unwrap_or(&self.original)
    }

    pub(crate) fn resolve_model(
        &self,
        overrides: &ModelOverrides,
    ) -> RouterResult<(Option<String>, Option<Vec<u8>>)> {
        let bytes = self.decoded();
        let Some(model) = request_model(bytes)? else {
            return Ok((None, None));
        };
        let resolved = overrides.resolve(&model)?;
        if resolved == model {
            return Ok((Some(model), None));
        }
        let rewritten = rewrite_model(bytes, &resolved)?;
        Ok((Some(resolved.into_owned()), Some(rewritten)))
    }

    pub(crate) fn into_forward_body(
        self,
        rewritten: Option<Vec<u8>>,
        decompress: bool,
        headers: &mut HeaderMap,
    ) -> reqwest::Body {
        let replacement = if decompress {
            rewritten.or(self.decoded)
        } else {
            rewritten
        };
        match replacement {
            Some(bytes) => rewritten_body(bytes, headers),
            None => buffered_body(self.original, self.trailers),
        }
    }
}

pub(crate) fn response_reader(
    response: reqwest::Response,
) -> impl tokio::io::AsyncRead + Send + Unpin + 'static {
    let body: reqwest::Body = response.into();
    tokio_util::io::StreamReader::new(futures_util::TryStreamExt::map_err(
        Body::new(body).into_data_stream(),
        std::io::Error::other,
    ))
}

pub(crate) fn buffered_body(bytes: Bytes, trailers: Option<HeaderMap>) -> reqwest::Body {
    if let Some(trailers) = trailers {
        // An exact size hint makes Hyper send Content-Length and omit the
        // trailing fields on HTTP/1.1 connections.
        let frames = [
            Ok::<_, std::convert::Infallible>(Frame::data(bytes)),
            Ok(Frame::trailers(trailers)),
        ];
        reqwest::Body::wrap(StreamBody::new(futures_util::stream::iter(frames)))
    } else {
        reqwest::Body::from(bytes)
    }
}

/// Adapts Axum's body to reqwest without inspecting or retaining frames.
struct RequestBody {
    body: SyncWrapper<Body>,
    remaining: Option<u64>,
    ended: bool,
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        let body = this.body.get_mut();
        let frame = Pin::new(&mut *body).poll_frame(cx);
        this.remaining = body.size_hint().exact();
        this.ended = matches!(&frame, Poll::Ready(None)) || body.is_end_stream();
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.ended
    }
    fn size_hint(&self) -> SizeHint {
        self.remaining.map(SizeHint::with_exact).unwrap_or_default()
    }
}

pub(crate) fn stream_body(body: Body) -> reqwest::Body {
    let remaining = body.size_hint().exact();
    let ended = body.is_end_stream();
    reqwest::Body::wrap(RequestBody {
        body: SyncWrapper::new(body),
        remaining,
        ended,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[test]
    fn model_rewrite_preserves_opaque_fields_and_deep_payloads() {
        let input = format!(
            " {{\"mo\\u0064el\" : \"gpt-5.6-\\u006cuna\",\"opaque\":{{ \"model\":\"gpt-5.6-luna\",\"n\":123456789012345678901234567890 }},\"input\":{}0{}}}\n",
            "[".repeat(256),
            "]".repeat(256)
        );
        let expected = input.replacen(r#""gpt-5.6-\u006cuna""#, r#""gpt-6-luna""#, 1);
        assert_eq!(
            rewrite_model(input.as_bytes(), "gpt-6-luna").unwrap(),
            expected.as_bytes()
        );
    }

    #[tokio::test]
    async fn original_frames_lengths_and_trailers_are_forwarded() {
        let bytes = Bytes::from_static(b"opaque bytes");
        let pointer = bytes.as_ptr();
        let mut trailers = axum::http::HeaderMap::new();
        trailers.insert("x-checksum", "preserved".parse().unwrap());
        let frames = vec![
            Ok::<_, std::io::Error>(Frame::data(bytes)),
            Ok(Frame::trailers(trailers)),
        ];
        let body = Body::new(http_body_util::StreamBody::new(futures_util::stream::iter(
            frames,
        )));
        let mut forwarded = stream_body(body);
        assert_eq!(
            forwarded
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap()
                .as_ptr(),
            pointer
        );
        assert_eq!(
            forwarded
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_trailers()
                .unwrap()["x-checksum"],
            "preserved"
        );
        assert!(forwarded.frame().await.is_none());
        assert!(forwarded.is_end_stream());

        let mut known = stream_body(Body::from("not JSON"));
        assert_eq!(known.size_hint().exact(), Some(8));
        known.frame().await.unwrap().unwrap();
        assert_eq!(known.size_hint().exact(), Some(0));
    }

    #[tokio::test]
    async fn buffered_selection_preserves_original_bytes_and_trailers() {
        let first =
            Bytes::from_static(br#"{ "nested":{"model":"ignored"},"mo\u0064el":"vendor/\u96ea", "#);
        let second = Bytes::from_static(b"\"input\": \"unchanged\" }\n");
        let expected = [first.as_ref(), second.as_ref()].concat();
        let mut trailers = axum::http::HeaderMap::new();
        trailers.insert("x-checksum", "preserved".parse().unwrap());
        let frames = vec![
            Ok::<_, std::io::Error>(Frame::data(first)),
            Ok(Frame::data(second)),
            Ok(Frame::trailers(trailers)),
        ];
        let body = Body::new(http_body_util::StreamBody::new(futures_util::stream::iter(
            frames,
        )));
        let buffered = BufferedRequest::collect(body, &HeaderMap::new())
            .await
            .unwrap();
        let overrides = toml::from_str("'vendor/*' = ''").unwrap();
        let (model, rewritten) = buffered.resolve_model(&overrides).unwrap();
        assert!(rewritten.is_none());
        let mut forwarded = buffered.into_forward_body(None, false, &mut HeaderMap::new());
        assert_eq!(model.as_deref(), Some("vendor/雪"));
        assert_eq!(forwarded.size_hint().exact(), None);
        assert_eq!(
            forwarded
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap()
                .as_ref(),
            expected.as_slice()
        );
        assert_eq!(
            forwarded
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_trailers()
                .unwrap()["x-checksum"],
            "preserved"
        );
    }

    #[test]
    fn model_selector_ignores_deep_payloads_and_rejects_invalid_routing_values() {
        let deep = format!(
            "{{\"input\":{}0{},\"model\":\"native\"}}",
            "[".repeat(256),
            "]".repeat(256)
        );
        assert_eq!(
            request_model(deep.as_bytes())
                .unwrap_or_else(|_| panic!("ignored payload depth became a routing limit")),
            Some("native".into())
        );
        for input in [
            br#"{"model":7}"#.as_slice(),
            br#"{"model":""}"#,
            br#"{"model":"one","model":"two"}"#,
            br#"{"model":"unfinished"#,
        ] {
            assert!(request_model(input).is_err());
        }
    }
}
