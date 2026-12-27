use std::pin::Pin;
use std::task::{Context, Poll};

use crate::compression;
use crate::error::{Error, Result as RouterResult};
use crate::model_overrides::ModelOverrides;
use crate::protocol::header;
use axum::body::{Body, Bytes};
use axum::http::HeaderMap;
use http_body::{Body as HttpBody, Frame, SizeHint};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::value::RawValue;
use sync_wrapper::SyncWrapper;

pub(crate) struct RequestModel<'json> {
    id: String,
    token: &'json str,
}

impl<'json> RequestModel<'json> {
    pub(crate) fn parse(raw: &'json RawValue) -> RouterResult<Self> {
        let token = raw.get();
        let id: String = serde_json::from_str(token).map_err(Error::bad_request)?;
        if id.is_empty() {
            return Err(Error::bad_request("The model must be a nonempty string"));
        }
        Ok(Self { id, token })
    }

    fn rewrite(&self, bytes: &[u8], target: &str) -> Vec<u8> {
        let start = self.token.as_ptr() as usize - bytes.as_ptr() as usize;
        let value = serde_json::to_vec(target).expect("string serialization cannot fail");
        let mut rewritten = Vec::with_capacity(bytes.len() - self.token.len() + value.len());
        rewritten.extend_from_slice(&bytes[..start]);
        rewritten.extend_from_slice(&value);
        rewritten.extend_from_slice(&bytes[start + self.token.len()..]);
        rewritten
    }

    pub(crate) fn resolve(
        self,
        bytes: &[u8],
        overrides: &ModelOverrides,
    ) -> (String, Option<Vec<u8>>) {
        let Some(target) = overrides.target(&self.id) else {
            return (self.id, None);
        };
        (target.to_owned(), Some(self.rewrite(bytes, target)))
    }
}

fn request_model(bytes: &[u8]) -> RouterResult<Option<RequestModel<'_>>> {
    #[derive(Deserialize)]
    struct Selector<'json> {
        #[serde(borrow)]
        model: Option<&'json RawValue>,
    }

    if bytes.is_empty() {
        return Ok(None);
    }
    let selector: Selector<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    selector.model.map(RequestModel::parse).transpose()
}

pub(crate) fn rewritten_body(bytes: Vec<u8>, headers: &mut HeaderMap) -> reqwest::Body {
    // Changed bytes invalidate their encoding, length, integrity, and trailers.
    header::remove_body_headers(headers);
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::TE);
    reqwest::Body::from(bytes)
}

/// Keeps the original payload while exposing decoded inspection bytes.
pub(crate) struct BufferedRequest {
    original: Bytes,
    decoded: Option<Vec<u8>>,
}

impl BufferedRequest {
    pub(crate) async fn collect(body: Body, headers: &HeaderMap) -> RouterResult<Self> {
        let original = body.collect().await.map_err(Error::bad_request)?.to_bytes();
        let decoded = if headers.contains_key(header::CONTENT_ENCODING) {
            Some(
                compression::decode_body(std::io::Cursor::new(&original), headers)
                    .await
                    .map_err(Error::bad_request)?,
            )
        } else {
            None
        };
        Ok(Self { original, decoded })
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
        let (id, rewritten) = model.resolve(bytes, overrides);
        Ok((Some(id), rewritten))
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
            None => {
                headers.remove(header::TRAILER);
                reqwest::Body::from(self.original)
            }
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
            request_model(input.as_bytes())
                .unwrap()
                .unwrap()
                .rewrite(input.as_bytes(), "gpt-6-luna"),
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
    async fn buffered_selection_preserves_original_bytes() {
        let input =
            br#"{ "nested":{"model":"ignored"},"model":"vendor/\u96ea", "input": "unchanged" }"#;
        let buffered = BufferedRequest::collect(Body::from(input.as_slice()), &HeaderMap::new())
            .await
            .unwrap();
        let overrides = toml::from_str("'vendor/雪' = ''").unwrap();
        let (model, rewritten) = buffered.resolve_model(&overrides).unwrap();
        assert_eq!(model.as_deref(), Some("vendor/雪"));
        assert!(rewritten.is_none());
        let forwarded = buffered.into_forward_body(None, false, &mut HeaderMap::new());
        assert_eq!(forwarded.as_bytes().unwrap(), input);
    }

    #[test]
    fn model_selector_ignores_deep_payloads_and_rejects_invalid_routing_values() {
        let deep = format!(
            "{{\"input\":{}0{},\"model\":\"native\"}}",
            "[".repeat(256),
            "]".repeat(256)
        );
        assert_eq!(
            request_model(deep.as_bytes()).unwrap().unwrap().id,
            "native"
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
