use std::{collections::VecDeque, io, pin::Pin};

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use futures_util::{Stream, StreamExt};
use http_body_util::BodyExt;
use tokio_util::io::ReaderStream;

use crate::protocol::{header, media_type};
use crate::{
    compression::{decode_body, decode_reader},
    error::{Error, Result},
};

const SSE_DATA_FIELD: &str = "data:";

pub(crate) async fn restore(response: reqwest::Response, encrypted: bool) -> Result<Response> {
    if !response.status().is_success()
        || matches!(
            response.status(),
            StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT | StatusCode::PARTIAL_CONTENT
        )
    {
        return Ok(crate::router::stream_response(response));
    }
    let content_type = content_type(response.headers());
    if content_type.starts_with(media_type::EVENT_STREAM) {
        return stream_sse(response, encrypted);
    }
    if content_type.split(';').next().unwrap_or("").trim() != media_type::JSON {
        return Ok(crate::router::stream_response(response));
    }
    let response: axum::http::Response<reqwest::Body> = response.into();
    let (parts, body) = response.into_parts();
    let collected = body.collect().await.map_err(Error::bad_gateway)?;
    let trailers = collected.trailers().cloned();
    let original = collected.to_bytes();
    restore_json_with_encryption(parts.status, parts.headers, original, trailers, encrypted).await
}

/// HTTP content types are case-insensitive; compare the decoded value in lowercase.
fn content_type(headers: &HeaderMap) -> String {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase()
}

async fn restore_json_with_encryption(
    status: axum::http::StatusCode,
    headers: HeaderMap,
    original: Bytes,
    trailers: Option<HeaderMap>,
    encrypted: bool,
) -> Result<Response> {
    let decoded = if headers.contains_key(header::CONTENT_ENCODING) {
        Some(
            decode_body(io::Cursor::new(original.as_ref()), &headers)
                .await
                .map_err(Error::bad_gateway)?,
        )
    } else {
        None
    };
    let bytes = decoded.as_deref().unwrap_or(&original);
    if let Ok(Some(output)) = super::multiagent::restore_bytes_with_encryption(bytes, encrypted) {
        return Ok(response_from_parts(
            status,
            headers,
            Body::from(output),
            true,
        ));
    }
    Ok(response_from_parts(
        status,
        headers,
        Body::new(crate::body::buffered_body(original, trailers)),
        false,
    ))
}

fn response_from_parts(
    status: axum::http::StatusCode,
    mut headers: HeaderMap,
    body: Body,
    rewritten: bool,
) -> Response {
    if rewritten {
        clean_rewritten_headers(&mut headers);
    } else {
        crate::config::sanitize_headers(&mut headers);
    }
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

pub(super) fn clean_rewritten_headers(headers: &mut HeaderMap) {
    crate::config::remove_body_headers(headers);
    headers.remove(header::CONTENT_LENGTH);
    crate::config::sanitize_headers(headers);
}

fn stream_sse(response: reqwest::Response, encrypted: bool) -> Result<Response> {
    let status = response.status();
    let mut headers = response.headers().clone();
    let reader = crate::body::response_reader(response);
    let reader = decode_reader(reader, &headers).map_err(Error::bad_gateway)?;
    clean_rewritten_headers(&mut headers);
    let stream = transform_sse_with_encryption(ReaderStream::new(reader), encrypted);
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok(response)
}

fn transform_sse_with_encryption<S>(
    input: S,
    encrypted: bool,
) -> impl Stream<Item = std::result::Result<Bytes, io::Error>> + Send
where
    S: Stream<Item = std::result::Result<Bytes, io::Error>> + Send + 'static,
{
    frame_sse(input)
        .map(move |result| result.map(|event| transform_event_with_encryption(event, encrypted)))
}

fn frame_sse<S>(input: S) -> impl Stream<Item = std::result::Result<Bytes, io::Error>> + Send
where
    S: Stream<Item = std::result::Result<Bytes, io::Error>> + Send + 'static,
{
    futures_util::stream::unfold(
        (
            Box::pin(input)
                as Pin<Box<dyn Stream<Item = std::result::Result<Bytes, io::Error>> + Send>>,
            SseParser::default(),
            VecDeque::<Vec<u8>>::new(),
            false,
        ),
        |(mut input, mut parser, mut ready, mut ended)| async move {
            loop {
                if let Some(output) = ready.pop_front() {
                    return Some((Ok(Bytes::from(output)), (input, parser, ready, ended)));
                }
                if ended {
                    parser.finish(&mut ready);
                    return ready
                        .pop_front()
                        .map(|output| (Ok(Bytes::from(output)), (input, parser, ready, true)));
                }
                match input.next().await {
                    Some(Ok(chunk)) => parser.push(&chunk, &mut ready),
                    Some(Err(error)) => return Some((Err(error), (input, parser, ready, true))),
                    None => ended = true,
                }
            }
        },
    )
}

#[derive(Default)]
struct SseParser {
    prefix_checked: bool,
    bom_prefix: usize,
    line: Vec<u8>,
    event: Vec<u8>,
    after_cr: bool,
    #[cfg(test)]
    scanned: usize,
}

impl SseParser {
    const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";

    fn push(&mut self, bytes: &[u8], ready: &mut VecDeque<Vec<u8>>) {
        for &byte in bytes {
            #[cfg(test)]
            {
                self.scanned += 1;
            }
            if !self.prefix_checked {
                // SSE ignores one leading UTF-8 BOM, even across chunk boundaries.
                if byte == Self::UTF8_BOM[self.bom_prefix] {
                    self.bom_prefix += 1;
                    self.prefix_checked = self.bom_prefix == Self::UTF8_BOM.len();
                    continue;
                }
                self.prefix_checked = true;
                self.line
                    .extend_from_slice(&Self::UTF8_BOM[..self.bom_prefix]);
            }
            if std::mem::replace(&mut self.after_cr, false) && byte == b'\n' {
                continue;
            }
            match byte {
                b'\r' | b'\n' => {
                    self.after_cr = byte == b'\r';
                    self.complete_line(ready);
                }
                _ => self.line.push(byte),
            }
        }
    }

    fn complete_line(&mut self, ready: &mut VecDeque<Vec<u8>>) {
        let blank = self.line.is_empty();
        // Normalize logical terminators before moving comments. Otherwise a CR
        // field ending and LF blank line can merge into CRLF across a removed comment.
        self.line.push(b'\n');
        if self.line.first() == Some(&b':') {
            // Comments carry no event data; send keepalives before buffered data.
            ready.push_back(std::mem::take(&mut self.line));
            return;
        }
        if blank && self.event.is_empty() {
            if let Some(last) = ready.back_mut() {
                last.append(&mut self.line);
            } else {
                ready.push_back(std::mem::take(&mut self.line));
            }
            return;
        }
        self.event.append(&mut self.line);
        if blank {
            ready.push_back(std::mem::take(&mut self.event));
        }
    }

    fn finish(&mut self, ready: &mut VecDeque<Vec<u8>>) {
        if !self.prefix_checked {
            self.line
                .extend_from_slice(&Self::UTF8_BOM[..self.bom_prefix]);
            self.prefix_checked = true;
        }
        if !self.line.is_empty() {
            if self.line.first() == Some(&b':') {
                ready.push_back(std::mem::take(&mut self.line));
            } else {
                self.event.append(&mut self.line);
            }
        }
        if !self.event.is_empty() {
            ready.push_back(std::mem::take(&mut self.event));
        }
    }
}

/// Event field lines have already been normalized to LF by the streaming parser.
fn transform_event_with_encryption(event: Bytes, encrypted: bool) -> Bytes {
    if !super::multiagent::response_may_need_adaptation(&event) {
        return event;
    }
    let text = match std::str::from_utf8(&event) {
        Ok(text) => text,
        Err(_) => return event,
    };
    let lines: Vec<_> = text.split_inclusive('\n').collect();
    let data: Vec<&str> = lines
        .iter()
        .filter_map(|line| {
            line.trim_end_matches('\n')
                .strip_prefix(SSE_DATA_FIELD)
                .map(|v| v.strip_prefix(' ').unwrap_or(v))
        })
        .collect();
    if data.is_empty() {
        return event;
    }
    let joined = data.join("\n");
    let Ok(Some(mut rewritten)) =
        super::multiagent::restore_bytes_with_encryption(joined.as_bytes(), encrypted)
    else {
        return event;
    };
    // Valid JSON cannot contain literal CR/LF inside strings. RawValue may keep
    // them as formatting whitespace; escaped newlines and all string bytes survive.
    rewritten.retain(|byte| !matches!(byte, b'\r' | b'\n'));
    let mut out = Vec::new();
    let mut replaced = false;
    for line in lines {
        let ending = if line.ends_with('\n') { "\n" } else { "" };
        if line.starts_with(SSE_DATA_FIELD) {
            if !replaced {
                out.extend_from_slice(super::SSE_DATA_PREFIX);
                out.extend_from_slice(&rewritten);
                out.extend_from_slice(ending.as_bytes());
                replaced = true;
            }
        } else {
            out.extend_from_slice(line.as_bytes());
        }
    }
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_compression::tokio::bufread::GzipEncoder;
    use serde_json::Value;
    use tokio::io::{AsyncReadExt, BufReader};

    #[test]
    fn unchanged_events_reuse_the_framed_buffer() {
        for event in [
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n".as_slice(),
            b"data: collaboration_compat\xff\n\n",
            b"event: collaboration_compat\n\n",
            b"data: collaboration_compat\n\n",
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"collaboration_compat\"}\n\n",
        ] {
            let bytes = Bytes::copy_from_slice(event);
            let pointer = bytes.as_ptr();
            let output = transform_event_with_encryption(bytes, false);
            assert_eq!(output.as_ref(), event);
            assert_eq!(output.as_ptr(), pointer);
        }
    }

    #[test]
    fn prefilter_preserves_deltas_and_restores_escaped_namespaces() {
        let ordinary = b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n";
        assert_eq!(
            transform_event_with_encryption(Bytes::from_static(ordinary), false),
            ordinary.as_slice()
        );
        let escaped = br#"data: {"type":"response.output_item.done","item":{"type":"function_call","namespace":"collab\u006fration_compat","name":"spawn_agent","arguments":"unchanged"}}

"#;
        let output = transform_event_with_encryption(Bytes::from_static(escaped), false);
        let document: Value =
            serde_json::from_slice(output.strip_prefix(b"data: ").unwrap()).unwrap();
        assert_eq!(document["item"]["namespace"], "collaboration");
        assert_eq!(document["item"]["arguments"], "unchanged");
    }

    #[tokio::test]
    async fn completed_event_rewrites_after_arbitrary_chunk_splits() {
        let raw = b"event: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":{\"output\":[{\"type\":\"function_call\",\"namespace\":\"collaboration_compat\",\"name\":\"collaboration_compat.spawn_agent\"}]}}\r\n\r\n";
        let chunks = raw
            .iter()
            .map(|byte| Ok::<_, io::Error>(Bytes::copy_from_slice(&[*byte])));
        let output = transform_sse_with_encryption(futures_util::stream::iter(chunks), false)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|result| result.unwrap())
            .collect::<Vec<_>>();
        let output = output.concat();
        assert!(
            output
                .windows(b"\"namespace\":\"collaboration\"".len())
                .any(|w| w == b"\"namespace\":\"collaboration\"")
        );
        assert!(
            output
                .windows(b"\"name\":\"spawn_agent\"".len())
                .any(|w| w == b"\"name\":\"spawn_agent\"")
        );
        assert!(output.ends_with(b"\n\n"));
    }

    async fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = GzipEncoder::new(BufReader::new(io::Cursor::new(bytes)));
        let mut output = Vec::new();
        encoder.read_to_end(&mut output).await.unwrap();
        output
    }

    #[tokio::test]
    async fn unchanged_and_invalid_json_forward_original_bytes_and_trailers() {
        for original in [br#"{"ok":true}"#.as_slice(), b"not json"] {
            for encoding in [None, Some("identity"), Some("gzip")] {
                let bytes = match encoding {
                    Some("gzip") => gzip(original).await,
                    _ => original.to_vec(),
                };
                let mut headers = HeaderMap::new();
                if let Some(encoding) = encoding {
                    headers.insert(header::CONTENT_ENCODING, encoding.parse().unwrap());
                }
                let mut trailers = HeaderMap::new();
                trailers.insert("x-checksum", "kept".parse().unwrap());
                let response = restore_json_with_encryption(
                    axum::http::StatusCode::OK,
                    headers.clone(),
                    Bytes::from(bytes.clone()),
                    Some(trailers),
                    false,
                )
                .await
                .unwrap();
                assert_eq!(response.headers(), &headers);
                let collected = response.into_body().collect().await.unwrap();
                assert_eq!(collected.trailers().unwrap()["x-checksum"], "kept");
                assert_eq!(collected.to_bytes().as_ref(), bytes);
            }
        }
    }

    #[tokio::test]
    async fn item_events_without_event_fields_restore_names_and_keep_arguments() {
        let raw = concat!(
            "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"namespace\":\"collaboration_compat\",\"name\":\"collaboration_compat.spawn_agent\",\"arguments\":\"{\\\"opaque\\\":true}\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"namespace\":\"collaboration_compat\",\"name\":\"collaboration_compat.send_message\",\"arguments\":\"literal payload\"}}\n\n"
        );
        let output = transform_sse_with_encryption(
            futures_util::stream::iter(
                raw.as_bytes()
                    .chunks(11)
                    .map(|chunk| Ok::<_, io::Error>(Bytes::copy_from_slice(chunk))),
            ),
            false,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|result| result.unwrap())
        .collect::<Vec<_>>()
        .concat();
        assert!(
            output
                .windows(b"\"namespace\":\"collaboration\"".len())
                .any(|w| w == b"\"namespace\":\"collaboration\"")
        );
        assert!(
            output
                .windows(b"\"name\":\"spawn_agent\"".len())
                .any(|w| w == b"\"name\":\"spawn_agent\"")
        );
        assert!(
            output
                .windows(b"\"name\":\"send_message\"".len())
                .any(|w| w == b"\"name\":\"send_message\"")
        );
        assert!(
            output
                .windows(b"literal payload".len())
                .any(|w| w == b"literal payload")
        );
        assert!(output.windows(b"opaque".len()).any(|w| w == b"opaque"));
    }

    #[tokio::test]
    async fn opaque_events_are_preserved_and_emitted_before_stream_completion() {
        let first = Bytes::from_static(
            ": keepalive\r\n\r\nevent: response.delta\ndata: {\"delta\":\"雪\"}\n\n".as_bytes(),
        );
        let second = futures_util::stream::pending::<std::result::Result<Bytes, io::Error>>();
        let output = transform_sse_with_encryption(
            futures_util::stream::once(async move { Ok(first) }).chain(second),
            false,
        );
        tokio::pin!(output);
        let emitted = tokio::time::timeout(std::time::Duration::from_millis(100), output.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(emitted.as_ref(), b": keepalive\n\n");
        let emitted = output.next().await.unwrap().unwrap();
        assert_eq!(
            emitted.as_ref(),
            "event: response.delta\ndata: {\"delta\":\"雪\"}\n\n".as_bytes()
        );
    }

    #[tokio::test]
    async fn heartbeat_cr_line_is_emitted_without_waiting_for_lf_or_eof() {
        let first = futures_util::stream::once(async {
            Ok::<_, io::Error>(Bytes::from_static(b":ping\r"))
        });
        let input = first.chain(futures_util::stream::pending());
        let mut output = Box::pin(transform_sse_with_encryption(input, false));
        let emitted = tokio::time::timeout(std::time::Duration::from_millis(100), output.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(emitted.as_ref(), b":ping\n");
    }

    #[tokio::test]
    async fn cr_lines_split_crlf_and_interspersed_comments_are_handled() {
        let chunks = [
            b"data: one\rdata: two\r: between\r\n\r".as_slice(),
            b"\ndata: three\r\r".as_slice(),
        ];
        let output = transform_sse_with_encryption(
            futures_util::stream::iter(
                chunks
                    .into_iter()
                    .map(|chunk| Ok::<_, io::Error>(Bytes::copy_from_slice(chunk))),
            ),
            false,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|result| result.unwrap())
        .collect::<Vec<_>>()
        .concat();
        assert_eq!(
            output,
            b": between\ndata: one\ndata: two\n\ndata: three\n\n"
        );
    }

    #[test]
    fn parser_scans_each_input_byte_once_across_tiny_chunks() {
        let input = b"event: response.delta\rdata: {\"delta\":\"hello\"}\r\r";
        let mut parser = SseParser::default();
        let mut ready = VecDeque::new();
        for byte in input {
            parser.push(std::slice::from_ref(byte), &mut ready);
        }
        assert_eq!(parser.scanned, input.len());
        assert_eq!(
            ready.into_iter().flatten().collect::<Vec<_>>(),
            b"event: response.delta\ndata: {\"delta\":\"hello\"}\n\n"
        );
    }

    #[test]
    fn leading_bom_is_removed_before_comments_move_ahead_of_data() {
        let input = b"\xef\xbb\xbfdata: first\n: heartbeat\n\ndata: second\n\n";
        for chunk_size in 1..=input.len() {
            let mut parser = SseParser::default();
            let mut ready = VecDeque::new();
            for chunk in input.chunks(chunk_size) {
                parser.push(chunk, &mut ready);
            }
            assert_eq!(
                ready.into_iter().flatten().collect::<Vec<_>>(),
                b": heartbeat\ndata: first\n\ndata: second\n\n",
                "chunk size {chunk_size}"
            );
        }
    }

    #[tokio::test]
    async fn leading_bom_allows_first_tool_event_restoration_at_every_split() {
        let event = b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"namespace\":\"collaboration_compat\",\"name\":\"collaboration_compat.spawn_agent\"}}\n\n";
        let expected = transform_event_with_encryption(Bytes::from_static(event), false);
        assert_ne!(expected, event.as_slice());
        let input = [SseParser::UTF8_BOM, event].concat();
        for split in 0..=input.len() {
            let chunks = [input[..split].to_vec(), input[split..].to_vec()];
            let output = transform_sse_with_encryption(
                futures_util::stream::iter(
                    chunks
                        .into_iter()
                        .map(|chunk| Ok::<_, io::Error>(Bytes::from(chunk))),
                ),
                false,
            )
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|result| result.unwrap())
            .collect::<Vec<_>>()
            .concat();
            assert_eq!(output, expected, "split {split}");
        }
    }

    #[test]
    fn bom_detection_preserves_other_prefixes_and_subsequent_boms() {
        for (input, expected) in [
            (b"".as_slice(), b"".as_slice()),
            (b"\xef", b"\xef"),
            (b"\xef\xbb", b"\xef\xbb"),
            (b"\xef\xbb\xbf", b""),
            (b"\xefx\n\n", b"\xefx\n\n"),
            (b"\xef\xbbx\n\n", b"\xef\xbbx\n\n"),
            (b"\xef\n\n", b"\xef\n\n"),
            (b"\xef\xbb\r\r", b"\xef\xbb\n\n"),
            (b"data: \xef\xbb\xbf\n\n", b"data: \xef\xbb\xbf\n\n"),
            (
                b"\xef\xbb\xbf\xef\xbb\xbfdata: one\n\n",
                b"\xef\xbb\xbfdata: one\n\n",
            ),
            (
                b"\n\xef\xbb\xbfdata: one\n\n",
                b"\n\xef\xbb\xbfdata: one\n\n",
            ),
        ] {
            let mut parser = SseParser::default();
            let mut ready = VecDeque::new();
            for byte in input {
                parser.push(std::slice::from_ref(byte), &mut ready);
            }
            parser.finish(&mut ready);
            parser.finish(&mut ready);
            assert_eq!(ready.into_iter().flatten().collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn extracting_comments_preserves_event_boundaries_for_every_line_ending() {
        for field in ["\n", "\r", "\r\n"] {
            for comment in ["\n", "\r", "\r\n"] {
                for blank in ["\n", "\r", "\r\n"] {
                    let input = format!(
                        "id: first{field}data: one{field}: heartbeat{comment}{blank}id: second\ndata: two\n\n"
                    );
                    // Adjacent CR and LF are one terminator in the input itself:
                    // this combination has no blank line, so it is not a two-event fixture.
                    if comment == "\r" && blank == "\n" {
                        continue;
                    }
                    for chunk_size in [1, 2, 7, input.len()] {
                        let mut parser = SseParser::default();
                        let mut ready = VecDeque::new();
                        let mut output = Vec::new();
                        for chunk in input.as_bytes().chunks(chunk_size) {
                            parser.push(chunk, &mut ready);
                            output.extend(ready.drain(..).flatten());
                        }
                        // Both events must be dispatched without waiting for EOF.
                        assert_eq!(
                            output,
                            b": heartbeat\nid: first\ndata: one\n\nid: second\ndata: two\n\n",
                            "field={field:?}, comment={comment:?}, blank={blank:?}, chunk={chunk_size}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn rewritten_multiline_json_keeps_string_escapes_and_deep_raw_values() {
        let deep = format!("{}\n0\n{}", "[".repeat(1000), "]".repeat(1000));
        let opaque = r#"{ "text": "a\n\r\u000A \" \\", "utf8": "雪" }"#;
        let json = format!(
            r#"{{"type":"response.output_item.done","item":{{"type":"function_call","namespace":"collaboration_compat","name":"spawn_agent"}},"deep":{deep},"opaque":{opaque}}}"#
        );
        let input = format!("data: {}\n\n", json.replace('\n', "\ndata: "));
        let output = transform_event_with_encryption(Bytes::from(input), false);
        let output = std::str::from_utf8(&output).unwrap();
        assert_eq!(
            output
                .lines()
                .filter(|line| line.starts_with("data:"))
                .count(),
            1
        );
        let payload = output
            .strip_prefix("data: ")
            .unwrap()
            .strip_suffix("\n\n")
            .unwrap();
        assert!(!payload.contains(['\r', '\n']));
        let object: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_str(payload).unwrap();
        assert_eq!(object["opaque"].get(), opaque);
        assert_eq!(object["deep"].get(), deep.replace('\n', ""));
        assert!(
            object["item"]
                .get()
                .contains(r#""namespace":"collaboration""#)
        );
    }

    #[test]
    fn ordinary_json_events_and_multiline_data_are_left_untouched() {
        for event in [
            b"event: response.delta\ndata: {\"type\":\"response.delta\"}\n\n".as_slice(),
            b"event: response.completed\ndata: {\"type\":\ndata: \"response.completed\"}\n\n",
        ] {
            assert_eq!(
                transform_event_with_encryption(Bytes::from_static(event), false),
                event
            );
        }
    }

    #[test]
    fn cr_only_json_events_restore_with_normalized_line_endings() {
        let event = b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"namespace\":\"collaboration_compat\",\"name\":\"spawn_agent\"}}\r\r";
        let mut parser = SseParser::default();
        let mut ready = VecDeque::new();
        parser.push(event, &mut ready);
        let output: Vec<_> = ready
            .into_iter()
            .flat_map(|event| transform_event_with_encryption(Bytes::from(event), false))
            .collect();
        assert!(
            output
                .windows(b"\"namespace\":\"collaboration\"".len())
                .any(|w| w == b"\"namespace\":\"collaboration\"")
        );
        assert!(output.ends_with(b"\n\n"));
    }
}
