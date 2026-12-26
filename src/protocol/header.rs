use axum::http::HeaderMap;

pub use axum::http::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_ENCODING,
    CONTENT_LENGTH, CONTENT_TYPE, COOKIE, ETAG, HOST, HeaderName, IF_MODIFIED_SINCE, IF_NONE_MATCH,
    LAST_MODIFIED, PROXY_AUTHENTICATE, PROXY_AUTHORIZATION, SEC_WEBSOCKET_EXTENSIONS,
    SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL, SEC_WEBSOCKET_VERSION, TE, TRAILER,
    TRANSFER_ENCODING, UPGRADE, VARY,
};

pub const ANTHROPIC_VERSION: HeaderName = HeaderName::from_static("anthropic-version");
pub const API_KEY: HeaderName = HeaderName::from_static("api-key");
pub const CHATGPT_ACCOUNT_ID: HeaderName = HeaderName::from_static("chatgpt-account-id");
pub const CODEX_RESPONSES_LITE: HeaderName =
    HeaderName::from_static("x-openai-internal-codex-responses-lite");
pub const CONTENT_DIGEST: HeaderName = HeaderName::from_static("content-digest");
pub const CONTENT_MD5: HeaderName = HeaderName::from_static("content-md5");
pub const DIGEST: HeaderName = HeaderName::from_static("digest");
pub const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");
pub const KEEP_ALIVE: HeaderName = HeaderName::from_static("keep-alive");
pub const OPENAI_ORGANIZATION: HeaderName = HeaderName::from_static("openai-organization");
pub const OPENAI_PROJECT: HeaderName = HeaderName::from_static("openai-project");
pub const ORIGINATOR: HeaderName = HeaderName::from_static("originator");
pub const PROXY_CONNECTION: HeaderName = HeaderName::from_static("proxy-connection");
pub const REPR_DIGEST: HeaderName = HeaderName::from_static("repr-digest");
pub const X_API_KEY: HeaderName = HeaderName::from_static("x-api-key");
pub const X_OPENAI_ORGANIZATION: HeaderName = HeaderName::from_static("x-openai-organization");
pub const X_OPENAI_PROJECT: HeaderName = HeaderName::from_static("x-openai-project");

pub const APPLICATION_JSON: &str = "application/json";
pub const TEXT_EVENT_STREAM: &str = "text/event-stream";

pub const CREDENTIALS: [HeaderName; 6] = [
    AUTHORIZATION,
    COOKIE,
    OPENAI_ORGANIZATION,
    OPENAI_PROJECT,
    X_API_KEY,
    API_KEY,
];

const HOP_BY_HOP: [HeaderName; 9] = [
    HOST,
    CONNECTION,
    KEEP_ALIVE,
    TRANSFER_ENCODING,
    UPGRADE,
    TE,
    PROXY_AUTHORIZATION,
    PROXY_AUTHENTICATE,
    PROXY_CONNECTION,
];

const BODY_HEADERS: [HeaderName; 6] = [
    CONTENT_ENCODING,
    CONTENT_MD5,
    DIGEST,
    CONTENT_DIGEST,
    REPR_DIGEST,
    TRAILER,
];

const WEBSOCKET_HANDSHAKE: [HeaderName; 4] = [
    SEC_WEBSOCKET_KEY,
    SEC_WEBSOCKET_VERSION,
    SEC_WEBSOCKET_PROTOCOL,
    SEC_WEBSOCKET_EXTENSIONS,
];

/// Removes encoding, integrity and trailer metadata. Callers handle body framing.
pub(crate) fn remove_body_headers(headers: &mut HeaderMap) {
    for name in BODY_HEADERS {
        headers.remove(name);
    }
}

pub(crate) fn remove_websocket_headers(headers: &mut HeaderMap) {
    for name in WEBSOCKET_HANDSHAKE {
        headers.remove(name);
    }
}

pub(crate) fn has_token(headers: &HeaderMap, name: HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case(token))
}

pub(crate) fn sanitize(headers: &mut HeaderMap) {
    let connections: Vec<_> = headers.get_all(CONNECTION).iter().cloned().collect();
    let nominated = connections
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|connection| connection.split(','));
    for name in nominated {
        if let Ok(name) = HeaderName::try_from(name.trim()) {
            headers.remove(name);
        }
    }
    for name in HOP_BY_HOP {
        headers.remove(name);
    }
}
