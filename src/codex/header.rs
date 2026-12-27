use axum::http::HeaderName;

pub const RESPONSES_LITE: HeaderName =
    HeaderName::from_static("x-openai-internal-codex-responses-lite");
pub const ROUTING_HINT: HeaderName = HeaderName::from_static("x-codex-routing-hint");
pub const VERSION: HeaderName = HeaderName::from_static("version");
