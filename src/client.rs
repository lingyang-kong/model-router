use crate::authentication::Authentication;
use crate::error::{Error, Result};
use axum::http::HeaderMap;
use serde::Deserialize;
use std::collections::BTreeMap;

use crate::adapters::CatalogFormat;
use crate::protocol::header;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ClientKind {
    Codex,
    Openai,
    Anthropic,
}

impl ClientKind {
    pub fn from_headers(headers: &HeaderMap) -> Self {
        let codex = headers
            .get(header::ORIGINATOR)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|originator| originator.to_ascii_lowercase().contains("codex"));
        match (codex, headers.contains_key(header::ANTHROPIC_VERSION)) {
            (true, _) => Self::Codex,
            (false, true) => Self::Anthropic,
            (false, false) => Self::Openai,
        }
    }

    pub fn catalog_format(self) -> CatalogFormat {
        match self {
            Self::Codex => CatalogFormat::Codex,
            Self::Openai => CatalogFormat::Openai,
            Self::Anthropic => CatalogFormat::Anthropic,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClientProfile {
    pub provider: Option<ProviderSelection>,
    pub format: Option<CatalogFormat>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum ProviderSelection {
    Fixed(String),
    Authentication(BTreeMap<Authentication, String>),
}

impl ProviderSelection {
    pub fn select<'a>(&'a self, headers: &HeaderMap) -> Result<&'a str> {
        match self {
            Self::Fixed(name) => Ok(name),
            Self::Authentication(providers) => providers
                .get(&crate::authentication::classify(headers)?)
                .map(String::as_str)
                .ok_or_else(|| {
                    Error::bad_request("No provider configured for this authentication kind")
                }),
        }
    }

    pub(crate) fn names(&self) -> Vec<&str> {
        match self {
            Self::Fixed(name) => vec![name],
            Self::Authentication(providers) => providers.values().map(String::as_str).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_kind_uses_protocol_headers_with_openai_as_the_default() {
        let mut headers = HeaderMap::new();
        assert_eq!(ClientKind::from_headers(&headers), ClientKind::Openai);
        headers.insert("originator", "router_test_host".parse().unwrap());
        assert_eq!(ClientKind::from_headers(&headers), ClientKind::Openai);
        headers.insert("anthropic-version", "2023-06-01".parse().unwrap());
        assert_eq!(ClientKind::from_headers(&headers), ClientKind::Anthropic);
        headers.insert("originator", "codex_cli_rs".parse().unwrap());
        assert_eq!(ClientKind::from_headers(&headers), ClientKind::Codex);
        for (kind, format) in [
            (ClientKind::Openai, CatalogFormat::Openai),
            (ClientKind::Anthropic, CatalogFormat::Anthropic),
            (ClientKind::Codex, CatalogFormat::Codex),
        ] {
            assert_eq!(kind.catalog_format(), format);
        }
    }

    #[test]
    fn originator_value_identifies_codex_not_header_presence() {
        for value in [
            "codex_cli_rs",
            "codex-tui",
            "codex_vscode",
            "codex_atlas",
            "codex_chatgpt_desktop",
            "codex_work_desktop",
            "Codex Desktop",
            "my-CODEX-host",
            "codex_unrelated",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert("originator", value.parse().unwrap());
            assert_eq!(
                ClientKind::from_headers(&headers),
                ClientKind::Codex,
                "{value}"
            );
        }
        for value in ["", "claude-code", "router_test_host"] {
            let mut headers = HeaderMap::new();
            headers.insert("originator", value.parse().unwrap());
            assert_ne!(
                ClientKind::from_headers(&headers),
                ClientKind::Codex,
                "{value}"
            );
        }
    }
}
