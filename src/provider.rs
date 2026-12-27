use axum::http::{HeaderMap, HeaderName, HeaderValue, Uri};
use std::collections::BTreeMap;
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use url::{Host, Url};

use crate::adapters::CatalogFormat;
use crate::capabilities::Capabilities;
use crate::error::{Error, Result};
use crate::protocol::header;

use crate::config::deserialize_headers;
#[derive(Deserialize)]
#[serde(tag = "auth", rename_all = "lowercase", deny_unknown_fields)]
enum AuthMode {
    Passthrough {},
    None {},
    Bearer { env_key: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CatalogSource {
    pub file: Option<PathBuf>,
    pub path: Option<String>,
    pub format: CatalogFormat,
}

#[derive(Deserialize)]
pub(crate) struct ModelReference {
    pub provider: String,
    pub model: String,
}

#[derive(Default, Deserialize)]
pub(crate) struct ModelSettings {
    pub extends: Option<ModelReference>,
    #[serde(rename = "tool_mode")]
    pub codex_tool_mode: Option<CodexToolMode>,
    capabilities: Option<Capabilities>,
    #[serde(flatten)]
    pub metadata: Map<String, Value>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CodexToolMode {
    Direct,
    CodeMode,
    CodeModeOnly,
}

impl CodexToolMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::CodeMode => "code_mode",
            Self::CodeModeOnly => "code_mode_only",
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Provider {
    pub base_url: Url,
    #[serde(skip)]
    pub is_loopback: bool,
    #[serde(flatten)]
    auth: AuthMode,
    #[serde(default)]
    pub drop_input_item_types: Vec<String>,
    pub catalog: Option<CatalogSource>,
    #[serde(default)]
    pub capabilities: Capabilities,
    #[serde(default)]
    pub defaults: ModelSettings,
    #[serde(default)]
    pub models: BTreeMap<String, ModelSettings>,
    #[serde(default, deserialize_with = "deserialize_static_headers")]
    http_headers: Vec<(HeaderName, HeaderValue)>,
    #[serde(default, deserialize_with = "deserialize_headers")]
    env_http_headers: Vec<(HeaderName, String)>,
}

fn deserialize_static_headers<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<(HeaderName, HeaderValue)>, D::Error> {
    deserialize_headers(deserializer)?
        .into_iter()
        .map(|(name, value)| {
            Ok((
                name,
                HeaderValue::try_from(value).map_err(D::Error::custom)?,
            ))
        })
        .collect()
}

impl Provider {
    pub(crate) fn resolve(&mut self, name: &str, root: &Path) -> anyhow::Result<()> {
        if name.is_empty() || !matches!(self.base_url.scheme(), "http" | "https") {
            bail!("Providers must have names and HTTP or HTTPS URLs");
        }
        if self.base_url.query().is_some() {
            bail!("Provider base URLs must not contain queries; clients supply query parameters");
        }
        self.is_loopback = is_loopback_url(&self.base_url);
        if let AuthMode::Bearer { env_key } = &self.auth
            && env_key.is_empty()
        {
            bail!("Bearer auth requires env_key naming the API key environment variable");
        }
        if let Some(catalog) = &mut self.catalog {
            match (&mut catalog.file, &catalog.path) {
                (Some(path), None) => {
                    *path = if let Ok(relative) = path.strip_prefix("~") {
                        PathBuf::from(env::var_os("HOME").context("HOME is not set")?)
                            .join(relative)
                    } else {
                        root.join(&*path)
                    };
                }
                (None, Some(path)) => {
                    let uri: Uri = path.parse().context("Invalid catalog endpoint path")?;
                    if !path.starts_with('/')
                        || uri.scheme().is_some()
                        || uri.authority().is_some()
                        || uri.query().is_some()
                    {
                        bail!("Catalog endpoints must be paths starting with /, without queries");
                    }
                    self.upstream_url(&uri)?;
                }
                _ => bail!("Catalog sources require exactly one of file or path"),
            }
        }
        if let Some(defaults) = self.defaults.capabilities.take() {
            self.capabilities = self
                .capabilities
                .with_overrides(defaults)
                .with_context(|| format!("Invalid default capabilities in provider {name:?}"))?;
        }
        for (id, model) in &mut self.models {
            if let Some(overrides) = model.capabilities.take() {
                model.capabilities = Some(
                    self.capabilities
                        .with_overrides(overrides)
                        .with_context(|| {
                            format!("Invalid capabilities for {id:?} in provider {name:?}")
                        })?,
                );
            }
        }
        Ok(())
    }
    pub(crate) fn capabilities_for(&self, model: Option<&str>) -> &Capabilities {
        model
            .and_then(|id| self.models.get(id))
            .and_then(|settings| settings.capabilities.as_ref())
            .unwrap_or(&self.capabilities)
    }

    pub(crate) fn uses_incoming_credentials(&self) -> bool {
        matches!(self.auth, AuthMode::Passthrough {})
    }

    pub(crate) fn validate_credential_scope(
        self: &Arc<Self>,
        origin: Option<&Arc<Self>>,
    ) -> Result<()> {
        if matches!(self.auth, AuthMode::Passthrough {})
            && origin.is_some_and(|origin| !Arc::ptr_eq(origin, self))
        {
            return Err(Error::bad_request(
                "Passthrough credentials require the matching provider; configure destination credentials for cross-provider routing",
            ));
        }
        Ok(())
    }

    pub(crate) fn upstream_url(&self, incoming: &Uri) -> Result<Url> {
        let mut target = self.base_url.clone();
        let path = format!("{}{}", target.path().trim_end_matches('/'), incoming.path());
        target.set_path(&path);
        // Reject normalization that could bypass the matched route.
        if target.path() != path {
            return Err(Error::bad_request(
                "Request path requires URL normalization",
            ));
        }
        target.set_query(incoming.query());
        Ok(target)
    }

    pub(crate) fn request_headers(&self, incoming: &HeaderMap) -> Result<HeaderMap> {
        let mut headers = incoming.clone();
        header::sanitize(&mut headers);
        // Request bodies choose their framing, including when trailers are present.
        headers.remove(header::CONTENT_LENGTH);
        const TRAILERS: &str = "trailers";
        if header::has_token(incoming, header::TE, TRAILERS) {
            headers.insert(header::TE, HeaderValue::from_static(TRAILERS));
            headers.insert(header::CONNECTION, HeaderValue::from_static("TE"));
        }
        if !matches!(self.auth, AuthMode::Passthrough {}) {
            let removed: Vec<_> = headers
                .keys()
                .filter(|name| {
                    header::CREDENTIALS.contains(*name)
                        || name.as_str().starts_with("chatgpt-")
                        || name.as_str().starts_with("x-openai-")
                })
                .cloned()
                .collect();
            for name in removed {
                headers.remove(name);
            }
        }
        if let AuthMode::Bearer { env_key } = &self.auth {
            let key = required_env_var(env_key)?;
            headers.insert(
                header::AUTHORIZATION,
                HeaderValue::try_from(format!("Bearer {key}"))
                    .map_err(|_| Error::service_unavailable("Invalid provider API credentials"))?,
            );
        }
        for (name, value) in &self.http_headers {
            headers.insert(name.clone(), value.clone());
        }
        for (name, variable) in &self.env_http_headers {
            headers.insert(
                name.clone(),
                HeaderValue::try_from(required_env_var(variable)?).map_err(|_| {
                    Error::service_unavailable("Invalid provider header credentials")
                })?,
            );
        }
        if self.capabilities.requires_uncompressed_requests() {
            headers.remove(header::CONTENT_ENCODING);
        }
        Ok(headers)
    }
}

fn required_env_var(variable: &str) -> Result<String> {
    env::var(variable)
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::service_unavailable("Provider credentials are not configured"))
}

pub(crate) fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain("localhost")) => true,
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    }
}
