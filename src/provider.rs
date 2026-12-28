use axum::http::{HeaderMap, HeaderName, HeaderValue, Uri};
use std::collections::BTreeMap;
use std::env;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use anyhow::{Context, bail};
use garde::Validate;
use regex::Regex;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use url::{Host, Url};

use crate::capabilities::Capabilities;
use crate::catalog::CatalogFormat;
use crate::config::deserialize_headers;
use crate::error::{Error, Result};
use crate::header;

pub(crate) const BASE_URL_SCHEMES: [&str; 2] = ["http", "https"];
const PROVIDER_ID: &str = "[^/]+";
pub(crate) static PROVIDER_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(&format!("^{PROVIDER_ID}$")).expect("valid provider name pattern"));
static MODEL_REFERENCE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(r"^({PROVIDER_ID})/([\s\S]+)$")).expect("valid model reference pattern")
});
const MIN_MODEL_ID_LEN: usize = 1;

/// Forward incoming credentials, strip them, or use a bearer token from a named environment variable.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Deserialize, Validate)]
#[serde(rename_all = "snake_case")]
enum AuthMode {
    Passthrough,
    None,
    BearerEnv(#[garde(length(min = 1))] String),
}

/// A format name fetches /models. Set a format and path or file for a custom source.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Deserialize, Validate)]
#[garde(allow_unvalidated)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum CatalogSource {
    Default(CatalogFormat),
    Remote {
        format: CatalogFormat,
        #[garde(pattern("^/[^?#]*(#|$)"))]
        path: String,
    },
    File {
        format: CatalogFormat,
        file: PathBuf,
    },
}

impl CatalogSource {
    pub fn format(&self) -> CatalogFormat {
        match self {
            Self::Default(format) | Self::Remote { format, .. } | Self::File { format, .. } => {
                *format
            }
        }
    }

    pub fn path(&self) -> Option<&str> {
        match self {
            Self::Default(_) => Some("/models"),
            Self::Remote { path, .. } => Some(path),
            Self::File { .. } => None,
        }
    }
}

/// Catalog donor as provider/model. The model ID may contain slashes.
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[cfg_attr(test, schemars(extend("pattern" = MODEL_REFERENCE.as_str())))]
#[derive(Deserialize)]
#[serde(try_from = "String")]
pub(crate) struct ModelReference {
    pub provider: String,
    pub model: String,
}

impl TryFrom<String> for ModelReference {
    type Error = &'static str;

    fn try_from(reference: String) -> std::result::Result<Self, Self::Error> {
        let (_, [provider, model]) = MODEL_REFERENCE
            .captures(&reference)
            .ok_or("extends requires provider/model")?
            .extract();
        Ok(Self {
            provider: provider.to_owned(),
            model: model.to_owned(),
        })
    }
}

#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Default, Deserialize)]
pub(crate) struct ModelSettings {
    pub extends: Option<ModelReference>,
    #[serde(rename = "tool_mode")]
    pub codex_tool_mode: Option<CodexToolMode>,
    capabilities: Option<Capabilities>,
    #[serde(flatten)]
    pub metadata: Map<String, Value>,
}

#[cfg_attr(test, derive(schemars::JsonSchema))]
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

#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Deserialize, Validate)]
#[garde(allow_unvalidated)]
#[serde(deny_unknown_fields)]
pub(crate) struct Provider {
    /// HTTP or HTTPS base URL without a query. Incoming paths are appended.
    #[cfg_attr(test, schemars(with = "String"))]
    pub base_url: Url,
    auth: AuthMode,
    /// Static headers added after credential handling.
    #[serde(default, deserialize_with = "deserialize_static_headers")]
    #[cfg_attr(test, schemars(with = "BTreeMap<String, String>"))]
    http_headers: Vec<(HeaderName, HeaderValue)>,
    /// Map header names to environment variable names. Applied after static headers.
    #[serde(default, deserialize_with = "deserialize_headers")]
    #[cfg_attr(test, schemars(with = "BTreeMap<String, String>"))]
    env_http_headers: Vec<(HeaderName, String)>,

    #[garde(dive)]
    pub catalog: Option<CatalogSource>,
    /// Omit these Responses input types and items sharing their call IDs.
    #[serde(default)]
    pub drop_input_item_types: Vec<String>,
    #[serde(default)]
    pub capabilities: Capabilities,
    #[serde(default)]
    pub defaults: ModelSettings,
    #[serde(default)]
    #[cfg_attr(test, schemars(extend("propertyNames" = {"minLength": MIN_MODEL_ID_LEN})))]
    pub models: BTreeMap<String, ModelSettings>,

    #[serde(skip)]
    pub is_loopback: bool,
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
        if !PROVIDER_NAME.is_match(name) {
            bail!("Provider names must be nonempty and cannot contain /");
        }
        if !BASE_URL_SCHEMES.contains(&self.base_url.scheme()) {
            bail!("Providers require HTTP or HTTPS URLs");
        }
        if self.base_url.query().is_some() {
            bail!("Provider base URLs must not contain queries; clients supply query parameters");
        }
        if self.auth.validate().is_err() {
            bail!("providers.{name}.auth.bearer_env requires an environment variable name");
        }
        self.is_loopback = is_loopback_url(&self.base_url);
        if let Some(catalog) = &mut self.catalog {
            match catalog {
                CatalogSource::File { file: path, .. } => {
                    *path = if let Ok(relative) = path.strip_prefix("~") {
                        PathBuf::from(env::var_os("HOME").context("HOME is not set")?)
                            .join(relative)
                    } else {
                        root.join(&*path)
                    };
                }
                CatalogSource::Remote { path, .. } => {
                    let uri: Uri = path.parse().context("Invalid catalog endpoint path")?;
                    self.upstream_url(&uri)?;
                }
                CatalogSource::Default(_) => {}
            }
        }
        if self.defaults.capabilities.is_some() {
            bail!(
                "Move providers.{name}.defaults.capabilities to provider scope at providers.{name}.capabilities"
            );
        }
        for (id, model) in &mut self.models {
            if id.len() < MIN_MODEL_ID_LEN {
                bail!("Empty model ID in provider {name:?}");
            }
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
        matches!(self.auth, AuthMode::Passthrough)
    }

    pub(crate) fn validate_credential_scope(
        self: &Arc<Self>,
        origin: Option<&Arc<Self>>,
    ) -> Result<()> {
        if matches!(self.auth, AuthMode::Passthrough)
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
        if !matches!(self.auth, AuthMode::Passthrough) {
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
        if let AuthMode::BearerEnv(env_key) = &self.auth {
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

fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain("localhost")) => true,
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    }
}
