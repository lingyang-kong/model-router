use std::{
    borrow::Cow,
    collections::BTreeMap,
    env,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, bail};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Uri};
use serde::{Deserialize, Deserializer, de::Error as _};
use serde_json::{Map, Value};
use url::{Host, Url};

use crate::model_overrides::ModelOverrides;
use crate::protocol::{header, token};
use crate::{
    adapters::{CatalogFormat, ClientKind},
    authentication::Authentication,
    capabilities::Capabilities,
    catalog::CatalogState,
    error::{Error, Result},
};

const CONFIG_PATH_ENV: &str = "MODEL_ROUTER_CONFIG";
const CONFIG_TOML_ENV: &str = "MODEL_ROUTER_CONFIG_TOML";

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
    pub capabilities: Option<Capabilities>,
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigDocument {
    providers: BTreeMap<String, Provider>,
    #[serde(default)]
    model_overrides: ModelOverrides,
    #[serde(default)]
    clients: BTreeMap<ClientKind, ClientProfile>,
    routes: Vec<Route>,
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

    fn names(&self) -> Vec<&str> {
        match self {
            Self::Fixed(name) => vec![name],
            Self::Authentication(providers) => providers.values().map(String::as_str).collect(),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Route {
    #[serde(default, deserialize_with = "deserialize_method")]
    method: Option<Method>,
    path: Option<String>,
    path_prefix: Option<String>,
    #[serde(default, deserialize_with = "deserialize_headers")]
    headers: Vec<(HeaderName, String)>,
    #[serde(default)]
    query: BTreeMap<String, String>,
    #[serde(flatten)]
    pub action: RouteAction,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum RouteAction {
    Forward { provider: Option<String> },
    Model {},
    Catalog {},
}

fn deserialize_method<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Method>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|method| Method::from_bytes(method.as_bytes()))
        .transpose()
        .map_err(D::Error::custom)
}

fn deserialize_headers<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<(HeaderName, String)>, D::Error> {
    BTreeMap::<String, String>::deserialize(deserializer)?
        .into_iter()
        .map(|(name, value)| Ok((HeaderName::try_from(name).map_err(D::Error::custom)?, value)))
        .collect()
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

impl RouteAction {
    pub fn provider(&self) -> Option<&str> {
        match self {
            Self::Forward { provider } => provider.as_deref(),
            Self::Model {} | Self::Catalog {} => None,
        }
    }
}

impl Route {
    pub fn matches(&self, method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
        self.method
            .as_ref()
            .is_none_or(|expected| expected == method)
            && self
                .path
                .as_deref()
                .is_none_or(|expected| expected == uri.path())
            && self
                .path_prefix
                .as_deref()
                .is_none_or(|prefix| uri.path().starts_with(prefix))
            && self.headers.iter().all(|(name, expected)| {
                headers
                    .get_all(name)
                    .iter()
                    .any(|value| value.as_bytes() == expected.as_bytes())
            })
            && self.query.iter().all(|(name, expected)| {
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                    .any(|(key, value)| &key == name && &value == expected)
            })
    }
}

pub struct Config {
    pub(crate) providers: BTreeMap<String, Arc<Provider>>,
    pub(crate) model_overrides: ModelOverrides,
    pub(crate) clients: BTreeMap<ClientKind, ClientProfile>,
    pub(crate) routes: Vec<Route>,
}

impl Config {
    /// Validate startup data and report concrete rewrites, including local catalog models.
    pub fn check_config(mut self) -> anyhow::Result<BTreeMap<String, String>> {
        CatalogState::load(&mut self)?;
        Ok(self.model_overrides.into_resolved())
    }

    /// Concrete override chains resolved at startup; wildcard domains may contain more IDs.
    pub fn resolved_model_overrides(&self) -> &BTreeMap<String, String> {
        self.model_overrides.resolved()
    }

    pub(crate) fn resolve_model<'a>(&self, model: Option<&'a str>) -> Result<Option<Cow<'a, str>>> {
        model.map(|id| self.model_overrides.resolve(id)).transpose()
    }

    pub fn from_env() -> anyhow::Result<Self> {
        let (text, root) = match env::var_os(CONFIG_PATH_ENV) {
            Some(path) => {
                let path = env::current_dir()?.join(path);
                let text =
                    std::fs::read_to_string(&path).context("Cannot read MODEL_ROUTER_CONFIG")?;
                (text, path.parent().unwrap().to_owned())
            }
            None => (
                env::var(CONFIG_TOML_ENV)
                    .context("Set MODEL_ROUTER_CONFIG or MODEL_ROUTER_CONFIG_TOML")?,
                env::current_dir()?,
            ),
        };
        Self::from_toml(&text, &root)
    }

    pub fn from_toml(text: &str, root: &Path) -> anyhow::Result<Self> {
        let ConfigDocument {
            mut providers,
            mut model_overrides,
            clients,
            routes,
        } = toml::from_str(text).context("Invalid router configuration")?;
        if providers.is_empty() {
            bail!("Configure at least one provider");
        }
        for (name, provider) in &mut providers {
            if name.is_empty() || !matches!(provider.base_url.scheme(), "http" | "https") {
                bail!("Providers must have names and HTTP or HTTPS URLs");
            }
            if provider.base_url.query().is_some() {
                bail!(
                    "Provider base URLs must not contain queries; clients supply query parameters"
                );
            }
            provider.is_loopback = is_loopback_url(&provider.base_url);
            if let AuthMode::Bearer { env_key } = &provider.auth
                && env_key.is_empty()
            {
                bail!("Bearer auth requires env_key naming the API key environment variable");
            }
            if let Some(catalog) = &mut provider.catalog {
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
                            bail!(
                                "Catalog endpoints must be paths starting with /, without queries"
                            );
                        }
                        provider.upstream_url(&uri)?;
                    }
                    _ => bail!("Catalog sources require exactly one of file or path"),
                }
            }
            if let Some(capabilities) = &provider.defaults.capabilities {
                capabilities.validate_model_scope().with_context(|| {
                    format!("Invalid default capabilities in provider {name:?}")
                })?;
            }
            for (id, model) in &provider.models {
                if let Some(capabilities) = &model.capabilities {
                    capabilities.validate_model_scope().with_context(|| {
                        format!("Invalid capabilities for {id:?} in provider {name:?}")
                    })?;
                }
                model_overrides.validate_and_cache(id).with_context(|| {
                    format!("Invalid model override for {id:?} in provider {name:?}")
                })?;
            }
        }
        if routes.is_empty() {
            bail!("Configure at least one routing rule");
        }
        for profile in clients.values() {
            if let Some(selection) = &profile.provider {
                for name in selection.names() {
                    if !providers.contains_key(name) {
                        bail!("Unknown provider in client profile: {name}");
                    }
                }
            }
        }
        for route in &routes {
            if let Some(name) = route.action.provider()
                && !providers.contains_key(name)
            {
                bail!("Unknown provider in routing rule: {name}");
            }
            if matches!(route.action, RouteAction::Catalog {})
                && providers
                    .values()
                    .all(|provider| provider.catalog.is_none())
            {
                bail!("Catalog routes require at least one catalog source");
            }
            if route.path.is_some() && route.path_prefix.is_some() {
                bail!("A route must use either path or path_prefix");
            }
            for path in route.path.iter().chain(route.path_prefix.iter()) {
                if !path.starts_with('/') {
                    bail!("Route paths must start with /");
                }
            }
        }
        Ok(Self {
            clients,
            model_overrides,
            providers: providers
                .into_iter()
                .map(|(name, provider)| (name, Arc::new(provider)))
                .collect(),
            routes,
        })
    }

    pub(crate) fn provider(&self, name: &str) -> Result<&Arc<Provider>> {
        self.providers
            .get(name)
            .ok_or_else(|| Error::bad_request(format!("Unknown provider: {name}")))
    }

    pub(crate) fn route(&self, method: &Method, uri: &Uri, headers: &HeaderMap) -> Result<&Route> {
        self.routes
            .iter()
            .find(|rule| rule.matches(method, uri, headers))
            .ok_or_else(|| Error::not_found("No routing rule matches this request"))
    }
}

impl Provider {
    pub(crate) fn capabilities_for(&self, model: Option<&str>) -> Cow<'_, Capabilities> {
        let defaults = self.defaults.capabilities.as_ref();
        let model = model
            .and_then(|id| self.models.get(id))
            .and_then(|settings| settings.capabilities.as_ref());
        if defaults.is_none() && model.is_none() {
            return Cow::Borrowed(&self.capabilities);
        }
        let mut capabilities = self.capabilities.clone();
        for overrides in [defaults, model].into_iter().flatten() {
            capabilities.apply_overrides(overrides);
        }
        Cow::Owned(capabilities)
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
        sanitize_headers(&mut headers);
        // Request bodies choose their framing, including when trailers are present.
        headers.remove(header::CONTENT_LENGTH);
        if header_has_token(incoming, header::TE, token::TRAILERS) {
            headers.insert(header::TE, HeaderValue::from_static(token::TRAILERS));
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

/// Remove encoding, integrity, and trailer metadata; callers handle body framing.
pub(crate) fn remove_body_headers(headers: &mut HeaderMap) {
    for name in [header::CONTENT_ENCODING]
        .into_iter()
        .chain(header::BODY_INTEGRITY)
    {
        headers.remove(name);
    }
}

pub(crate) fn remove_websocket_headers(headers: &mut HeaderMap) {
    for name in header::WEBSOCKET_HANDSHAKE {
        headers.remove(name);
    }
}

pub(crate) fn header_has_token(headers: &HeaderMap, name: HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case(token))
}

pub(crate) fn sanitize_headers(headers: &mut HeaderMap) {
    let connections: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .cloned()
        .collect();
    for connection in connections.iter().filter_map(|value| value.to_str().ok()) {
        for name in connection.split(',').map(str::trim) {
            if let Ok(name) = HeaderName::try_from(name) {
                headers.remove(name);
            }
        }
    }
    for name in header::HOP_BY_HOP {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_with_provider_settings(settings: &str) -> anyhow::Result<Config> {
        let text = format!(
            r#"
            [providers.api]
            base_url = "http://localhost:30000"
            auth = "none"
            {settings}
            [[routes]]
            action = "model"
            "#
        );
        Config::from_toml(&text, Path::new("."))
    }

    #[test]
    fn rejects_invalid_provider_settings() {
        for (settings, diagnostic) in [
            ("models.model.tool_mode='invalid'", "unknown variant"),
            ("supports_websocket=true", "unknown field"),
            ("decompress_requests=true", "unknown field"),
        ] {
            let error = config_with_provider_settings(settings)
                .err()
                .expect("invalid configuration");
            assert!(format!("{error:#}").contains(diagnostic), "{error:#}");
        }
    }

    #[test]
    fn rejects_provider_only_capabilities_on_models_and_defaults() {
        for setting in [
            "websocket=false",
            "compressed_requests=true",
            "agent_message=true",
            "encrypted_agent_message=true",
            "compaction_trigger=false",
        ] {
            for scope in ["defaults", "models.model"] {
                let settings = format!("{scope}.capabilities.{setting}");
                let error = config_with_provider_settings(&settings)
                    .err()
                    .expect("invalid capability scope");
                assert!(format!("{error:#}").contains("provider scope"), "{error:#}");
            }
        }
    }

    #[test]
    fn transport_capabilities_default_to_http_and_allow_compressed_requests() {
        for settings in [
            "",
            "capabilities = { websocket = false, compressed_requests = true }",
        ] {
            let config = config_with_provider_settings(settings).unwrap();
            let capabilities = &config.providers["api"].capabilities;
            assert!(!capabilities.supports_websocket());
            assert!(!capabilities.requires_uncompressed_requests());
        }
    }

    #[test]
    fn model_overrides_reject_ambiguous_or_invalid_targets() {
        let base = r#"
            [providers.api]
            base_url = "http://localhost:30000"
            auth = "none"
            [[routes]]
            action = "model"
        "#;
        for mappings in [r#"a = "b""#, r#"a = """#, "a = 'b'\nb = 'c'", ""] {
            let text = format!("{base}\n[model_overrides]\n{mappings}");
            assert!(Config::from_toml(&text, Path::new(".")).is_ok());
        }
        for mappings in [
            r#""" = "b""#,
            r#"a = "a""#,
            r#"a = " ""#,
            "a = 'b'\nb = 'a'",
            "'[' = 'b'",
            r#"a = "b;model=c""#,
            r#"a = "b\nc""#,
        ] {
            let text = format!("{base}\n[model_overrides]\n{mappings}");
            assert!(
                Config::from_toml(&text, Path::new(".")).is_err(),
                "{mappings}"
            );
        }
    }

    #[test]
    fn client_profiles_select_provider_and_catalog_format_independently() {
        let config = Config::from_toml(
            r#"
            [providers.api]
            base_url = "http://localhost:30000"
            auth = "passthrough"
            catalog = { path = "/models", format = "codex" }
            [clients.codex]
            provider = "api"
            [clients.openai]
            format = "anthropic"
            [[routes]]
            path = "/models"
            action = "catalog"
            [[routes]]
            action = "model"
            "#,
            Path::new("."),
        )
        .unwrap();
        assert_eq!(
            config.clients[&ClientKind::Codex]
                .provider
                .as_ref()
                .map(|selection| selection.select(&HeaderMap::new()).unwrap()),
            Some("api")
        );
        assert_eq!(config.clients[&ClientKind::Codex].format, None);
        assert!(config.clients[&ClientKind::Openai].provider.is_none());
        assert_eq!(
            config.clients[&ClientKind::Openai].format,
            Some(CatalogFormat::Anthropic)
        );
    }

    #[test]
    fn invalid_client_profiles_and_provider_specific_model_routes_are_rejected() {
        let base = r#"
            [providers.api]
            base_url = "http://localhost:30000"
            auth = "none"
            catalog = { path = "/models", format = "codex" }
        "#;
        for settings in [
            "[[routes]]\naction='model'\nprovider='api'",
            "[[routes]]\naction='catalog'\nprovider='api'",
            "[[routes]]\naction='catalog'\nformat='codex'",
            "[clients.codex]\nprovider='missing'\n[[routes]]\naction='model'",
            "[clients.codex]\nprovider={subscription='missing'}\n[[routes]]\naction='model'",
            "[clients.codex]\nprovider={api_key='missing'}\n[[routes]]\naction='model'",
            "[clients.codex]\nprovider={unknown='api'}\n[[routes]]\naction='model'",
            "[clients.unknown]\nprovider='api'\n[[routes]]\naction='model'",
            "[clients.codex]\nunknown=true\n[[routes]]\naction='model'",
            "[clients.codex]\nformat='unknown'\n[[routes]]\naction='model'",
        ] {
            assert!(
                Config::from_toml(&format!("{base}\n{settings}"), Path::new(".")).is_err(),
                "{settings}"
            );
        }
    }

    #[test]
    fn model_overrides_match_globs_with_alternatives_and_escapes() {
        let config = Config::from_toml(
            r#"
            [providers.test]
            base_url = "http://localhost:30000"
            auth = "none"
            [model_overrides]
            "gpt-{5.6-*,6-sol}" = ""
            "vendor/model-?" = ""
            "variant-[0-2]" = ""
            "letter-[!0-9]" = ""
            "model{,-preview}" = ""
            'literal-\*' = ""
            "nested-{a,{b,c}}" = ""
            "模型/*雪" = ""
            [[routes]]
            action = "forward"
            provider = "test"
            "#,
            Path::new("."),
        )
        .unwrap();
        let patterns = &config.model_overrides;
        for (id, expected) in [
            ("gpt-5.6-sol", true),
            ("gpt-5.6-", true),
            ("gpt-5.6-vendor/model", true),
            ("prefix-gpt-5.6-sol", false),
            ("gpt-6-sol", true),
            ("gpt-6-sol-next", false),
            ("GPT-6-sol", false),
            ("vendor/model-a", true),
            ("vendor/model-ab", false),
            ("variant-2", true),
            ("variant-3", false),
            ("letter-x", true),
            ("letter-2", false),
            ("model", true),
            ("model-preview", true),
            ("model-other", false),
            ("literal-*", true),
            ("literal-x", false),
            ("nested-c", true),
            ("nested-d", false),
            ("模型/小雪", true),
        ] {
            assert_eq!(patterns.is_match(id), expected, "{id}");
        }
    }

    #[test]
    fn malformed_model_override_patterns_fail_configuration_loading() {
        for pattern in ["[", "[z-a]", "model-{a,b", "model-}", "model-\\"] {
            let text = format!(
                r#"
                [providers.test]
                base_url = "http://localhost:30000"
                auth = "none"
                [model_overrides]
                {} = ""
                [[routes]]
                action = "forward"
                provider = "test"
                "#,
                toml::Value::String(pattern.to_owned())
            );
            assert!(
                Config::from_toml(&text, Path::new(".")).is_err(),
                "{pattern}"
            );
        }
    }
}
