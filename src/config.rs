use std::collections::BTreeMap;
use std::env;
use std::path::Path;
use std::sync::{Arc, LazyLock};

use anyhow::{Context, bail};
use axum::http::{HeaderMap, HeaderName, Method, Uri};
use garde::Validate;
use regex::Regex;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use crate::catalog::CatalogState;
use crate::client::{ClientKind, ClientProfile};
use crate::error::{Error, Result};
use crate::model_overrides::ModelOverrides;
use crate::provider::Provider;

const CONFIG_PATH_ENV: &str = "MODEL_ROUTER_CONFIG";
const CONFIG_TOML_ENV: &str = "MODEL_ROUTER_CONFIG_TOML";
const MIN_PROVIDERS: usize = 1;
static ROUTE_PATH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("^/").expect("valid route path pattern"));

#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Deserialize, Validate)]
#[serde(deny_unknown_fields)]
#[garde(allow_unvalidated)]
struct ConfigDocument {
    /// First matching rule wins.
    #[garde(length(min = 1), dive)]
    routes: Vec<Route>,
    #[serde(default)]
    clients: BTreeMap<ClientKind, ClientProfile>,
    #[garde(length(min = MIN_PROVIDERS), dive)]
    #[cfg_attr(test, schemars(extend(
        "minProperties" = MIN_PROVIDERS,
        "propertyNames" = {"pattern": crate::provider::PROVIDER_NAME.as_str()}
    )))]
    providers: BTreeMap<String, Provider>,
    #[serde(default)]
    model_overrides: ModelOverrides,
}

#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Deserialize, Validate)]
#[garde(allow_unvalidated)]
pub(crate) struct Route {
    #[serde(default, deserialize_with = "deserialize_method")]
    #[cfg_attr(test, schemars(with = "Option<String>"))]
    method: Option<Method>,
    #[garde(pattern(ROUTE_PATH))]
    path: Option<String>,
    #[garde(pattern(ROUTE_PATH))]
    path_prefix: Option<String>,
    #[serde(default, deserialize_with = "deserialize_headers")]
    #[cfg_attr(test, schemars(with = "BTreeMap<String, String>"))]
    headers: Vec<(HeaderName, String)>,
    #[serde(default)]
    query: BTreeMap<String, String>,
    #[serde(flatten)]
    pub action: RouteAction,
}

#[cfg_attr(test, derive(schemars::JsonSchema))]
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

pub(crate) fn deserialize_headers<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<(HeaderName, String)>, D::Error> {
    BTreeMap::<String, String>::deserialize(deserializer)?
        .into_iter()
        .map(|(name, value)| Ok((HeaderName::try_from(name).map_err(D::Error::custom)?, value)))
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

/// Provider, client and routing rules for a single router.
///
/// Parsing validates the rules. [`Config::check_config`] and [`crate::router()`]
/// also load the local catalogs needed by those rules.
pub struct Config {
    pub(crate) routes: Vec<Route>,
    pub(crate) clients: BTreeMap<ClientKind, ClientProfile>,
    pub(crate) providers: BTreeMap<String, Arc<Provider>>,
    pub(crate) model_overrides: ModelOverrides,
}

impl Config {
    /// Validates local catalogs and reports the final model rewrites.
    pub fn check_config(self) -> anyhow::Result<BTreeMap<String, String>> {
        CatalogState::load(&self)?;
        Ok(self.model_overrides.into_rewrites())
    }

    /// Reads the file named by `MODEL_ROUTER_CONFIG`, falling back to inline
    /// `MODEL_ROUTER_CONFIG_TOML` only when the file variable is unset.
    /// Relative catalog paths use the file's directory or the current directory for inline TOML.
    pub fn from_env() -> anyhow::Result<Self> {
        let (text, root) = match env::var_os(CONFIG_PATH_ENV) {
            Some(path) => {
                let path = env::current_dir()?.join(path);
                let text =
                    std::fs::read_to_string(&path).context("Cannot read MODEL_ROUTER_CONFIG")?;
                let root = path
                    .parent()
                    .context("Configuration file has no parent directory")?;
                (text, root.to_owned())
            }
            None => (
                env::var(CONFIG_TOML_ENV)
                    .context("Set MODEL_ROUTER_CONFIG or MODEL_ROUTER_CONFIG_TOML")?,
                env::current_dir()?,
            ),
        };
        Self::from_toml(&text, &root)
    }

    /// Parses TOML using `root` as the base for relative catalog paths.
    /// Paths beginning with `~/` use the `HOME` environment variable.
    pub fn from_toml(text: &str, root: &Path) -> anyhow::Result<Self> {
        let document: ConfigDocument =
            toml::from_str(text).context("Invalid router configuration")?;
        document.validate()?;
        let ConfigDocument {
            routes,
            clients,
            mut providers,
            model_overrides,
        } = document;
        for (name, provider) in &mut providers {
            provider.resolve(name, root)?;
        }
        for (name, provider) in &providers {
            for settings in std::iter::once(&provider.defaults).chain(provider.models.values()) {
                if let Some(reference) = &settings.extends
                    && providers
                        .get(&reference.provider)
                        .is_none_or(|donor| donor.catalog.is_none())
                {
                    bail!(
                        "Provider {name:?} extends a model from {:?}, which must be a configured provider with a catalog",
                        reference.provider
                    );
                }
            }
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
        }
        Ok(Self {
            routes,
            clients,
            providers: providers
                .into_iter()
                .map(|(name, provider)| (name, Arc::new(provider)))
                .collect(),
            model_overrides,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::CatalogFormat;

    fn provider_config(settings: &str) -> String {
        format!(
            r#"
            [providers.api]
            base_url = "http://localhost:30000"
            auth = "none"
            {settings}
            [[routes]]
            action = "model"
            "#
        )
    }

    fn config_with_provider_settings(settings: &str) -> anyhow::Result<Config> {
        let text = provider_config(settings);
        let config = Config::from_toml(&text, Path::new("."));
        if config.is_ok() {
            assert!(schema::accepts(&text), "{settings}");
        }
        config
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
    fn catalog_shorthand_and_qualified_model_ids() {
        let config = config_with_provider_settings(
            r#"
            catalog = "openai"
            models.local.extends = "api/tencent/Hy4.1-flash-INT4"
        "#,
        )
        .unwrap();
        let provider = &config.providers["api"];
        let source = provider.catalog.as_ref().unwrap();
        assert_eq!(source.path(), Some("/models"));
        assert_eq!(source.format(), CatalogFormat::Openai);
        let donor = provider.models["local"].extends.as_ref().unwrap();
        assert_eq!(donor.provider, "api");
        assert_eq!(donor.model, "tencent/Hy4.1-flash-INT4");
    }

    #[test]
    fn rejects_invalid_inheritance_and_removed_capability_scope() {
        for setting in [
            "defaults.extends='missing/model'",
            "models.local.extends='api/model'",
        ] {
            assert!(config_with_provider_settings(setting).is_err(), "{setting}");
        }
        for setting in [
            "env_http_headers.'bad header' = 'KEY'",
            "http_headers.'bad header' = 'value'",
            "catalog='openai'\nmodels.local.extends='api/'",
            "catalog='openai'\nmodels.local.extends='api'",
            "defaults.capabilities.tool_search=false",
            "models.''.name='empty'",
        ] {
            assert!(!schema::accepts(&provider_config(setting)), "{setting}");
            assert!(config_with_provider_settings(setting).is_err(), "{setting}");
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
                assert!(!schema::accepts(&provider_config(&settings)), "{settings}");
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
    fn model_overrides_reject_cycles_and_invalid_ids() {
        let base = provider_config("");
        for (mappings, valid) in [
            ("a = 'b'", true),
            ("a = ''", true),
            ("a = 'b'\nb = 'c'", true),
            ("", true),
            (r#""\uFEFF" = "id""#, true),
            (r#"alias = "\uFEFF""#, true),
            ("'' = 'b'", false),
            ("' ' = 'id'", false),
            ("a = ' '", false),
            ("a = 'b;model=c'", false),
            (r#"a = "b\nc""#, false),
        ] {
            let text = format!("{base}\n[model_overrides]\n{mappings}");
            assert_eq!(schema::accepts(&text), valid, "{mappings}");
            assert_eq!(
                Config::from_toml(&text, Path::new(".")).is_ok(),
                valid,
                "{mappings}"
            );
        }
        for mappings in ["a = 'a'", "a = 'b'\nb = 'a'"] {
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
}

#[cfg(test)]
mod schema;
