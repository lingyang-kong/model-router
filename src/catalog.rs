use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::stream::FuturesOrdered;
use futures_util::{StreamExt, TryStreamExt};
use indexmap::IndexMap;
use serde_json::{Map, Value};
use tokio_util::io::StreamReader;

mod codex;
mod format;
pub(crate) use format::CatalogFormat;

use crate::config::RouteAction;
use crate::error::{Error, Result};
use crate::protocol::{field, header};
use crate::provider::{CatalogSource, Provider};
use crate::router::{self, RouterState};
use crate::{Config, compression};

const CATALOG_TIMEOUT: Duration = Duration::from_secs(3);
const VARY_HEADERS: [&str; 3] = ["Accept-Encoding", "Originator", "Anthropic-Version"];

struct FileModel {
    provider: Arc<Provider>,
    metadata: Value,
}

fn validate_owner(
    id: &str,
    previous: Option<&Arc<Provider>>,
    provider: &Arc<Provider>,
) -> Result<()> {
    if previous.is_some_and(|owner| !Arc::ptr_eq(owner, provider)) {
        return Err(Error::service_unavailable(format!(
            "Model belongs to multiple providers: {id}"
        )));
    }
    Ok(())
}

pub(crate) struct CatalogState {
    file_models: IndexMap<String, FileModel>,
    pub local_routes: IndexMap<String, Arc<Provider>>,
}

impl CatalogState {
    pub(crate) fn load(config: &Config) -> anyhow::Result<Self> {
        let file_models = if config
            .routes
            .iter()
            .any(|route| !matches!(route.action, RouteAction::Forward { .. }))
        {
            load_manual_models(config)?
        } else {
            IndexMap::new()
        };
        let mut local_routes = IndexMap::new();
        let configured = config
            .providers
            .values()
            .filter(|provider| !provider.uses_incoming_credentials())
            .flat_map(|provider| provider.models.keys().map(move |id| (id, provider)));
        let files = file_models
            .iter()
            .filter(|(_, entry)| !entry.provider.uses_incoming_credentials())
            .map(|(id, entry)| (id, &entry.provider));
        for (id, provider) in configured.chain(files) {
            validate_owner(id, local_routes.get(id), provider)?;
            local_routes.insert(id.clone(), Arc::clone(provider));
        }
        Ok(Self {
            file_models,
            local_routes,
        })
    }
}

/// Object fields combine recursively; arrays and scalar values replace the old value.
pub(crate) fn overlay(target: &mut Value, fields: Cow<'_, Map<String, Value>>) {
    let mut merge = |key: &str, value: Cow<'_, Value>| match (target.get_mut(key), value) {
        (Some(existing @ Value::Object(_)), Cow::Borrowed(Value::Object(fields))) => {
            overlay(existing, Cow::Borrowed(fields));
        }
        (Some(existing @ Value::Object(_)), Cow::Owned(Value::Object(fields))) => {
            overlay(existing, Cow::Owned(fields));
        }
        (_, value) => target[key] = value.into_owned(),
    };
    match fields {
        Cow::Borrowed(fields) => {
            for (key, value) in fields {
                merge(key, Cow::Borrowed(value));
            }
        }
        Cow::Owned(fields) => {
            for (key, value) in fields {
                merge(&key, Cow::Owned(value));
            }
        }
    }
}

fn resolve_metadata(provider: &Provider, model: &Value, format: CatalogFormat) -> Result<Value> {
    let id = format.model_id(model)?;
    let mut resolved = Value::Object(format.settings(&provider.defaults.metadata));
    let native = model.as_object().expect("model ID requires an object");
    overlay(&mut resolved, Cow::Borrowed(native));
    if !native.contains_key(field::DISPLAY_NAME)
        && let Some(name) = native.get(field::NAME).filter(|name| name.is_string())
    {
        resolved[field::DISPLAY_NAME] = name.clone();
    }
    if let Some(overrides) = provider.models.get(id) {
        overlay(
            &mut resolved,
            Cow::Owned(format.settings(&overrides.metadata)),
        );
    }
    if format.model_id(&resolved)? != id {
        return Err(Error::bad_gateway(
            "Model overrides cannot change the source model ID",
        ));
    }
    if format == CatalogFormat::Codex {
        // Native Codex rows may also be used as inheritance donors.
        codex::apply_configured_tool_mode(&mut resolved, provider, id, format);
    }
    Ok(resolved)
}

fn load_manual_models(config: &Config) -> anyhow::Result<IndexMap<String, FileModel>> {
    let mut registry = IndexMap::<String, FileModel>::new();
    for provider in config.providers.values() {
        let Some(settings) = &provider.catalog else {
            continue;
        };
        let Some(file) = &settings.file else { continue };
        let bytes = std::fs::read(file).map_err(Error::bad_gateway)?;
        let mut document: Value = serde_json::from_slice(&bytes).map_err(Error::bad_gateway)?;
        validate_complete_catalog(&document)?;
        for model in settings.format.models(&mut document)? {
            let metadata = resolve_metadata(provider, model, settings.format)?;
            let id = settings.format.model_id(&metadata)?.to_owned();
            validate_owner(
                &id,
                registry.get(&id).map(|entry| &entry.provider),
                provider,
            )?;
            registry.insert(
                id,
                FileModel {
                    provider: Arc::clone(provider),
                    metadata,
                },
            );
        }
    }
    Ok(registry)
}

struct CatalogSnapshot<'config> {
    name: &'config str,
    provider: &'config Arc<Provider>,
    format: CatalogFormat,
    models: Vec<Value>,
}

enum CatalogReply {
    Catalog { document: Value, headers: HeaderMap },
    Rejected(Response),
}

impl RouterState {
    async fn fetch_catalog(
        &self,
        provider: &Arc<Provider>,
        source: &CatalogSource,
        origin: Option<&Arc<Provider>>,
        incoming: Option<&Parts>,
    ) -> Result<CatalogReply> {
        let format = source.format;
        if source.file.is_some() {
            let mut document = format.empty_catalog();
            format.models(&mut document)?.extend(
                self.catalog
                    .read()
                    .await
                    .file_models
                    .values()
                    .filter(|entry| Arc::ptr_eq(&entry.provider, provider))
                    .map(|entry| entry.metadata.clone()),
            );
            return Ok(CatalogReply::Catalog {
                document,
                headers: HeaderMap::new(),
            });
        }

        let path = source.path.as_deref().expect("remote catalog path");
        let uri = match incoming.and_then(|parts| parts.uri.query()) {
            Some(query) => format!("{path}?{query}"),
            None => path.to_owned(),
        };
        let (mut parts, ()) = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .body(())
            .map_err(Error::bad_request)?
            .into_parts();
        if let Some(incoming) = incoming {
            parts.headers = incoming.headers.clone();
        }
        header::remove_body_headers(&mut parts.headers);
        parts.headers.remove(header::CONTENT_TYPE);
        parts.headers.remove(header::IF_NONE_MATCH);
        parts.headers.remove(header::IF_MODIFIED_SINCE);
        let (client, mut request) = match self.prepare_request(
            provider,
            incoming.and(origin),
            &parts,
            reqwest::Body::default(),
        ) {
            Ok(prepared) => prepared,
            Err(error) => return Ok(CatalogReply::Rejected(error.into_response())),
        };
        // Bound catalog transport through the final body byte without limiting inference.
        *request.timeout_mut() = Some(CATALOG_TIMEOUT);
        let response = match client.execute(request).await {
            Ok(response) => response,
            Err(error) => {
                return Ok(CatalogReply::Rejected(
                    Error::bad_gateway(error).into_response(),
                ));
            }
        };
        if response.status() != StatusCode::OK {
            // Preserve the rejection even if other sources outlast this request's deadline.
            let (parts, body) = router::stream_response(response).into_parts();
            let body = match http_body_util::BodyExt::collect(body).await {
                Ok(body) => Body::new(body),
                Err(error) => {
                    return Ok(CatalogReply::Rejected(
                        Error::bad_gateway(error).into_response(),
                    ));
                }
            };
            return Ok(CatalogReply::Rejected(Response::from_parts(parts, body)));
        }
        let (parts, body) = router::stream_response(response).into_parts();
        let reader = StreamReader::new(
            body.into_data_stream()
                .map_err(|error| io::Error::new(io::ErrorKind::ConnectionAborted, error)),
        );
        let bytes = match compression::decode_body(reader, &parts.headers).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => {
                return Ok(CatalogReply::Rejected(
                    Error::bad_gateway(error).into_response(),
                ));
            }
            Err(error) => return Err(Error::bad_gateway(error)),
        };
        let mut document = serde_json::from_slice(&bytes).map_err(Error::bad_gateway)?;
        validate_complete_catalog(&document)?;
        for model in format.models(&mut document)? {
            *model = resolve_metadata(provider, model, format)?;
        }
        Ok(CatalogReply::Catalog {
            document,
            headers: parts.headers,
        })
    }

    async fn merge_catalogs(
        &self,
        snapshots: &[CatalogSnapshot<'_>],
        unavailable: &HashSet<&str>,
        output: CatalogFormat,
    ) -> Result<Vec<Value>> {
        let mut donors = HashMap::new();
        let mut staged = IndexMap::<&str, (&CatalogSnapshot<'_>, &Value)>::new();
        let catalog = self.catalog.read().await;
        for source in snapshots {
            let provider = source.provider;
            let passthrough = provider.uses_incoming_credentials();
            for metadata in &source.models {
                let id = source.format.model_id(metadata)?;
                donors.insert((source.name, id), (metadata, source.format));
                let owner = catalog.local_routes.get(id);
                if passthrough && owner.is_some() {
                    continue;
                }
                validate_owner(id, owner, provider)?;
                if let Some((previous, _)) = staged.get(id) {
                    match (previous.provider.uses_incoming_credentials(), passthrough) {
                        (false, true) => continue,
                        (true, false) => {}
                        _ => validate_owner(id, Some(previous.provider), provider)?,
                    }
                }
                staged.insert(id, (source, metadata));
            }
        }
        drop(catalog);

        let mut models = Vec::with_capacity(staged.len());
        for (&id, &(source, metadata)) in &staged {
            if self.config.model_overrides.hides(id) {
                continue;
            }
            let provider = source.provider;
            let reference = provider
                .models
                .get(id)
                .and_then(|settings| settings.extends.as_ref())
                .or(provider.defaults.extends.as_ref());
            let base = match reference {
                None => None,
                Some(reference) if unavailable.contains(reference.provider.as_str()) => {
                    if output == CatalogFormat::Codex {
                        continue;
                    }
                    None
                }
                Some(reference) => {
                    let key = (reference.provider.as_str(), reference.model.as_str());
                    let Some(&donor) = donors.get(&key) else {
                        self.config.provider(&reference.provider)?;
                        return Err(Error::bad_gateway(format!(
                            "Catalog reference not found: provider {:?}, model {:?}",
                            reference.provider, reference.model
                        )));
                    };
                    Some(donor)
                }
            };
            let Some(mut row) = output.project(
                metadata,
                source.name,
                source.format,
                base,
                provider.capabilities_for(Some(id)),
            )?
            else {
                continue;
            };
            if output == CatalogFormat::Codex {
                if source.format != output {
                    codex::apply_configured_tool_mode(&mut row, provider, id, source.format);
                }
                crate::codex::instructions::adapt_tool_instructions(&mut row);
            }
            models.push(row);
        }

        let claims = staged
            .iter()
            .map(|(&id, (source, _))| (id, source.provider))
            .filter(|(_, provider)| !provider.uses_incoming_credentials());
        let mut catalog = self.catalog.write().await;
        for (id, provider) in claims.clone() {
            validate_owner(id, catalog.local_routes.get(id), provider)?;
        }
        catalog
            .local_routes
            .extend(claims.map(|(id, provider)| (id.to_owned(), Arc::clone(provider))));
        Ok(models)
    }

    pub(crate) async fn catalog_response(
        &self,
        parts: Parts,
        origin: Option<&Arc<Provider>>,
        output: CatalogFormat,
    ) -> Result<Response> {
        let gzip = compression::accepts_gzip(&parts.headers)?;
        let mut unavailable = HashSet::new();
        let mut requests = FuturesOrdered::new();
        for (name, provider) in &self.config.providers {
            let Some(source) = &provider.catalog else {
                continue;
            };
            let selected = origin.is_some_and(|origin| Arc::ptr_eq(provider, origin));
            if source.path.is_some() && provider.uses_incoming_credentials() && !selected {
                unavailable.insert(name.as_str());
                continue;
            }
            let incoming = selected.then_some(&parts);
            requests.push_back(async move {
                let reply = self.fetch_catalog(provider, source, origin, incoming).await;
                (name.as_str(), provider, source, selected, reply)
            });
        }
        let mut snapshots = Vec::new();
        let mut envelope = None;
        let mut rejection = None;
        while let Some((name, provider, source, selected, reply)) = requests.next().await {
            match reply? {
                CatalogReply::Catalog {
                    mut document,
                    headers,
                } => {
                    let format = source.format;
                    snapshots.push(CatalogSnapshot {
                        name,
                        provider,
                        format,
                        models: std::mem::take(format.models(&mut document)?),
                    });
                    if envelope.is_none() && format == output && source.path.is_some() {
                        envelope = Some((document, headers));
                    }
                }
                CatalogReply::Rejected(response) => {
                    unavailable.insert(name);
                    if rejection.is_none() || selected {
                        rejection = Some(response);
                    }
                }
            }
        }
        if snapshots.is_empty() {
            return rejection.ok_or_else(|| {
                Error::bad_gateway("No catalog is available for the selected provider")
            });
        }
        let models = self
            .merge_catalogs(&snapshots, &unavailable, output)
            .await?;
        let (mut document, mut headers) =
            envelope.unwrap_or_else(|| (output.empty_catalog(), HeaderMap::new()));
        if output == CatalogFormat::Anthropic {
            document[field::FIRST_ID] = models
                .first()
                .map_or(Value::Null, |model| model[field::ID].clone());
            document[field::LAST_ID] = models
                .last()
                .map_or(Value::Null, |model| model[field::ID].clone());
            document[field::HAS_MORE] = Value::Bool(false);
        }
        *output.models(&mut document)? = models;
        header::remove_body_headers(&mut headers);
        for name in [header::CONTENT_LENGTH, header::ETAG, header::LAST_MODIFIED] {
            headers.remove(name);
        }
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(header::APPLICATION_JSON),
        );
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
        if gzip {
            headers.insert(
                header::CONTENT_ENCODING,
                HeaderValue::from_static(compression::GZIP),
            );
        }
        for name in VARY_HEADERS {
            if !header::has_token(&headers, header::VARY, name)
                && !header::has_token(&headers, header::VARY, "*")
            {
                headers.append(header::VARY, HeaderValue::from_static(name));
            }
        }
        let bytes = serde_json::to_vec(&document).map_err(Error::bad_gateway)?;
        let mut response = Response::new(compression::encode_body(bytes, gzip));
        *response.headers_mut() = headers;
        Ok(response)
    }
}

fn validate_complete_catalog(document: &Value) -> Result<()> {
    if document.get(field::HAS_MORE).and_then(Value::as_bool) == Some(true) {
        return Err(Error::bad_gateway(
            "Catalog sources must return a complete list; pagination is not supported",
        ));
    }
    Ok(())
}
