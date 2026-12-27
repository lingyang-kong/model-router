use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::Method;
use axum::http::request::Parts;
use axum::response::Response;
use tokio::sync::RwLock;

use crate::body::{self, BufferedRequest};
use crate::catalog::CatalogState;
use crate::client::ClientKind;
use crate::config::RouteAction;
use crate::error::{Error, Result};
use crate::protocol::header;
use crate::provider::Provider;
use crate::{Config, codex, websocket};

pub(crate) struct RouterState {
    pub config: Config,
    pub catalog: RwLock<CatalogState>,
    pub codex: Arc<codex::PromptCache>,
    client: reqwest::Client,
    loopback_client: reqwest::Client,
}

impl RouterState {
    pub async fn resolve_provider(
        &self,
        model: Option<&str>,
        fallback: Option<&Arc<Provider>>,
    ) -> Result<Arc<Provider>> {
        if let Some(model) = model
            && let Some(provider) = self.catalog.read().await.local_routes.get(model)
        {
            return Ok(Arc::clone(provider));
        }
        if let Some(fallback) = fallback {
            return Ok(Arc::clone(fallback));
        }
        Err(match model {
            Some(model) => Error::unknown_model(model),
            None => Error::bad_request("A model is required for this route"),
        })
    }

    pub fn prepare_request(
        &self,
        provider: &Arc<Provider>,
        origin: Option<&Arc<Provider>>,
        parts: &Parts,
        body: reqwest::Body,
    ) -> Result<(&reqwest::Client, reqwest::Request)> {
        provider.validate_credential_scope(origin)?;
        let client = if provider.is_loopback {
            &self.loopback_client
        } else {
            &self.client
        };
        let request = client
            .request(parts.method.clone(), provider.upstream_url(&parts.uri)?)
            .headers(provider.request_headers(&parts.headers)?)
            .body(body)
            .build()
            .map_err(Error::bad_gateway)?;
        Ok((client, request))
    }
}

fn http_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_gzip()
        .no_deflate()
        .no_brotli()
        .no_zstd()
}

/// Loads local catalogs and builds an Axum router without binding a listener.
///
/// Serve it only to trusted clients. The router can use provider credentials
/// from the environment and does not authenticate callers.
pub fn router(config: Config) -> anyhow::Result<Router> {
    let catalog = CatalogState::load(&config)?;
    let client = http_client_builder().build()?;
    let state = RouterState {
        config,
        catalog: RwLock::new(catalog),
        codex: codex::PromptCache::new(client.clone()),
        client,
        loopback_client: http_client_builder().no_proxy().build()?,
    };
    Ok(Router::new()
        .fallback(handle_request)
        .with_state(Arc::new(state)))
}

async fn handle_request(
    State(state): State<Arc<RouterState>>,
    request: Request,
) -> Result<Response> {
    let client = ClientKind::from_headers(request.headers());
    let profile = state.config.clients.get(&client);
    let format = profile
        .and_then(|profile| profile.format)
        .unwrap_or_else(|| client.catalog_format());
    let action = &state
        .config
        .route(request.method(), request.uri(), request.headers())?
        .action;
    let selected = profile
        .and_then(|profile| profile.provider.as_ref())
        .map(|selection| selection.select(request.headers()))
        .transpose()?;
    let origin = selected
        .or_else(|| action.provider())
        .map(|name| state.config.provider(name))
        .transpose()?;
    if matches!(action, RouteAction::Forward { .. }) && origin.is_none() {
        return Err(Error::bad_request(
            "Forward routes require a provider in the route or selected client profile",
        ));
    }
    let upgrade = header::has_token(request.headers(), header::UPGRADE, "websocket");
    if client == ClientKind::Codex {
        let prompts = state.codex.for_request(request.headers(), request.uri());
        if !upgrade && matches!(action, RouteAction::Model { .. }) {
            return codex::forward(&state, request, origin, &prompts).await;
        }
    }
    let (provider, parts, body) = match action {
        RouteAction::Catalog {} if upgrade => {
            return Err(Error::bad_request("Catalog actions use HTTP requests"));
        }
        RouteAction::Catalog {} => {
            return state
                .catalog_response(request.into_parts().0, origin, format)
                .await;
        }
        RouteAction::Model {} if upgrade && client == ClientKind::Codex => {
            return codex::upgrade(&state, request, origin).await;
        }
        RouteAction::Model {} if upgrade => {
            return Err(Error::bad_request(
                "WebSocket model routes require a supported client",
            ));
        }
        RouteAction::Forward { provider } => {
            let provider = provider
                .as_deref()
                .map(|name| state.config.provider(name))
                .transpose()?
                .or(origin)
                .expect("forward route has a provider");
            if upgrade {
                return websocket::upgrade(
                    &state,
                    request,
                    provider,
                    origin,
                    websocket::Mode::Tunnel,
                    |mut downstream, mut upstream, _| async move {
                        let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
                    },
                )
                .await;
            }
            let (mut parts, body) = request.into_parts();
            let decompress = provider.capabilities.requires_uncompressed_requests();
            let body = if decompress && parts.headers.contains_key(header::CONTENT_ENCODING) {
                provider.validate_credential_scope(origin)?;
                BufferedRequest::collect(body, &parts.headers)
                    .await?
                    .into_forward_body(None, decompress, &mut parts.headers)
            } else {
                body::stream_body(body)
            };
            (Arc::clone(provider), parts, body)
        }
        RouteAction::Model { .. } => {
            let (mut parts, body) = request.into_parts();
            let buffered = BufferedRequest::collect(body, &parts.headers).await?;
            let (model, rewritten) = buffered.resolve_model(&state.config.model_overrides)?;
            let provider = state.resolve_provider(model.as_deref(), origin).await?;
            let path = parts.uri.path();
            let rewritten = if parts.method == Method::POST
                && (path.ends_with("/responses") || path.ends_with("/responses/compact"))
            {
                let bytes = rewritten.as_deref().unwrap_or_else(|| buffered.decoded());
                crate::responses_input::filter_configured(bytes, &provider.drop_input_item_types)?
                    .or(rewritten)
            } else {
                rewritten
            };
            let body = buffered.into_forward_body(
                rewritten,
                provider.capabilities.requires_uncompressed_requests(),
                &mut parts.headers,
            );
            (provider, parts, body)
        }
    };
    let (client, request) = state.prepare_request(&provider, origin, &parts, body)?;
    let response = client.execute(request).await.map_err(Error::bad_gateway)?;
    Ok(stream_response(response))
}

pub(crate) fn stream_response(response: reqwest::Response) -> Response {
    let mut response: axum::http::Response<reqwest::Body> = response.into();
    header::sanitize(response.headers_mut());
    response.map(Body::new)
}
