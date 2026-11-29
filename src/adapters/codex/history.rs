use std::{collections::BTreeSet, sync::Arc};

use axum::http::request::Parts;

use crate::{
    body::has_json_unicode_escape,
    config::Provider,
    discovery::additional_tools_probe,
    error::{Error, Result},
    protocol::{item_type, role},
    responses_input::Request,
    router::RouterState,
};

pub(super) async fn prepare(
    state: &RouterState,
    provider: &Arc<Provider>,
    origin: Option<&Arc<Provider>>,
    parts: &Parts,
    bytes: &[u8],
    model: Option<&str>,
) -> Result<Option<Vec<u8>>> {
    let mut unsupported: BTreeSet<&str> = provider
        .drop_input_item_types
        .iter()
        .map(String::as_str)
        .collect();
    let capabilities = &provider.capabilities;
    if capabilities.reasoning_effort_updates == Some(false) {
        unsupported.insert(item_type::CONFIGURATION_UPDATE);
    }
    if capabilities.responses_lite == Some(false) {
        unsupported.insert(item_type::ADDITIONAL_TOOLS);
    }
    let check_lite =
        capabilities.responses_lite.is_none() && !unsupported.contains(item_type::ADDITIONAL_TOOLS);
    let mut candidates = unsupported
        .iter()
        .copied()
        .chain(check_lite.then_some(item_type::ADDITIONAL_TOOLS));
    if provider.drop_input_item_types.is_empty()
        && !has_json_unicode_escape(bytes)
        && !candidates.any(|kind| memchr::memmem::find(bytes, kind.as_bytes()).is_some())
    {
        return Ok(None);
    }

    let request: Request<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(input) = request.input()? else {
        return Ok(None);
    };
    // Standard requests carry current tools separately from replayed Lite declarations.
    if check_lite
        && request
            .tools
            .is_some_and(|tools| tools.get().starts_with('['))
        && input.contains(item_type::ADDITIONAL_TOOLS, role::DEVELOPER)
        && state
            .probe_response_item(provider, origin, parts, model, additional_tools_probe())
            .await
            == Some(false)
    {
        unsupported.insert(item_type::ADDITIONAL_TOOLS);
    }
    input.filter(bytes, &unsupported, |kind, content| {
        kind == Some(item_type::COMPACTION_TRIGGER)
            || (kind == Some(item_type::COMPACTION)
                && super::compaction::is_router_checkpoint(content))
    })
}
