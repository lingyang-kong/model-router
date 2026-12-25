use std::collections::BTreeSet;

use crate::{
    body::has_json_unicode_escape,
    capabilities::Capabilities,
    config::Provider,
    error::{Error, Result},
    protocol::item_type,
    responses_input::Request,
};

pub(super) fn prepare(
    provider: &Provider,
    bytes: &[u8],
    capabilities: &Capabilities,
) -> Result<Option<Vec<u8>>> {
    let mut unsupported: BTreeSet<&str> = provider
        .drop_input_item_types
        .iter()
        .map(String::as_str)
        .collect();
    if capabilities.reasoning_effort_updates == Some(false) {
        unsupported.insert(item_type::CONFIGURATION_UPDATE);
    }
    if capabilities.image_generation == Some(false) {
        unsupported.insert(item_type::IMAGE_GENERATION_CALL);
    }
    if capabilities.web_search == Some(false) {
        unsupported.insert(item_type::WEB_SEARCH_CALL);
    }
    if capabilities.tool_search == Some(false) {
        unsupported.extend([item_type::TOOL_SEARCH_CALL, item_type::TOOL_SEARCH_OUTPUT]);
    }
    let mut candidates = unsupported.iter().copied();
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
    input.filter(bytes, &unsupported, |kind, content| {
        kind == Some(item_type::COMPACTION_TRIGGER)
            || (kind == Some(item_type::COMPACTION)
                && super::compaction::is_router_checkpoint(content))
    })
}
