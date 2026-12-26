use std::collections::BTreeSet;

use serde_json::value::RawValue;

use super::tools::{Object, encode, object, text};
use crate::{
    body::has_json_unicode_escape,
    capabilities::Capabilities,
    config::Provider,
    error::{Error, Result},
    protocol::{field, item_type},
    responses_input::Input,
};

// Codex pins the original request effort and records changes in history.
// https://github.com/openai/codex/blob/main/codex-rs/core/src/session/reasoning_effort.rs
fn latest_effort<'a>(input: &Input<'a>) -> Option<&'a RawValue> {
    input
        .items_of_type(item_type::CONFIGURATION_UPDATE)
        .rev()
        .find_map(|raw| {
            let item: Object<'_> = serde_json::from_str(raw.get()).ok()?;
            let reasoning: Object<'_> =
                serde_json::from_str(item.get(field::REASONING)?.get()).ok()?;
            let effort = *reasoning.get(field::EFFORT)?;
            (!text(effort)?.is_empty()).then_some(effort)
        })
}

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
    let translate_effort = capabilities.reasoning_effort_updates == Some(false);
    if translate_effort {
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

    let mut request: Object<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(input) = Input::parse(request.get(field::INPUT).copied())? else {
        return Ok(None);
    };
    let Some(kept) = input.filter(&unsupported, |kind, content| {
        kind == Some(item_type::COMPACTION_TRIGGER)
            || (kind == Some(item_type::COMPACTION)
                && super::compaction::checkpoint(content).is_some())
    }) else {
        return Ok(None);
    };

    if translate_effort && let Some(effort) = latest_effort(&input) {
        let mut reasoning = object(request.get(field::REASONING).copied())?.unwrap_or_default();
        reasoning.insert(field::EFFORT.into(), effort);
        let reasoning = encode(&reasoning)?;
        let input = encode(&kept)?;
        request.insert(field::REASONING.into(), &reasoning);
        request.insert(field::INPUT.into(), &input);
        return serde_json::to_vec(&request)
            .map(Some)
            .map_err(Error::bad_request);
    }
    input.replace(bytes, &kept).map(Some)
}
