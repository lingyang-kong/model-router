use std::collections::BTreeSet;

use serde_json::value::RawValue;

use super::tools::{self, Object};
use crate::body;
use crate::capabilities::Capabilities;
use crate::config::Provider;
use crate::error::{Error, Result};
use crate::protocol::{field, item_type};
use crate::responses_input::Input;

// Codex pins the original request effort and records changes in history.
// https://github.com/openai/codex/blob/main/codex-rs/core/src/session/reasoning_effort.rs
fn latest_effort<'json>(input: &Input<'json>) -> Option<&'json RawValue> {
    let updates = input.items_of_type(item_type::CONFIGURATION_UPDATE).rev();
    for raw in updates {
        let Ok(item) = serde_json::from_str::<Object<'_>>(raw.get()) else {
            continue;
        };
        let Some(reasoning_raw) = item.get(field::REASONING) else {
            continue;
        };
        let Ok(reasoning) = serde_json::from_str::<Object<'_>>(reasoning_raw.get()) else {
            continue;
        };
        let Some(effort) = reasoning.get(field::EFFORT) else {
            continue;
        };
        let Some(text) = tools::text(effort) else {
            continue;
        };
        if !text.is_empty() {
            return Some(effort);
        }
    }
    None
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
        && !body::has_json_unicode_escape(bytes)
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
        let mut reasoning =
            tools::object(request.get(field::REASONING).copied())?.unwrap_or_default();
        reasoning.insert(field::EFFORT.into(), effort);
        let reasoning = tools::encode(&reasoning)?;
        let input = tools::encode(&kept)?;
        request.insert(field::REASONING.into(), &reasoning);
        request.insert(field::INPUT.into(), &input);
        return serde_json::to_vec(&request)
            .map(Some)
            .map_err(Error::bad_request);
    }
    input.replace(bytes, &kept).map(Some)
}
