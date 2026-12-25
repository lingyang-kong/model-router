use std::{borrow::Cow, collections::BTreeMap};

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::lite;
use crate::{
    body::has_json_unicode_escape,
    capabilities::Capabilities,
    error::{Error, Result},
    protocol::{field, item_type, role, value},
};

pub(super) type Object<'a> = BTreeMap<String, &'a RawValue>;

#[derive(Deserialize)]
pub(super) struct ToolKind<'a> {
    #[serde(rename = "type", borrow)]
    pub kind: Option<Cow<'a, str>>,
    #[serde(borrow)]
    pub name: Option<Cow<'a, str>>,
}

impl<'a> ToolKind<'a> {
    pub(super) fn parse(raw: &'a RawValue) -> Option<Self> {
        serde_json::from_str(raw.get()).ok()
    }
}

fn kind(raw: &RawValue) -> Option<Cow<'_, str>> {
    ToolKind::parse(raw)?.kind
}

pub(super) fn text(raw: &RawValue) -> Option<String> {
    serde_json::from_str(raw.get()).ok()
}

pub(super) fn array(raw: Option<&RawValue>) -> Result<Option<Vec<&RawValue>>> {
    raw.filter(|raw| raw.get().starts_with('['))
        .map(|raw| serde_json::from_str(raw.get()).map_err(Error::bad_request))
        .transpose()
}

pub(super) fn encode(value: &impl Serialize) -> Result<Box<RawValue>> {
    serde_json::value::to_raw_value(value).map_err(Error::bad_request)
}

pub(super) fn prepare(
    bytes: &[u8],
    capabilities: &Capabilities,
    http_lite: bool,
) -> Result<Option<Vec<u8>>> {
    let classic = capabilities.responses_lite == Some(false);
    let web_search_disabled = capabilities.web_search == Some(false);
    let tool_search_disabled = capabilities.tool_search == Some(false);
    let image_generation_disabled = capabilities.image_generation == Some(false);
    let candidates = [
        (classic, item_type::ADDITIONAL_TOOLS),
        (classic, lite::WS_MARKER),
        (web_search_disabled, item_type::WEB_SEARCH),
        (tool_search_disabled, item_type::TOOL_SEARCH),
        (image_generation_disabled, item_type::IMAGE_GENERATION),
    ];
    if !(classic && http_lite)
        && (!candidates.iter().any(|(enabled, _)| *enabled)
            || (!candidates.into_iter().any(|(enabled, kind)| {
                enabled && memchr::memmem::find(bytes, kind.as_bytes()).is_some()
            }) && !has_json_unicode_escape(bytes)))
    {
        return Ok(None);
    }
    let remove_tool = |tool: &RawValue| match kind(tool).as_deref() {
        Some(item_type::WEB_SEARCH | item_type::WEB_SEARCH_PREVIEW) => web_search_disabled,
        Some(item_type::TOOL_SEARCH) => tool_search_disabled,
        Some(item_type::IMAGE_GENERATION) => image_generation_disabled,
        _ => false,
    };
    let mut request: Object<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let original_tools = request.get(field::TOOLS).copied();
    let promote = classic && lite::missing_tools(original_tools);
    let (input, catalog) = adapt_input(
        request.get(field::INPUT).copied(),
        classic,
        promote,
        &remove_tool,
    )?;
    let tools = match catalog {
        Some(catalog) => Some(encode(&catalog)?),
        None => filter(original_tools, &remove_tool)?
            .map(|tools| encode(&tools))
            .transpose()?,
    };
    if let Some(tools) = &tools {
        request.insert(field::TOOLS.into(), tools);
    }
    if let Some(input) = &input {
        request.insert(field::INPUT.into(), input);
    }

    let metadata = if classic {
        lite::metadata(request.get(field::CLIENT_METADATA).copied())?
    } else {
        None
    };
    let marked_lite = http_lite || metadata.as_ref().is_some_and(lite::ws_enabled);
    let metadata = metadata
        .and_then(|mut metadata| metadata.remove(lite::WS_MARKER).map(|_| metadata))
        .map(|metadata| encode(&metadata))
        .transpose()?;
    if let Some(metadata) = &metadata {
        request.insert(field::CLIENT_METADATA.into(), metadata);
    }
    let reasoning = if classic && marked_lite {
        lite::classic_reasoning(request.get(field::REASONING).copied())?
    } else {
        None
    };
    if let Some(reasoning) = &reasoning {
        request.insert(field::REASONING.into(), reasoning);
    }

    let choice = request
        .get(field::TOOL_CHOICE)
        .filter(|choice| remove_tool(choice))
        .map(|_| encode(&value::AUTO))
        .transpose()?;
    if let Some(choice) = &choice {
        request.insert(field::TOOL_CHOICE.into(), choice);
    }
    if tools.is_none()
        && input.is_none()
        && choice.is_none()
        && metadata.is_none()
        && reasoning.is_none()
    {
        return Ok(None);
    }
    serde_json::to_vec(&request)
        .map(Some)
        .map_err(Error::bad_request)
}

fn filter<'a>(
    raw: Option<&'a RawValue>,
    remove_tool: &impl Fn(&RawValue) -> bool,
) -> Result<Option<Vec<&'a RawValue>>> {
    let Some(mut tools) = array(raw)? else {
        return Ok(None);
    };
    let original_len = tools.len();
    tools.retain(|tool| !remove_tool(tool));
    Ok((tools.len() != original_len).then_some(tools))
}

type AdaptedInput<'a> = (Option<Box<RawValue>>, Option<Vec<Cow<'a, RawValue>>>);

fn adapt_input<'a>(
    input: Option<&'a RawValue>,
    classic: bool,
    promote: bool,
    remove_tool: &impl Fn(&RawValue) -> bool,
) -> Result<AdaptedInput<'a>> {
    let Some(items) = array(input)? else {
        return Ok((None, None));
    };
    let current_prefix = promote && items.first().is_some_and(|raw| lite::current_prefix(raw));
    let mut catalog = lite::Catalog::default();
    let mut changed = false;
    let mut updated = Vec::with_capacity(items.len());
    for (index, raw) in items.into_iter().enumerate() {
        match kind(raw).as_deref() {
            Some(item_type::ADDITIONAL_TOOLS) => {}
            Some(item_type::MESSAGE) if promote && !current_prefix => {
                catalog.apply_removals(raw);
                updated.push(Cow::Borrowed(raw));
                continue;
            }
            _ => {
                updated.push(Cow::Borrowed(raw));
                continue;
            }
        }
        let item: Object<'a> = serde_json::from_str(raw.get()).map_err(Error::bad_request)?;
        let raw_tools = item.get(field::TOOLS).copied();
        if classic {
            changed = true;
            if promote
                && (!current_prefix || index == 0)
                && item
                    .get(field::ROLE)
                    .is_none_or(|raw| text(raw).as_deref() == Some(role::DEVELOPER))
                && let Some(tools) = array(raw_tools)?
            {
                for tool in tools.into_iter().filter(|tool| !remove_tool(tool)) {
                    catalog.declare(tool)?;
                }
            }
            continue;
        }
        let Some(tools) = filter(raw_tools, remove_tool)? else {
            updated.push(Cow::Borrowed(raw));
            continue;
        };
        changed = true;
        if !tools.is_empty() {
            let tools = encode(&tools)?;
            let mut filtered_item: Object<'_> = item;
            filtered_item.insert(field::TOOLS.into(), &tools);
            updated.push(Cow::Owned(encode(&filtered_item)?));
        }
    }
    let catalog = catalog.finish()?;
    let input = changed.then(|| encode(&updated)).transpose()?;
    Ok((input, (!catalog.is_empty()).then_some(catalog)))
}
