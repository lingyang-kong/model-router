use std::borrow::Cow;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::lite;
use crate::capabilities::Capabilities;
use crate::error::{Error, Result};
use crate::protocol::{field, item_type, value};

pub(super) type Object<'json> = BTreeMap<String, &'json RawValue>;

#[derive(Deserialize)]
pub(super) struct ToolKind<'json> {
    #[serde(rename = "type", borrow)]
    pub kind: Option<Cow<'json, str>>,
    #[serde(borrow)]
    pub name: Option<Cow<'json, str>>,
}

impl<'json> ToolKind<'json> {
    pub(super) fn parse(raw: &'json RawValue) -> Option<Self> {
        serde_json::from_str(raw.get()).ok()
    }
}

fn kind(raw: &RawValue) -> Option<Cow<'_, str>> {
    ToolKind::parse(raw)?.kind
}

pub(super) fn text(raw: &RawValue) -> Option<String> {
    serde_json::from_str(raw.get()).ok()
}

pub(super) fn object(raw: Option<&RawValue>) -> Result<Option<Object<'_>>> {
    raw.filter(|raw| raw.get().starts_with('{'))
        .map(|raw| serde_json::from_str(raw.get()).map_err(Error::bad_request))
        .transpose()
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
    let candidates = [
        (classic, item_type::ADDITIONAL_TOOLS),
        (classic, lite::WS_MARKER),
        (web_search_disabled, item_type::WEB_SEARCH),
        (tool_search_disabled, item_type::TOOL_SEARCH),
    ];
    if !(classic && http_lite)
        && !candidates.into_iter().any(|(enabled, kind)| {
            enabled && memchr::memmem::find(bytes, kind.as_bytes()).is_some()
        })
    {
        return Ok(None);
    }
    let remove_tool = |tool: &RawValue| match kind(tool).as_deref() {
        Some(item_type::WEB_SEARCH) => web_search_disabled,
        Some(item_type::TOOL_SEARCH) => tool_search_disabled,
        _ => false,
    };
    let mut request: Object<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let original_tools = request.get(field::TOOLS).copied();
    let additional = match classic {
        false => AdditionalTools::Filter,
        true if lite::missing_tools(original_tools) => AdditionalTools::Promote,
        true => AdditionalTools::Remove,
    };
    let AdaptedInput { input, catalog } =
        adapt_input(request.get(field::INPUT).copied(), additional, &remove_tool)?;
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
        object(request.get(field::CLIENT_METADATA).copied())?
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

    if tools.is_none() && input.is_none() && metadata.is_none() && reasoning.is_none() {
        return Ok(None);
    }
    serde_json::to_vec(&request)
        .map(Some)
        .map_err(Error::bad_request)
}

fn filter<'json>(
    raw: Option<&'json RawValue>,
    remove_tool: &impl Fn(&RawValue) -> bool,
) -> Result<Option<Vec<&'json RawValue>>> {
    let Some(mut tools) = array(raw)? else {
        return Ok(None);
    };
    let original_len = tools.len();
    tools.retain(|tool| !remove_tool(tool));
    Ok((tools.len() != original_len).then_some(tools))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AdditionalTools {
    Filter,
    Promote,
    Remove,
}

#[derive(Default)]
struct AdaptedInput<'json> {
    input: Option<Box<RawValue>>,
    catalog: Option<Vec<Cow<'json, RawValue>>>,
}

fn adapt_input<'json>(
    input: Option<&'json RawValue>,
    additional: AdditionalTools,
    remove_tool: &impl Fn(&RawValue) -> bool,
) -> Result<AdaptedInput<'json>> {
    if let Some(input) = input
        && memchr::memmem::find(
            input.get().as_bytes(),
            item_type::ADDITIONAL_TOOLS.as_bytes(),
        )
        .is_none()
    {
        return Ok(AdaptedInput::default());
    }
    let Some(items) = array(input)? else {
        return Ok(AdaptedInput::default());
    };
    let promote = additional == AdditionalTools::Promote;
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
        let item: Object<'json> = serde_json::from_str(raw.get()).map_err(Error::bad_request)?;
        let raw_tools = item.get(field::TOOLS).copied();
        if additional != AdditionalTools::Filter {
            changed = true;
            if promote
                && (!current_prefix || index == 0)
                && item
                    .get(field::ROLE)
                    .is_none_or(|raw| text(raw).as_deref() == Some(value::ROLE_DEVELOPER))
                && let Some(tools) = array(raw_tools)?
            {
                let supported = tools.into_iter().filter(|tool| !remove_tool(tool));
                for tool in supported {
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
    Ok(AdaptedInput {
        input,
        catalog: (!catalog.is_empty()).then_some(catalog),
    })
}
