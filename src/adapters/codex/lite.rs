use std::borrow::Cow;

use axum::http::HeaderMap;
use indexmap::IndexMap;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::tools::{Object, ToolKind, array, encode, text};
use crate::{
    capabilities::Capabilities,
    error::{Error, Result},
    protocol::{field, header, item_type, role, value},
};

pub(super) const WS_MARKER: &str = "ws_request_header_x_openai_internal_codex_responses_lite";
const DEFAULT_NAMESPACE: &str = "functions";

pub(super) fn http_enabled(headers: &HeaderMap) -> bool {
    headers
        .get(header::CODEX_RESPONSES_LITE)
        .is_some_and(|value| value == "true")
}

pub(super) fn filter_http_header(headers: &mut HeaderMap, capabilities: &Capabilities) {
    if capabilities.responses_lite == Some(false) {
        headers.remove(header::CODEX_RESPONSES_LITE);
    }
}

pub(super) fn ws_enabled(metadata: &Object<'_>) -> bool {
    metadata
        .get(WS_MARKER)
        .is_some_and(|value| value.get() == "true" || text(value).as_deref() == Some("true"))
}

// Codex uses id_by_content (UUIDv5) for the full tool list and next_item (UUIDv7) for history.
// https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs
// https://github.com/openai/codex/blob/main/codex-rs/thread-context-ids/src/lib.rs
pub(super) fn current_prefix(item: &RawValue) -> bool {
    let Ok(item) = serde_json::from_str::<Object<'_>>(item.get()) else {
        return false;
    };
    item.get(field::TYPE).and_then(|raw| text(raw)).as_deref() == Some(item_type::ADDITIONAL_TOOLS)
        && item
            .get(field::ID)
            .and_then(|raw| text(raw))
            .is_some_and(|id| {
                id.strip_prefix("at_")
                    .is_some_and(|uuid| uuid.len() == 36 && uuid.as_bytes()[14] == b'5')
            })
}

pub(super) fn needs_full_history(bytes: &[u8], http_marker: bool) -> Result<bool> {
    if !crate::body::has_json_unicode_escape(bytes)
        && memchr::memmem::find(bytes, field::PREVIOUS_RESPONSE_ID.as_bytes()).is_none()
    {
        return Ok(false);
    }
    #[derive(Deserialize)]
    struct Request<'a> {
        previous_response_id: Option<String>,
        #[serde(borrow)]
        client_metadata: Option<&'a RawValue>,
    }
    let request: Request<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    if request.previous_response_id.is_none() {
        return Ok(false);
    }
    Ok(http_marker
        || metadata(request.client_metadata)?.is_some_and(|metadata| ws_enabled(&metadata)))
}

pub(super) fn metadata(raw: Option<&RawValue>) -> Result<Option<Object<'_>>> {
    raw.filter(|raw| raw.get().starts_with('{'))
        .map(|raw| serde_json::from_str(raw.get()).map_err(Error::bad_request))
        .transpose()
}

#[derive(Default)]
pub(super) struct Catalog<'a>(IndexMap<Cow<'a, str>, Declaration<'a>>);

enum Declaration<'a> {
    Tool(&'a RawValue),
    Namespace {
        fields: Object<'a>,
        members: IndexMap<Cow<'a, str>, &'a RawValue>,
    },
}

impl<'a> Catalog<'a> {
    pub(super) fn declare(&mut self, raw: &'a RawValue) -> Result<()> {
        let Some(tool) = ToolKind::parse(raw) else {
            return Ok(());
        };
        let Some(kind) = tool.kind else {
            return Ok(());
        };
        if kind != item_type::NAMESPACE {
            self.0
                .insert(tool.name.unwrap_or(kind), Declaration::Tool(raw));
            return Ok(());
        }

        let Some(name) = tool.name else {
            return Ok(());
        };
        let fields: Object<'a> = serde_json::from_str(raw.get()).map_err(Error::bad_request)?;
        let Some(tools) = array(fields.get(field::TOOLS).copied())? else {
            return Ok(());
        };
        let entry = self
            .0
            .entry(name)
            .or_insert_with(|| Declaration::Namespace {
                fields: Object::new(),
                members: IndexMap::new(),
            });
        if !matches!(entry, Declaration::Namespace { .. }) {
            *entry = Declaration::Namespace {
                fields: Object::new(),
                members: IndexMap::new(),
            };
        }
        let Declaration::Namespace {
            fields: previous,
            members,
        } = entry
        else {
            unreachable!();
        };
        *previous = fields;
        for tool in tools {
            if let Some(name) = ToolKind::parse(tool).and_then(|tool| tool.name) {
                members.insert(name, tool);
            }
        }
        Ok(())
    }

    pub(super) fn apply_removals(&mut self, raw: &RawValue) {
        const NAMESPACES_HEADER: &str = "The following namespaces are no longer available. Do not call tools in them unless those tools are declared in a later update:";
        const TOOLS_HEADER: &str = "The following tools are no longer available. Do not call them:";

        #[derive(Deserialize)]
        struct Notice {
            role: Option<String>,
            content: Option<Vec<NoticePart>>,
        }
        #[derive(Deserialize)]
        struct NoticePart {
            #[serde(rename = "type")]
            kind: Option<String>,
            text: Option<String>,
        }

        if self.0.is_empty() {
            return;
        }
        let Ok(notice) = serde_json::from_str::<Notice>(raw.get()) else {
            return;
        };
        if notice.role.as_deref() != Some(role::DEVELOPER) {
            return;
        }
        for part in notice.content.into_iter().flatten() {
            let Some(text) = part
                .text
                .filter(|_| part.kind.as_deref() == Some(item_type::INPUT_TEXT))
            else {
                continue;
            };
            for section in text.split("\n\n") {
                let mut lines = section.lines();
                let Some(NAMESPACES_HEADER | TOOLS_HEADER) = lines.next() else {
                    continue;
                };
                for name in lines.map_while(|line| line.strip_prefix("- ")) {
                    if let Some((namespace, member)) = name.split_once('.') {
                        if let Some(Declaration::Namespace { members, .. }) =
                            self.0.get_mut(namespace)
                        {
                            members.shift_remove(member);
                        }
                    } else {
                        self.0.shift_remove(name);
                    }
                }
            }
        }
    }

    pub(super) fn finish(self) -> Result<Vec<Cow<'a, RawValue>>> {
        let mut tools = Vec::new();
        for (name, declaration) in self.0 {
            match declaration {
                Declaration::Tool(tool) => tools.push(Cow::Borrowed(tool)),
                Declaration::Namespace { members, .. } if name == DEFAULT_NAMESPACE => {
                    tools.extend(members.into_values().map(Cow::Borrowed));
                }
                Declaration::Namespace {
                    mut fields,
                    members,
                } if !members.is_empty() => {
                    let members = encode(&members.into_values().collect::<Vec<_>>())?;
                    fields.insert(field::TOOLS.into(), &members);
                    tools.push(Cow::Owned(encode(&fields)?));
                }
                Declaration::Namespace { .. } => {}
            }
        }
        Ok(tools)
    }
}

// Codex's build_reasoning requests AllTurns only for Lite.
// https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs
pub(super) fn classic_reasoning(raw: Option<&RawValue>) -> Result<Option<Box<RawValue>>> {
    let Some(mut reasoning) = metadata(raw)? else {
        return Ok(None);
    };
    if reasoning
        .get("context")
        .and_then(|raw| text(raw))
        .as_deref()
        != Some("all_turns")
    {
        return Ok(None);
    }
    reasoning.remove("context");
    encode(&reasoning).map(Some)
}

pub(super) fn missing_tools(raw: Option<&RawValue>) -> bool {
    raw.is_none_or(|raw| raw.get() == value::NULL)
}
