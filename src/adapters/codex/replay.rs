use std::borrow::Cow;

use serde::Serialize;
use serde_json::json;
use serde_json::value::RawValue;

use super::multiagent;
use super::tools::{self, Object, ToolKind};
use crate::body;
use crate::capabilities::Capabilities;
use crate::error::{Error, Result};
use crate::protocol::{field, item_type, value};

pub(super) fn prepare(bytes: &[u8], capabilities: &Capabilities) -> Result<Option<Vec<u8>>> {
    // Rewriting a dotted collaboration name can introduce a namespace field.
    let normalized = multiagent::prepare(bytes, capabilities).map_err(Error::bad_request)?;
    let adapted = adapt_tools(normalized.as_deref().unwrap_or(bytes), capabilities)?;
    Ok(adapted.or(normalized))
}

fn adapt_tools(bytes: &[u8], capabilities: &Capabilities) -> Result<Option<Vec<u8>>> {
    let convert_standalone = capabilities.standalone_tool_output == Some(false);
    let strip_namespace = capabilities.tool_call_namespace == Some(false);
    let candidates = [
        (convert_standalone, item_type::FUNCTION_CALL_OUTPUT),
        (strip_namespace, field::NAMESPACE),
    ];
    if !candidates.iter().any(|(enabled, _)| *enabled)
        || (!body::has_json_unicode_escape(bytes)
            && !candidates.into_iter().any(|(enabled, key)| {
                enabled && memchr::memmem::find(bytes, key.as_bytes()).is_some()
            }))
    {
        return Ok(None);
    }

    let mut request: Object<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(items) = tools::array(request.get(field::INPUT).copied())? else {
        return Ok(None);
    };
    let mut updated = Vec::with_capacity(items.len());
    let mut changed = false;
    for raw in items {
        let replacement = adapt_item(raw, convert_standalone, strip_namespace)?;
        changed |= replacement.is_some();
        updated.push(replacement.map_or(Cow::Borrowed(raw), Cow::Owned));
    }
    if !changed {
        return Ok(None);
    }
    let input = tools::encode(&updated)?;
    request.insert(field::INPUT.into(), &input);
    serde_json::to_vec(&request)
        .map(Some)
        .map_err(Error::bad_request)
}

fn adapt_item(
    raw: &RawValue,
    convert_standalone: bool,
    strip_namespace: bool,
) -> Result<Option<Box<RawValue>>> {
    let kind = ToolKind::parse(raw).and_then(|item| item.kind);
    let convert = match kind.as_deref() {
        Some(item_type::FUNCTION_CALL_OUTPUT) if convert_standalone => true,
        Some(
            item_type::FUNCTION_CALL
            | item_type::CUSTOM_TOOL_CALL
            | item_type::FUNCTION_CALL_OUTPUT
            | item_type::CUSTOM_TOOL_CALL_OUTPUT,
        ) if strip_namespace => false,
        _ => return Ok(None),
    };
    let mut item: Object<'_> = serde_json::from_str(raw.get()).map_err(Error::bad_request)?;
    if convert && let Some(message) = convert_output(&item)? {
        return Ok(Some(message));
    }
    if strip_namespace && item.remove(field::NAMESPACE).is_some() {
        return tools::encode(&item).map(Some);
    }
    Ok(None)
}

fn convert_output(item: &Object<'_>) -> Result<Option<Box<RawValue>>> {
    if item
        .get(field::CALL_ID)
        .is_some_and(|id| !matches!(id.get(), value::NULL | "\"\""))
    {
        return Ok(None);
    }
    if item
        .get(field::ENCRYPTED_CONTENT)
        .is_some_and(|value| value.get() != value::NULL)
    {
        return Ok(None);
    }
    let Some(output) = item.get(field::OUTPUT) else {
        return Ok(None);
    };
    let string = |key: &str| item.get(key).copied().and_then(tools::text);
    let label = match (string(field::NAMESPACE), string(field::NAME)) {
        (Some(namespace), Some(name)) if !namespace.is_empty() && !name.is_empty() => {
            format!("Tool output from {namespace}.{name}:")
        }
        (_, Some(name)) if !name.is_empty() => format!("Tool output from {name}:"),
        _ => "Tool output:".to_owned(),
    };
    let input_text = |text: String| {
        tools::encode(&json!({"type":item_type::INPUT_TEXT,"text":text})).map(Cow::Owned)
    };
    let mut content = vec![input_text(label)?];
    if let Some(text) = tools::text(output) {
        content.push(input_text(text)?);
    } else if let Some(parts) = tools::array(Some(output))? {
        for part in parts {
            let kind = ToolKind::parse(part).and_then(|part| part.kind);
            if !matches!(
                kind.as_deref(),
                Some(item_type::INPUT_TEXT | "input_image" | "input_audio" | "input_file")
            ) {
                return Ok(None);
            }
            content.push(Cow::Borrowed(part));
        }
    } else {
        return Ok(None);
    }
    #[derive(Serialize)]
    struct Message<'json> {
        #[serde(rename = "type")]
        kind: &'static str,
        role: &'static str,
        content: Vec<Cow<'json, RawValue>>,
    }
    tools::encode(&Message {
        kind: item_type::MESSAGE,
        role: value::ROLE_TOOL,
        content,
    })
    .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn converts_readable_standalone_outputs_and_preserves_others() {
        let input = br#"{"input":[
            {"type":"function_call_output","name":"notice","output":"hello"},
            {"type":"function_call_output","call_id":null,"output":[{"type":"input_image","image_url":"data:image/png;base64,abc"}]},
            {"type":"function_call_output","call_id":"","output":"empty id"},
            {"type":"function_call_output","call_id":"paired","output":"keep"},
            {"type":"function_call_output","namespace":"scope","output":[{"type":"encrypted_content","encrypted_content":"opaque"}]},
            {"type":"function_call_output","namespace":"scope","encrypted_content":"opaque","output":"keep"}
        ]}"#;
        let capabilities = Capabilities {
            standalone_tool_output: Some(false),
            tool_call_namespace: Some(false),
            ..Default::default()
        };
        let adapted = prepare(input, &capabilities).unwrap().unwrap();
        let result: Value = serde_json::from_slice(&adapted).unwrap();
        assert_eq!(
            result["input"][0]["content"][0]["text"],
            "Tool output from notice:"
        );
        assert_eq!(result["input"][0]["content"][1]["text"], "hello");
        assert_eq!(result["input"][1]["content"][1]["type"], "input_image");
        assert_eq!(result["input"][2]["type"], "message");
        assert_eq!(result["input"][3]["call_id"], "paired");
        assert_eq!(
            result["input"][4]["output"][0]["encrypted_content"],
            "opaque"
        );
        assert_eq!(result["input"][5]["encrypted_content"], "opaque");
        assert!(
            result["input"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item.get("namespace").is_none())
        );
        assert!(prepare(input, &Capabilities::default()).unwrap().is_none());
    }
}
