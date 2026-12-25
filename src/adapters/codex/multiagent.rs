use std::collections::BTreeMap;

use serde_json::value::RawValue;

use super::{collaboration_tool, event};
use crate::body::has_json_unicode_escape;
use crate::protocol::{field, item_type, role, value};

struct NamespacePair {
    client: &'static str,
    upstream: &'static str,
}
const COLLABORATION: NamespacePair = NamespacePair {
    client: "collaboration",
    upstream: "collaboration_compat",
};

fn request_may_need_adaptation(bytes: &[u8]) -> bool {
    has_json_unicode_escape(bytes)
        || contains(bytes, COLLABORATION.client.as_bytes())
        || contains(bytes, COLLABORATION.upstream.as_bytes())
        || contains(bytes, item_type::AGENT_MESSAGE.as_bytes())
}
pub(crate) fn response_may_need_adaptation(bytes: &[u8]) -> bool {
    has_json_unicode_escape(bytes) || contains(bytes, COLLABORATION.upstream.as_bytes())
}
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    memchr::memmem::find(haystack, needle).is_some()
}

// RawValue avoids recursion through deeply nested tool schemas.
// https://docs.rs/serde_json/latest/serde_json/value/struct.RawValue.html
fn parse_object(raw: &RawValue) -> serde_json::Result<Option<BTreeMap<String, Box<RawValue>>>> {
    parse_object_bytes(raw.get().as_bytes())
}

fn parse_object_bytes<'a, R: serde::Deserialize<'a>>(
    bytes: &'a [u8],
) -> serde_json::Result<Option<BTreeMap<String, R>>> {
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Ok(None);
    }
    serde_json::from_slice(bytes).map(Some)
}
fn parse_array<'a, R: serde::Deserialize<'a>>(
    raw: &'a RawValue,
) -> serde_json::Result<Option<Vec<R>>> {
    if !raw.get().starts_with('[') {
        return Ok(None);
    }
    serde_json::from_str(raw.get()).map(Some)
}
fn string(raw: Option<impl AsRef<RawValue>>) -> Option<String> {
    raw.and_then(|value| serde_json::from_str(value.as_ref().get()).ok())
}
fn encode_string(value: &str) -> Box<RawValue> {
    serde_json::value::to_raw_value(value).expect("string serialization cannot fail")
}
fn set_str(object: &mut BTreeMap<String, Box<RawValue>>, key: &str, value: &str) {
    object.insert(key.into(), encode_string(value));
}
fn encode_json<T: serde::Serialize + ?Sized>(value: &T) -> serde_json::Result<Box<RawValue>> {
    serde_json::value::to_raw_value(value)
}

pub(super) fn prepare_bytes_with_encryption(
    bytes: &[u8],
    text_agent_messages: bool,
    encrypted: bool,
) -> serde_json::Result<Option<Vec<u8>>> {
    if !request_may_need_adaptation(bytes) {
        return Ok(None);
    }
    let Some(mut object) = parse_object_bytes::<Box<RawValue>>(bytes)? else {
        return Ok(None);
    };
    let mut changed = false;
    if let Some(tools) = object.get(field::TOOLS)
        && let Some(items) = parse_array(tools)?
    {
        let (items, tools_changed) = prepare_tools(items, encrypted)?;
        if tools_changed {
            object.insert(field::TOOLS.into(), encode_json(&items)?);
            changed = true;
        }
    }
    if let Some(input) = object.get(field::INPUT)
        && let Some(items) = parse_array(input)?
    {
        let (items, input_changed) = prepare_input(items, text_agent_messages, encrypted)?;
        if input_changed {
            object.insert(field::INPUT.into(), encode_json(&items)?);
            changed = true;
        }
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(serde_json::to_vec(&object)?))
}
fn prepare_tools(
    mut tools: Vec<Box<RawValue>>,
    encrypted: bool,
) -> serde_json::Result<(Vec<Box<RawValue>>, bool)> {
    let mut changed = false;
    for entry in &mut tools {
        let Some(mut tool) = parse_object(entry)? else {
            continue;
        };
        if string(tool.get(field::TYPE)).as_deref() != Some(item_type::NAMESPACE) {
            continue;
        }
        let name = string(tool.get(field::NAME));
        let collab = name.as_deref() == Some(COLLABORATION.client)
            || name.as_deref() == Some(COLLABORATION.upstream);
        let mut tool_changed = false;
        if name.as_deref() == Some(COLLABORATION.client) {
            set_str(&mut tool, field::NAME, COLLABORATION.upstream);
            changed = true;
            tool_changed = true;
        }
        if collab
            && !encrypted
            && let Some(nested_tools) = tool.get(field::TOOLS)
            && let Some(nested_items) = parse_array(nested_tools)?
        {
            let (nested_items, nested_changed) = prepare_collaboration_tools(nested_items)?;
            if nested_changed {
                tool.insert(field::TOOLS.into(), encode_json(&nested_items)?);
                changed = true;
                tool_changed = true;
            }
        }
        if tool_changed {
            *entry = encode_json(&tool)?;
        }
    }
    Ok((tools, changed))
}
fn prepare_collaboration_tools(
    mut tools: Vec<Box<RawValue>>,
) -> serde_json::Result<(Vec<Box<RawValue>>, bool)> {
    let mut changed = false;
    for entry in &mut tools {
        let Some(mut tool) = parse_object(entry)? else {
            continue;
        };
        if string(tool.get(field::TYPE)).as_deref() == Some(item_type::NAMESPACE) {
            continue;
        }
        let name = string(tool.get(field::NAME));
        let mut tool_changed = false;
        if matches!(
            name.as_deref(),
            Some(
                collaboration_tool::SPAWN_AGENT
                    | collaboration_tool::SEND_MESSAGE
                    | collaboration_tool::FOLLOWUP_TASK
            )
        ) && let Some(parameters) = tool.get(field::PARAMETERS)
            && let Some(mut parameters) = parse_object(parameters)?
        {
            let mut parameters_changed = false;
            if let Some(properties) = parameters.get(field::PROPERTIES)
                && let Some(mut properties) = parse_object(properties)?
                && let Some(message_raw) = properties.get(field::MESSAGE)
                && let Some(mut message) = parse_object(message_raw)?
                && message.remove(field::ENCRYPTED).is_some()
            {
                properties.insert(field::MESSAGE.into(), encode_json(&message)?);
                parameters.insert(field::PROPERTIES.into(), encode_json(&properties)?);
                parameters_changed = true;
            }
            if parameters_changed {
                tool.insert(field::PARAMETERS.into(), encode_json(&parameters)?);
                changed = true;
                tool_changed = true;
            }
        }
        if tool_changed {
            *entry = encode_json(&tool)?;
        }
    }
    Ok((tools, changed))
}
fn prepare_input(
    mut items: Vec<Box<RawValue>>,
    text_agent_messages: bool,
    encrypted: bool,
) -> serde_json::Result<(Vec<Box<RawValue>>, bool)> {
    let mut changed = false;
    for entry in &mut items {
        if !request_may_need_adaptation(entry.get().as_bytes()) {
            continue;
        }
        let Some(mut item) = parse_object(entry)? else {
            continue;
        };
        let kind = string(item.get(field::TYPE));
        let mut item_changed = false;
        if matches!(
            kind.as_deref(),
            Some(item_type::ADDITIONAL_TOOLS | item_type::TOOL_SEARCH_OUTPUT)
        ) && let Some(tools) = item.get(field::TOOLS)
            && let Some(tools) = parse_array(tools)?
        {
            let (tools, tools_changed) = prepare_tools(tools, encrypted)?;
            if tools_changed {
                item.insert(field::TOOLS.into(), encode_json(&tools)?);
                changed = true;
                item_changed = true;
            }
        }
        if matches!(
            kind.as_deref(),
            Some(
                item_type::FUNCTION_CALL
                    | item_type::CUSTOM_TOOL_CALL
                    | item_type::FUNCTION_CALL_OUTPUT
                    | item_type::CUSTOM_TOOL_CALL_OUTPUT
            )
        ) {
            item_changed |=
                rewrite_identity(&mut item, COLLABORATION.client, COLLABORATION.upstream);
        }
        if kind.as_deref() == Some(item_type::AGENT_MESSAGE) {
            item_changed |= rewrite_agent(&mut item, text_agent_messages)?;
        }
        if item_changed {
            changed = true;
            *entry = encode_json(&item)?;
        }
    }
    Ok((items, changed))
}
fn rewrite_agent(
    object: &mut BTreeMap<String, Box<RawValue>>,
    text_messages: bool,
) -> serde_json::Result<bool> {
    if has_encrypted_content(object.get(field::CONTENT).map(Box::as_ref))? {
        return Ok(false);
    }
    let mut changed = false;
    if text_messages {
        if string(object.get(field::TYPE)).as_deref() != Some(item_type::MESSAGE) {
            set_str(object, field::TYPE, item_type::MESSAGE);
            changed = true;
        }
        if string(object.get(field::ROLE)).as_deref() != Some(role::USER) {
            set_str(object, field::ROLE, role::USER);
            changed = true;
        }
        for k in [
            field::AUTHOR,
            field::RECIPIENT,
            field::INTERNAL_CHAT_MESSAGE_METADATA_PASSTHROUGH,
        ] {
            changed |= object.remove(k).is_some();
        }
    }
    Ok(changed)
}
fn has_encrypted_content(content: Option<&RawValue>) -> serde_json::Result<bool> {
    if let Some(content) = content
        && let Some(parts) = parse_array::<&RawValue>(content)?
    {
        for part in parts {
            if let Some(part) = parse_object_bytes::<&RawValue>(part.get().as_bytes())?
                && part
                    .get(field::TYPE)
                    .and_then(|value| serde_json::from_str::<String>(value.get()).ok())
                    .as_deref()
                    == Some(item_type::ENCRYPTED_CONTENT)
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
fn rewrite_identity(object: &mut BTreeMap<String, Box<RawValue>>, from: &str, to: &str) -> bool {
    let mut changed = false;
    if string(object.get(field::NAMESPACE)).as_deref() == Some(from) {
        set_str(object, field::NAMESPACE, to);
        changed = true;
    }
    if let Some(name) = string(object.get(field::NAME)) {
        if let Some(suffix) = name.strip_prefix(&format!("{from}.")) {
            set_str(object, field::NAME, suffix);
            set_str(object, field::NAMESPACE, to);
            changed = true;
        } else if let Some(suffix) = name.strip_prefix(&format!("{from}__")) {
            set_str(object, field::NAME, &format!("{to}__{suffix}"));
            changed = true;
        }
    }
    changed
}

pub(super) fn restore_bytes_with_encryption(
    bytes: &[u8],
    encrypted: bool,
) -> serde_json::Result<Option<Vec<u8>>> {
    if !response_may_need_adaptation(bytes) {
        return Ok(None);
    }
    let Some(mut object) = parse_object_bytes(bytes)? else {
        return Ok(None);
    };
    let event_type = string(object.get(field::TYPE));
    let mut changed = false;
    match event_type.as_deref() {
        None if string(object.get(field::OBJECT)).as_deref() == Some(value::RESPONSE) => {
            changed |= restore_output(&mut object, field::OUTPUT, encrypted)?;
        }
        Some(
            event::COMPLETED
            | event::IN_PROGRESS
            | event::CREATED
            | event::FAILED
            | event::INCOMPLETE,
        ) => {
            if let Some(response_raw) = object.get(field::RESPONSE)
                && let Some(mut response) = parse_object(response_raw)?
                && restore_output(&mut response, field::OUTPUT, encrypted)?
            {
                object.insert(field::RESPONSE.into(), encode_json(&response)?);
                changed = true;
            }
        }
        Some(event::OUTPUT_ITEM_DONE | event::OUTPUT_ITEM_ADDED) => {
            if let Some(item_raw) = object.get(field::ITEM)
                && let Some(mut item) = parse_object(item_raw)?
                && restore_call(&mut item, encrypted)?
            {
                object.insert(field::ITEM.into(), encode_json(&item)?);
                changed = true;
            }
        }
        _ => {}
    }
    if changed {
        Ok(Some(serde_json::to_vec(&object)?))
    } else {
        Ok(None)
    }
}
fn restore_call(
    item: &mut BTreeMap<String, Box<RawValue>>,
    encrypted: bool,
) -> serde_json::Result<bool> {
    let kind = string(item.get(field::TYPE));
    if !matches!(
        kind.as_deref(),
        Some(item_type::FUNCTION_CALL | item_type::CUSTOM_TOOL_CALL)
    ) || !rewrite_identity(item, COLLABORATION.upstream, COLLABORATION.client)
    {
        return Ok(false);
    }
    let name = string(item.get(field::NAME));
    let name = name.as_deref().map(|name| {
        name.strip_prefix(COLLABORATION.client)
            .and_then(|suffix| suffix.strip_prefix("__"))
            .unwrap_or(name)
    });
    if !encrypted
        && kind.as_deref() == Some(item_type::FUNCTION_CALL)
        && matches!(
            name,
            Some(
                collaboration_tool::SPAWN_AGENT
                    | collaboration_tool::SEND_MESSAGE
                    | collaboration_tool::FOLLOWUP_TASK
            )
        )
        && !item.contains_key(field::ENCRYPTED_FUNCTION_ARGS)
    {
        // Codex's direct_source requires an explicit empty list for plaintext messages.
        // https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/router.rs
        item.insert(
            field::ENCRYPTED_FUNCTION_ARGS.into(),
            encode_json(&[] as &[String])?,
        );
    }
    Ok(true)
}
fn restore_output(
    object: &mut BTreeMap<String, Box<RawValue>>,
    key: &str,
    encrypted: bool,
) -> serde_json::Result<bool> {
    let Some(output) = object.get(key) else {
        return Ok(false);
    };
    let Some(mut items) = parse_array::<Box<RawValue>>(output)? else {
        return Ok(false);
    };
    let mut changed = false;
    for item_raw in &mut items {
        let Some(mut item) = parse_object(item_raw)? else {
            continue;
        };
        if restore_call(&mut item, encrypted)? {
            *item_raw = encode_json(&item)?;
            changed = true;
        }
    }
    if changed {
        object.insert(key.into(), encode_json(&items)?);
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encryption_and_plaintext_envelope_settings_are_independent() {
        let request = br#"{"tools":[{"type":"namespace","name":"collaboration","tools":[{"name":"send_message","parameters":{"properties":{"message":{"encrypted":true}}}}]}],"input":[{"type":"agent_message","content":[{"type":"input_text","text":"hi"}]}]}"#;
        for encrypted in [false, true] {
            for convert in [false, true] {
                let bytes = prepare_bytes_with_encryption(request, convert, encrypted)
                    .unwrap()
                    .unwrap();
                let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    value["input"][0]["type"],
                    if convert { "message" } else { "agent_message" }
                );
                assert_eq!(
                    value["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
                        .get("encrypted")
                        .is_some(),
                    encrypted
                );
            }
        }
        let response = br#"{"type":"response.output_item.done","item":{"type":"function_call","namespace":"collaboration_compat","name":"send_message"}}"#;
        for encrypted in [false, true] {
            let bytes = restore_bytes_with_encryption(response, encrypted)
                .unwrap()
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                value["item"].get("encrypted_function_args").is_none(),
                encrypted
            );
        }
    }
    #[test]
    fn adapts_replayed_search_definitions_and_named_outputs() {
        let request = br#"{"input":[
            {"type":"tool_search_output","call_id":"search","tools":[
                {"type":"namespace","name":"collaboration","tools":[
                    {"type":"function","name":"spawn_agent","parameters":{"properties":{"message":{"encrypted":true}}}}
                ]}
            ]},
            {"type":"function_call","call_id":"spawn","namespace":"collaboration","name":"spawn_agent"},
            {"type":"function_call_output","call_id":"spawn","namespace":"collaboration","name":"spawn_agent","output":"ok"}
        ]}"#;
        let rewritten = prepare_bytes_with_encryption(request, false, false)
            .unwrap()
            .unwrap();
        let request: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        let input = request["input"].as_array().unwrap();
        assert_eq!(input[0]["tools"][0]["name"], "collaboration_compat");
        assert!(
            input[0]["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_none()
        );
        assert_eq!(input[1]["namespace"], "collaboration_compat");
        assert_eq!(input[2]["namespace"], "collaboration_compat");
        assert_eq!(input[1]["call_id"], input[2]["call_id"]);
    }

    #[test]
    fn encrypted_agent_messages_remain_unchanged_even_when_native_items_are_rejected() {
        let input = br#"{"input":[{"type":"agent_message","author":"worker","recipient":"parent","content":[{"type":"input_text","text":"context"},{"type":"encrypted_content","encrypted_content":"opaque-ciphertext"}]}]}"#;
        for convert in [false, true] {
            assert!(
                prepare_bytes_with_encryption(input, convert, false)
                    .unwrap()
                    .is_none()
            );
        }
    }
    #[test]
    fn plaintext_marker_is_selective_and_preserves_explicit_encryption() {
        use serde_json::json;
        for name in ["spawn_agent", "send_message", "followup_task"] {
            for call in [
                json!({"type":"function_call", "namespace":"collaboration_compat", "name":name}),
                json!({"type":"function_call", "name":format!("collaboration_compat.{name}")}),
                json!({"type":"function_call", "name":format!("collaboration_compat__{name}")}),
            ] {
                for event in ["response.output_item.added", "response.output_item.done"] {
                    let input = json!({"type":event,"item":call});
                    let restored =
                        restore_bytes_with_encryption(input.to_string().as_bytes(), false)
                            .unwrap()
                            .unwrap();
                    let restored: serde_json::Value = serde_json::from_slice(&restored).unwrap();
                    assert_eq!(restored["item"]["encrypted_function_args"], json!([]));
                    assert!(
                        restore_bytes_with_encryption(
                            &serde_json::to_vec(&restored).unwrap(),
                            false
                        )
                        .unwrap()
                        .is_none()
                    );
                }
            }
        }
        for call in [
            json!({"type":"function_call","namespace":"collaboration_compat","name":"wait_agent"}),
            json!({"type":"custom_tool_call","namespace":"collaboration_compat","name":"spawn_agent"}),
            json!({"type":"function_call","namespace":"collaboration","name":"spawn_agent"}),
            json!({"type":"function_call","namespace":"other","name":"spawn_agent"}),
            json!({"type":"function_call","namespace":"collaboration_compat","name":"spawn_agent","encrypted_function_args":["message"]}),
        ] {
            let input = json!({"object":"response","output":[call]});
            let bytes = serde_json::to_vec(&input).unwrap();
            let restored = restore_bytes_with_encryption(&bytes, false)
                .unwrap()
                .unwrap_or(bytes);
            let restored: serde_json::Value = serde_json::from_slice(&restored).unwrap();
            assert_eq!(
                restored["output"][0].get("encrypted_function_args"),
                call.get("encrypted_function_args")
            );
        }
    }
    #[test]
    fn targeted_adaptation_and_restore() {
        let input=br#"{"tools":[{"type":"namespace","name":"collaboration","tools":[{"name":"spawn_agent","description":"d","parameters":{"properties":{"message":{"encrypted":true,"deep":{"x":1}}}}}]}],"input":[{"type":"agent_message","author":"a","content":[{"type":"input_text","text":"literal"}]},{"type":"function_call","name":"collaboration__send_message","arguments":"collaboration"}]}"#;
        let out = prepare_bytes_with_encryption(input, true, false)
            .unwrap()
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["tools"][0]["name"], COLLABORATION.upstream);
        assert_eq!(v["tools"][0]["tools"][0]["description"], "d");
        assert!(
            v["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_none()
        );
        assert_eq!(
            v["input"][0]["content"][0],
            serde_json::json!({"type":"input_text","text":"literal"})
        );
        assert_eq!(v["input"][1]["name"], "collaboration_compat__send_message");
        let response=br#"{"type":"response.output_item.done","item":{"type":"function_call","name":"collaboration_compat.foo"}}"#;
        let restored = restore_bytes_with_encryption(response, false)
            .unwrap()
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&restored).unwrap();
        assert_eq!(v["item"]["name"], "foo");
        assert_eq!(v["item"]["namespace"], "collaboration");
    }
    #[test]
    fn preserves_unrelated_tool_scopes_and_restores_all_snapshot_types() {
        let request = br#"{"tools":[{"type":"namespace","name":"collaboration","tools":[{"name":"other","parameters":{"properties":{"message":{"encrypted":true}}}},{"type":"namespace","name":"nested","tools":[{"name":"send_message","parameters":{"properties":{"message":{"encrypted":true}}}}]}]},{"type":"namespace","name":"other","tools":[{"name":"send_message","parameters":{"properties":{"message":{"encrypted":true}}}}]},{"type":"function","name":"send_message","parameters":{"properties":{"message":{"encrypted":true}}}}]}"#;
        let prepared = prepare_bytes_with_encryption(request, false, false)
            .unwrap()
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&prepared).unwrap();
        assert!(
            value["tools"][0]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_some()
        );
        assert!(
            value["tools"][0]["tools"][1]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_some()
        );
        assert!(
            value["tools"][1]["tools"][0]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_some()
        );
        assert!(
            value["tools"][2]["parameters"]["properties"]["message"]
                .get("encrypted")
                .is_some()
        );

        for event_type in ["response.failed", "response.incomplete"] {
            let response = format!(
                r#"{{"type":"{event_type}","response":{{"output":[{{"type":"function_call","name":"collaboration_compat.spawn_agent"}}]}}}}"#
            );
            let restored = restore_bytes_with_encryption(response.as_bytes(), false)
                .unwrap()
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&restored).unwrap();
            assert_eq!(value["response"]["output"][0]["name"], "spawn_agent");
        }
    }
    #[test]
    fn opaque_deep_schema_is_ignored() {
        let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
        let input = r#"{"tools":[{"type":"namespace","name":"collaboration","tools":[{"name":"send_message","parameters":{"properties":{"message":{"encrypted":true},"schema":"#
        .to_owned()
            + &deep
            + r#"}}}]}],"input":[{"type":"function_call","name":"collaboration__x"}]}"#;
        let out = prepare_bytes_with_encryption(input.as_bytes(), false, false)
            .unwrap()
            .unwrap();
        let output = String::from_utf8(out).unwrap();
        assert!(output.contains("collaboration_compat__x"));
        assert!(output.contains("\"name\":\"collaboration_compat\""));
        assert!(output.contains(&deep));

        let response = format!(
            r#"{{"type":"response.output_item.done","item":{{"type":"function_call","name":"collaboration_compat.x"}},"opaque":{deep}}}"#
        );
        let restored = restore_bytes_with_encryption(response.as_bytes(), false)
            .unwrap()
            .unwrap();
        let restored = String::from_utf8(restored).unwrap();
        assert!(restored.contains("\"name\":\"x\""));
        assert!(restored.contains(&deep));
    }
    #[test]
    fn ordinary_json_escapes_skip_adaptation_but_unicode_names_are_recognized() {
        let ordinary = br#"{"input":[{"type":"message","content":"\n\r\t\b\f\"\\\/"}]}"#;
        serde_json::from_slice::<serde_json::Value>(ordinary).unwrap();
        assert!(!request_may_need_adaptation(ordinary));
        assert!(!response_may_need_adaptation(ordinary));
        assert!(
            restore_bytes_with_encryption(ordinary, false)
                .unwrap()
                .is_none()
        );

        let escaped = br#"{"input":[{"type":"ag\u0065nt_message","content":[] }]}"#;
        assert!(request_may_need_adaptation(escaped));
        let prepared = prepare_bytes_with_encryption(escaped, true, false)
            .unwrap()
            .unwrap();
        let prepared: serde_json::Value = serde_json::from_slice(&prepared).unwrap();
        assert_eq!(prepared["input"][0]["type"], "message");
    }

    #[test]
    fn escaped_relevant_name_is_seen() {
        let input=br#"{"input":[{"type":"function_call","name":"collab\u006fration\u005f\u005fx"}],"text":"a\\nb"}"#;
        assert!(request_may_need_adaptation(input));
        let out = prepare_bytes_with_encryption(input, false, false)
            .unwrap()
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["input"][0]["name"], "collaboration_compat__x");
        assert_eq!(v["text"], r"a\nb");
    }
}
