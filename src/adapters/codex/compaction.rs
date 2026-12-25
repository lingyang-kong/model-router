//! Codex Remote V2 compaction support.
//!
//! Prompt templates come from the Codex revision pinned in build.rs.
//! Their Apache-2.0 license is fetched alongside them into Cargo's build output.

use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use super::{error_code, event};
use crate::error::{Error, Result};
use crate::protocol::{field, item_type, pointer, role, value};

const MARKER: &str = "model-router:compaction:v1:";
const SYNTHETIC_RESPONSE_PREFIX: &str = "resp_model_router_";
const NATIVE_PROMPT: &str = include_str!(concat!(env!("CODEX_PROMPTS_DIR"), "/compact_prompt.txt"));
const NATIVE_SUMMARY_PREFIX: &str =
    include_str!(concat!(env!("CODEX_PROMPTS_DIR"), "/summary_prefix.txt"));
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default, Copy, Clone, PartialEq)]
pub(super) enum Mode {
    #[default]
    Native,
    Text,
}

pub(super) struct Prepared {
    pub rewritten: Option<Vec<u8>>,
    pub summary: Option<SummaryRequest>,
    pub native_trigger: bool,
}

struct ItemMeta {
    kind: Option<String>,
    encrypted_content: Option<String>,
    has_encrypted_content: bool,
    has_readable_reasoning: bool,
    call_id: Option<String>,
    role: Option<String>,
}

#[derive(Serialize)]
struct UserMessage<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    role: &'static str,
    content: Vec<TextContent<'a>>,
}

#[derive(Serialize)]
struct TextContent<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    text: &'a str,
}

pub(super) struct SummaryRequest {
    pub(super) model: Option<String>,
    instructions: Option<Box<RawValue>>,
    reasoning: Option<Box<RawValue>>,
    max_output_tokens: Option<Box<RawValue>>,
    history: Vec<Box<RawValue>>,
    pub(super) stream: bool,
}

#[derive(Serialize)]
struct SummaryBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instructions: Option<&'a RawValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning: Option<&'a RawValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<&'a RawValue>,
    input: Vec<&'a RawValue>,
    stream: bool,
    store: bool,
    tools: Vec<Value>,
    tool_choice: &'static str,
}

impl SummaryRequest {
    pub(super) fn body(&self) -> Result<Vec<u8>> {
        let mut input: Vec<&RawValue> = self.history.iter().map(|item| item.as_ref()).collect();
        let prompt = serde_json::value::to_raw_value(&UserMessage {
            kind: item_type::MESSAGE,
            role: role::USER,
            content: vec![TextContent {
                kind: item_type::INPUT_TEXT,
                text: NATIVE_PROMPT,
            }],
        })
        .map_err(Error::bad_request)?;
        input.push(&prompt);
        let body = SummaryBody {
            model: self.model.as_deref(),
            instructions: self.instructions.as_deref(),
            reasoning: self.reasoning.as_deref(),
            max_output_tokens: self.max_output_tokens.as_deref(),
            input,
            stream: false,
            store: false,
            tools: Vec::new(),
            tool_choice: value::NONE,
        };
        serde_json::to_vec(&body).map_err(Error::bad_request)
    }

    /// Remove the oldest eligible item and its paired call/result items.
    /// Preserve instructions and the latest user segment; return false if no removal is possible.
    pub(super) fn trim_oldest(&mut self) -> bool {
        if self.history.len() <= 1 {
            return false;
        }
        let last_user = self
            .history
            .iter()
            .rposition(|item| {
                item_meta(item).ok().and_then(|meta| meta.role).as_deref() == Some(role::USER)
            })
            .unwrap_or_else(|| self.history.len().saturating_sub(1));
        let Some(candidate) = self
            .history
            .iter()
            .position(|item| {
                item_meta(item).ok().is_none_or(|meta| {
                    !matches!(meta.role.as_deref(), Some(role::SYSTEM | role::DEVELOPER))
                        && meta.kind.as_deref() != Some(item_type::INSTRUCTIONS)
                })
            })
            .filter(|index| *index < last_user)
        else {
            return false;
        };
        let call_id = item_meta(&self.history[candidate])
            .ok()
            .and_then(|meta| meta.call_id);
        if call_id.as_ref().is_some_and(|id| {
            self.history.iter().enumerate().any(|(index, item)| {
                index >= last_user
                    && item_meta(item).ok().and_then(|meta| meta.call_id).as_ref() == Some(id)
            })
        }) {
            return false;
        }
        let mut kept = Vec::with_capacity(self.history.len());
        for (index, item) in self.history.drain(..).enumerate() {
            let paired = call_id.as_ref().is_some_and(|id| {
                index > candidate
                    && index < last_user
                    && item_meta(&item).ok().and_then(|meta| meta.call_id).as_ref() == Some(id)
            });
            if index != candidate && !paired {
                kept.push(item);
            }
        }
        self.history = kept;
        true
    }

    pub(super) fn finish(&self, response_bytes: &[u8]) -> Result<Value> {
        let response: Value = serde_json::from_slice(response_bytes).map_err(Error::bad_gateway)?;
        if response.get(field::STATUS).and_then(Value::as_str) != Some(value::COMPLETED)
            || response.get(field::ERROR).is_some_and(|v| !v.is_null())
            || response
                .get(field::INCOMPLETE_DETAILS)
                .is_some_and(|v| !v.is_null())
        {
            return Err(Error::bad_gateway("Compaction summary did not complete"));
        }
        let output = response
            .get(field::OUTPUT)
            .and_then(Value::as_array)
            .ok_or_else(|| Error::bad_gateway("Compaction response has no output"))?;
        let mut text = String::new();
        for item in output {
            if item.get(field::TYPE).and_then(Value::as_str) == Some(item_type::REASONING) {
                continue;
            }
            if item.get(field::TYPE).and_then(Value::as_str) != Some(item_type::MESSAGE)
                || item.get(field::ROLE).and_then(Value::as_str) != Some(role::ASSISTANT)
            {
                return Err(Error::bad_gateway(
                    "Compaction response attempted a tool call",
                ));
            }
            if item
                .get(field::STATUS)
                .and_then(Value::as_str)
                .is_some_and(|status| status != value::COMPLETED)
            {
                return Err(Error::bad_gateway(
                    "Compaction summary message did not complete",
                ));
            }
            for content in item
                .get(field::CONTENT)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                match content.get(field::TYPE).and_then(Value::as_str) {
                    Some(item_type::REFUSAL) => {
                        return Err(Error::bad_gateway("Compaction summary was refused"));
                    }
                    Some(item_type::OUTPUT_TEXT) => {
                        if let Some(s) = content.get(field::TEXT).and_then(Value::as_str) {
                            text.push_str(s);
                        }
                    }
                    _ => {
                        return Err(Error::bad_gateway(
                            "Compaction response contained unsupported output",
                        ));
                    }
                }
            }
        }
        if text.trim().is_empty() {
            return Err(Error::bad_gateway(
                "Compaction response has no summary text",
            ));
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let next = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let suffix = format!("{}_{next}", now.as_nanos());
        let id = format!("cmp_model_router_{suffix}");
        let mut compacted = serde_json::json!({
            "id": format!("{SYNTHETIC_RESPONSE_PREFIX}{suffix}"),
            "created_at": now.as_secs(),
            "object":"response", "status":"completed",
            "output":[{"type":item_type::COMPACTION,"id":id,"encrypted_content":format!("{MARKER}{text}")}],
            "usage":response.get(field::USAGE).cloned().unwrap_or(Value::Null)
        });
        if let Some(model) = response
            .get(field::MODEL)
            .and_then(Value::as_str)
            .or(self.model.as_deref())
        {
            compacted[field::MODEL] = Value::String(model.to_owned());
        }
        Ok(compacted)
    }
}

pub(super) fn prepare(bytes: &[u8], mode: Mode, effective_model: Option<&str>) -> Result<Prepared> {
    if !may_contain(bytes, item_type::COMPACTION.as_bytes()) {
        return Ok(Prepared {
            rewritten: None,
            summary: None,
            native_trigger: false,
        });
    }
    let fields: std::collections::HashMap<String, Box<RawValue>> =
        serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(input_raw) = fields.get(field::INPUT) else {
        return Ok(Prepared {
            rewritten: None,
            summary: None,
            native_trigger: false,
        });
    };
    if !input_raw.get().trim_start().starts_with('[') {
        return Ok(Prepared {
            rewritten: None,
            summary: None,
            native_trigger: false,
        });
    }
    let items: Vec<Box<RawValue>> =
        serde_json::from_str(input_raw.get()).map_err(Error::bad_request)?;
    let mut trigger_positions = Vec::new();
    let mut checkpoints = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let Some(meta) = item_meta(item).ok() else {
            continue;
        };
        match meta.kind.as_deref() {
            Some(item_type::COMPACTION_TRIGGER) => trigger_positions.push(index),
            Some(item_type::COMPACTION) => checkpoints.push((index, meta.encrypted_content)),
            _ => {}
        }
    }
    let trigger = !trigger_positions.is_empty();
    let has_synthetic_checkpoint = checkpoints
        .iter()
        .any(|(_, value)| value.as_deref().is_some_and(|v| v.starts_with(MARKER)));
    if mode == Mode::Native && !has_synthetic_checkpoint {
        return Ok(Prepared {
            rewritten: None,
            summary: None,
            native_trigger: trigger,
        });
    }
    if trigger_positions
        .iter()
        .any(|index| *index + 1 != items.len())
    {
        return Err(Error::bad_request(
            "Codex compaction_trigger must be the final input item",
        ));
    }
    if !trigger && checkpoints.is_empty() {
        return Ok(Prepared {
            rewritten: None,
            summary: None,
            native_trigger: false,
        });
    }
    let mut checkpoints = checkpoints.iter().peekable();
    let mut hydrated = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        if let Some((_, value)) = checkpoints.next_if(|(i, _)| *i == index) {
            match value.as_deref().and_then(|v| v.strip_prefix(MARKER)) {
                Some(summary) => hydrated.push(hydrated_message(summary)?),
                None if mode == Mode::Native => hydrated.push(item.clone()),
                None => {
                    return Err(Error::bad_request(
                        "Unsupported opaque Codex compaction checkpoint",
                    ));
                }
            }
        } else if trigger && mode == Mode::Text && index + 1 == items.len() {
            continue;
        } else if mode == Mode::Text
            && item_meta(item).ok().is_some_and(|meta| {
                meta.kind.as_deref() == Some(item_type::REASONING)
                    && !meta.has_readable_reasoning
                    && (meta.has_encrypted_content
                        && meta
                            .encrypted_content
                            .as_deref()
                            .is_none_or(|value| !value.is_empty()))
            })
        {
            return Err(Error::bad_request(
                "Synthetic compaction cannot process opaque encrypted reasoning items",
            ));
        } else {
            hydrated.push(item.clone());
        }
    }
    if mode == Mode::Native {
        return Ok(Prepared {
            rewritten: Some(rebuild(fields, &hydrated, has_synthetic_checkpoint)?),
            summary: None,
            native_trigger: trigger,
        });
    }
    if !trigger {
        return Ok(Prepared {
            rewritten: Some(rebuild(fields, &hydrated, has_synthetic_checkpoint)?),
            summary: None,
            native_trigger: false,
        });
    }
    let model = fields
        .get(field::MODEL)
        .and_then(|value| serde_json::from_str::<String>(value.get()).ok())
        .or_else(|| effective_model.map(str::to_owned));
    if fields
        .get(field::PREVIOUS_RESPONSE_ID)
        .is_some_and(|v| v.get() != value::NULL)
        && !has_synthetic_checkpoint
    {
        return Err(Error::bad_request(super::FULL_HISTORY_REQUIRED));
    }
    let history = hydrated
        .into_iter()
        .filter(|item| {
            item_meta(item).ok().and_then(|meta| meta.kind).as_deref()
                != Some(item_type::ADDITIONAL_TOOLS)
        })
        .collect();
    let request = SummaryRequest {
        model,
        instructions: fields.get(field::INSTRUCTIONS).cloned(),
        reasoning: fields.get(field::REASONING).cloned(),
        max_output_tokens: fields.get(field::MAX_OUTPUT_TOKENS).cloned(),
        history,
        stream: fields
            .get(field::STREAM)
            .and_then(|v| serde_json::from_str::<bool>(v.get()).ok())
            .unwrap_or(false),
    };
    Ok(Prepared {
        rewritten: None,
        summary: Some(request),
        native_trigger: false,
    })
}

/// Detect `previous_response_id` references that require full-history replay.
/// Upstreams cannot resolve router IDs, and text compaction needs the input history.
pub(super) fn needs_full_history(bytes: &[u8], mode: Mode) -> Result<bool> {
    if !may_contain(bytes, field::PREVIOUS_RESPONSE_ID.as_bytes()) {
        return Ok(false);
    }
    let fields: std::collections::HashMap<String, &RawValue> =
        serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(previous) = fields.get(field::PREVIOUS_RESPONSE_ID) else {
        return Ok(false);
    };
    let previous = serde_json::from_str::<String>(previous.get()).ok();
    if previous
        .as_deref()
        .is_some_and(|id| id.starts_with(SYNTHETIC_RESPONSE_PREFIX))
    {
        return Ok(true);
    }
    if mode != Mode::Text || previous.is_none() {
        return Ok(false);
    }
    let Some(input) = fields.get(field::INPUT) else {
        return Ok(false);
    };
    if !input.get().trim_start().starts_with('[') {
        return Ok(false);
    }
    let items: Vec<&RawValue> = serde_json::from_str(input.get()).map_err(Error::bad_request)?;
    Ok(items
        .last()
        .and_then(|item| item_meta(item).ok())
        .is_some_and(|meta| meta.kind.as_deref() == Some(item_type::COMPACTION_TRIGGER)))
}

fn rebuild(
    mut fields: std::collections::HashMap<String, Box<RawValue>>,
    items: &[Box<RawValue>],
    strip_previous_response_id: bool,
) -> Result<Vec<u8>> {
    fields.insert(
        field::INPUT.into(),
        serde_json::value::to_raw_value(items).map_err(Error::bad_request)?,
    );
    if strip_previous_response_id {
        fields.remove(field::PREVIOUS_RESPONSE_ID);
    }
    serde_json::to_vec(&fields).map_err(Error::bad_request)
}

fn may_contain(bytes: &[u8], token: &[u8]) -> bool {
    crate::body::has_json_unicode_escape(bytes) || memchr::memmem::find(bytes, token).is_some()
}

fn hydrated_message(summary: &str) -> Result<Box<RawValue>> {
    let message = serde_json::json!({"type":item_type::MESSAGE,"role":role::USER,"content":[{"type":item_type::INPUT_TEXT,"text":format!("{NATIVE_SUMMARY_PREFIX}\n{summary}")}]});
    serde_json::value::to_raw_value(&message).map_err(Error::bad_request)
}

pub(super) fn is_router_checkpoint(content: Option<&RawValue>) -> bool {
    content
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
        .is_some_and(|text| text.starts_with(MARKER))
}

fn item_meta(raw: &RawValue) -> serde_json::Result<ItemMeta> {
    let fields: std::collections::HashMap<String, &RawValue> = serde_json::from_str(raw.get())?;
    let string = |name: &str| {
        fields.get(name).map_or(Ok(None), |value| {
            if value.get() == value::NULL {
                Ok(None)
            } else {
                serde_json::from_str::<String>(value.get()).map(Some)
            }
        })
    };
    Ok(ItemMeta {
        kind: string(field::TYPE).unwrap_or(None),
        encrypted_content: string(field::ENCRYPTED_CONTENT).unwrap_or(None),
        has_encrypted_content: fields
            .get(field::ENCRYPTED_CONTENT)
            .is_some_and(|value| value.get() != value::NULL),
        has_readable_reasoning: string(field::TYPE).ok().flatten().as_deref()
            == Some(item_type::REASONING)
            && [field::SUMMARY, field::CONTENT].iter().any(|key| {
                fields
                    .get(*key)
                    .and_then(|value| serde_json::from_str::<Vec<&RawValue>>(value.get()).ok())
                    .is_some_and(|parts| {
                        parts.iter().any(|part| {
                            #[derive(Deserialize)]
                            struct Text {
                                text: Option<String>,
                            }
                            serde_json::from_str::<Text>(part.get())
                                .ok()
                                .and_then(|part| part.text)
                                .is_some_and(|text| !text.trim().is_empty())
                        })
                    })
            }),
        call_id: string(field::CALL_ID).unwrap_or(None),
        role: string(field::ROLE).unwrap_or(None),
    })
}

pub(super) fn is_context_overflow(status: u16, body: &[u8]) -> bool {
    if status != axum::http::StatusCode::BAD_REQUEST.as_u16() {
        return false;
    }
    let Ok(error) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    if matches!(
        error.pointer(pointer::ERROR_CODE).and_then(Value::as_str),
        Some(error_code::CONTEXT_LENGTH_EXCEEDED | error_code::MAX_CONTEXT_LENGTH_EXCEEDED)
    ) {
        return true;
    }
    // Some Responses servers expose a numeric error code with these explicit diagnostics.
    error
        .pointer(pointer::ERROR_MESSAGE)
        .and_then(Value::as_str)
        .is_some_and(|message| {
            message.starts_with("Requested token count exceeds the model's maximum context length ")
                || (message.starts_with("The input (")
                    && message.contains(" tokens) is longer than the model's context length ("))
        })
}

pub(super) fn events(response: &Value, stream_id: Option<&Value>) -> Vec<Value> {
    let id = response.get(field::ID).cloned().unwrap_or(Value::Null);
    let output = response
        .get(field::OUTPUT)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut events = Vec::new();
    let mut seq = 0u64;
    let mut push = |kind: &str, mut data: Value| {
        if let Some(object) = data.as_object_mut() {
            object.insert(field::TYPE.into(), Value::String(kind.into()));
            object.insert(field::SEQUENCE_NUMBER.into(), Value::from(seq));
            if let Some(stream_id) = stream_id {
                object.insert(field::STREAM_ID.into(), stream_id.clone());
            }
        }
        seq += 1;
        events.push(data);
    };
    let mut created = response.clone();
    if let Some(obj) = created.as_object_mut() {
        obj.insert(
            field::STATUS.into(),
            Value::String(value::IN_PROGRESS.into()),
        );
        obj.insert(field::OUTPUT.into(), Value::Array(Vec::new()));
    }
    push(event::CREATED, serde_json::json!({"response":created}));
    for (index, item) in output.iter().enumerate() {
        push(
            event::OUTPUT_ITEM_ADDED,
            serde_json::json!({"output_index":index,"item":item,"response_id":id}),
        );
        push(
            event::OUTPUT_ITEM_DONE,
            serde_json::json!({"output_index":index,"item":item,"response_id":id}),
        );
    }
    push(event::COMPLETED, serde_json::json!({"response":response}));
    events
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRIGGER: &str = r#"{"type":"compaction_trigger"}"#;

    fn request(input: &str) -> Vec<u8> {
        format!(r#"{{"model":"test","stream":true,"instructions":"keep","input":[{input}]}}"#)
            .into_bytes()
    }

    fn completed(summary: &str) -> Vec<u8> {
        serde_json::json!({
            "id":"upstream-1", "status":"completed",
            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":summary}]}]
        }).to_string().into_bytes()
    }

    #[test]
    fn native_trigger_and_unknown_checkpoint_are_exact_passthrough() {
        let trigger = request(TRIGGER);
        let prepared = prepare(&trigger, Mode::Native, None).unwrap();
        assert_eq!(prepared.rewritten, None);
        assert!(prepared.native_trigger);

        let opaque = request(r#"{"type":"compaction","encrypted_content":"ciphertext"}"#);
        let prepared = prepare(&opaque, Mode::Native, None).unwrap();
        assert_eq!(prepared.rewritten, None);
        assert!(prepared.summary.is_none());

        let misplaced = request(&format!(r#"{TRIGGER},{{"type":"message","role":"user"}}"#));
        let prepared = prepare(&misplaced, Mode::Native, None).unwrap();
        assert_eq!(prepared.rewritten, None);
        assert!(prepared.native_trigger);

        let escaped = request(r#"{"type":"compaction\u005ftrigger"}"#);
        assert!(
            prepare(&escaped, Mode::Native, None)
                .unwrap()
                .native_trigger
        );
    }

    #[test]
    fn checkpoint_hydration_preserves_opaque_raw_history_and_fields() {
        let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
        let opaque = format!(r#"{{ "text": "\u96ea\n", "data": {deep} }}"#);
        let item = format!(r#"{{ "type": "message", "role": "user", "content": {opaque} }}"#);
        let bytes = format!(
            r#"{{"instructions":{opaque},"input":[{{"type":"compaction","encrypted_content":"model-router:compaction:v1:summary"}},{item}]}}"#
        );
        let native = prepare(bytes.as_bytes(), Mode::Native, None)
            .unwrap()
            .rewritten
            .unwrap();
        let fields: std::collections::HashMap<String, Box<RawValue>> =
            serde_json::from_slice(&native).unwrap();
        let items: Vec<Box<RawValue>> = serde_json::from_str(fields["input"].get()).unwrap();
        assert_eq!(items[1].get(), item);
        assert_eq!(fields["instructions"].get(), opaque);

        let bytes = format!(
            r#"{{"instructions":{opaque},"reasoning":{opaque},"max_output_tokens":512,"input":[{item},{{"type":"compaction_trigger"}}]}}"#
        );
        let summary = prepare(bytes.as_bytes(), Mode::Text, None)
            .unwrap()
            .summary
            .unwrap();
        assert_eq!(summary.instructions.unwrap().get(), opaque);
        assert_eq!(summary.reasoning.unwrap().get(), opaque);
        assert_eq!(summary.max_output_tokens.unwrap().get(), "512");
        assert_eq!(summary.history[0].get(), item);
    }

    #[test]
    fn synthetic_compaction_hydrates_repeated_checkpoints_and_switches_to_native() {
        let first = request(&format!(
            r#"{{"type":"message","role":"user","content":"work"}},{TRIGGER}"#
        ));
        let prepared = prepare(&first, Mode::Text, None).unwrap();
        let summary = prepared.summary.unwrap();
        assert!(summary.stream);
        let response = summary.finish(&completed("remember the work")).unwrap();
        let checkpoint = response["output"][0].clone();
        let second = serde_json::json!({
            "model":"test", "input":[checkpoint, {"type":"message","role":"user","content":"continue"}, {"type":"compaction_trigger"}]
        }).to_string().into_bytes();
        let prepared = prepare(&second, Mode::Text, None).unwrap();
        let body: Value =
            serde_json::from_slice(&prepared.summary.unwrap().body().unwrap()).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["role"], "user");
        assert!(
            input[0]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("remember the work")
        );

        let native = prepare(&second, Mode::Native, None).unwrap();
        let rewritten: Value = serde_json::from_slice(&native.rewritten.unwrap()).unwrap();
        assert_eq!(rewritten["model"], "test");
        assert_eq!(rewritten["input"][0]["type"], "message");
        let resumed = rewritten["input"][0]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(resumed.starts_with("Another language model started to solve this problem"));
        assert_eq!(rewritten["input"][2]["type"], "compaction_trigger");
    }

    #[test]
    fn text_mode_rejects_unrecognized_opaque_checkpoint() {
        let opaque = request(r#"{"type":"compaction","encrypted_content":"ciphertext"}"#);
        assert!(prepare(&opaque, Mode::Text, None).is_err());
    }

    #[test]
    fn interleaved_checkpoints_preserve_order_and_opaque_content() {
        let input = serde_json::json!([
            {"type":"compaction","encrypted_content":"model-router:compaction:v1:first"},
            {"type":"message","role":"user","content":"between"},
            {"type":"compaction","encrypted_content":"opaque"},
            {"type":"compaction","encrypted_content":null},
            {"type":"compaction"},
            {"type":"compaction","encrypted_content":"model-router:compaction:v1:second"},
            {"type":"message","role":"user","content":"after"}
        ]);
        let bytes = serde_json::json!({"input":input}).to_string();
        let rewritten = prepare(bytes.as_bytes(), Mode::Native, None)
            .unwrap()
            .rewritten
            .unwrap();
        let output: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(output["input"].as_array().unwrap().len(), 7);
        for index in [1, 2, 3, 4, 6] {
            assert_eq!(output["input"][index], input[index]);
        }
        for (index, summary) in [(0, "first"), (5, "second")] {
            assert!(
                output["input"][index]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .ends_with(summary)
            );
        }
        for index in [2, 3, 4] {
            let bytes = serde_json::json!({"input":[input[0], input[index], input[5]]}).to_string();
            assert!(prepare(bytes.as_bytes(), Mode::Text, None).is_err());
        }
    }

    #[test]
    fn summary_drops_additional_tool_declarations_and_rejects_opaque_reasoning() {
        let declaration = r#"{"type":"additional_tools","tools":[{"name":"x"}]}"#;
        let native_bytes = request(&format!("{declaration},{TRIGGER}"));
        assert_eq!(
            prepare(&native_bytes, Mode::Native, None)
                .unwrap()
                .rewritten,
            None
        );

        let bytes = request(&format!(
            r#"{{"type":"additional_tools","tools":[{{"name":"x"}}]}},{{"type":"message","role":"user","content":"do work"}},{TRIGGER}"#
        ));
        let prepared = prepare(&bytes, Mode::Text, None).unwrap();
        let body: Value =
            serde_json::from_slice(&prepared.summary.unwrap().body().unwrap()).unwrap();
        assert_eq!(body["input"].as_array().unwrap().len(), 2);
        assert_eq!(body["input"][0]["role"], "user");
        assert_eq!(body["input"][1]["content"][0]["text"], NATIVE_PROMPT);

        let reasoning = request(&format!(
            r#"{{"type":"reasoning","encrypted_content":"opaque"}},{TRIGGER}"#
        ));
        assert!(prepare(&reasoning, Mode::Text, None).is_err());

        let readable = request(&format!(
            r#"{{"type":"reasoning","encrypted_content":"provider-owned","summary":[{{"type":"summary_text","text":"The result is 45"}}]}},{TRIGGER}"#
        ));
        let summary = prepare(&readable, Mode::Text, None)
            .unwrap()
            .summary
            .unwrap();
        let body: Value = serde_json::from_slice(&summary.body().unwrap()).unwrap();
        assert_eq!(body["input"][0]["encrypted_content"], "provider-owned");
        assert_eq!(body["input"][0]["summary"][0]["text"], "The result is 45");
    }

    #[test]
    fn ordinary_json_escapes_skip_compaction_inspection() {
        let bytes = br#"{"input":[{"type":"message","content":"\n\r\t\b\f\"\\\/"}]}"#;
        serde_json::from_slice::<Value>(bytes).unwrap();
        assert!(!may_contain(bytes, b"compaction"));
        assert!(!may_contain(bytes, b"previous_response_id"));
        let prepared = prepare(bytes, Mode::Native, None).unwrap();
        assert!(prepared.rewritten.is_none());
        assert!(prepared.summary.is_none());
        assert!(!prepared.native_trigger);
        assert!(!needs_full_history(bytes, Mode::Native).unwrap());
    }

    #[test]
    fn escaped_compaction_fields_and_explicit_overflow_diagnostics_are_recognized() {
        let bytes = br#"{"model":"test","input":[{"type":"comp\u0061ction_trigger"}]}"#;
        assert!(prepare(bytes, Mode::Text, None).unwrap().summary.is_some());
        let replay = br#"{"previous_response_\u0069d":"resp_model_router_1","input":[]}"#;
        assert!(needs_full_history(replay, Mode::Native).unwrap());
        for message in [
            "The input (100 tokens) is longer than the model's context length (50 tokens).",
            "Requested token count exceeds the model's maximum context length of 50 tokens.",
        ] {
            let error = serde_json::json!({"error":{"code":400,"message":message}}).to_string();
            assert!(is_context_overflow(400, error.as_bytes()));
            assert!(!is_context_overflow(500, error.as_bytes()));
        }
        assert!(!is_context_overflow(
            400,
            br#"{"error":{"message":"Invalid input"}}"#
        ));
    }

    #[test]
    fn text_compaction_rejects_previous_response_id_without_synthetic_checkpoint() {
        let bytes = serde_json::json!({
            "model":"test", "previous_response_id":"upstream-1",
            "input":[{"type":"message","role":"user","content":"partial"},{"type":"compaction_trigger"}]
        }).to_string();
        assert!(prepare(bytes.as_bytes(), Mode::Text, None).is_err());
    }

    #[test]
    fn synthetic_response_ids_and_text_compaction_require_replay() {
        let id = serde_json::json!({"previous_response_id":"resp_model_router_12","input":[]})
            .to_string();
        assert!(needs_full_history(id.as_bytes(), Mode::Native).unwrap());
        let trigger = serde_json::json!({"previous_response_id":"upstream-id","input":[{"type":"compaction_trigger"}]}).to_string();
        assert!(needs_full_history(trigger.as_bytes(), Mode::Text).unwrap());
        assert!(!needs_full_history(trigger.as_bytes(), Mode::Native).unwrap());
    }

    #[test]
    fn replay_inspection_preserves_opaque_history_depth() {
        let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
        let input = format!(
            r#"{{"previous_response_id":"upstream","input":[{{"type":"message","content":{deep}}},{TRIGGER}]}}"#
        );
        assert!(needs_full_history(input.as_bytes(), Mode::Text).unwrap());
    }

    #[test]
    fn only_completed_nonempty_nonrefused_text_summaries_are_accepted() {
        let request = prepare(&request(TRIGGER), Mode::Text, None)
            .unwrap()
            .summary
            .unwrap();
        for bytes in [
            br#"{"status":"incomplete","output":[]}"#.as_slice(),
            br#"{"status":"completed","output":[]}"#.as_slice(),
            br#"{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"refusal","refusal":"no"}]}]}"#.as_slice(),
            br#"{"status":"completed","output":[{"type":"function_call","call_id":"c"}]}"#.as_slice(),
        ] {
            assert!(request.finish(bytes).is_err());
        }
        assert!(request.finish(&completed("summary")).is_ok());
    }

    #[test]
    fn trim_removes_oldest_call_and_matching_result_but_keeps_latest_user_segment() {
        let bytes = br#"{"model":"test","input":[{"type":"function_call","call_id":"c1"},{"type":"function_call_output","call_id":"c1","output":"done"},{"type":"message","role":"user","content":"older"},{"type":"message","role":"user","content":"latest"},{"type":"compaction_trigger"}]}"#;
        let mut summary = prepare(bytes, Mode::Text, None).unwrap().summary.unwrap();
        assert!(summary.trim_oldest());
        let body: Value = serde_json::from_slice(&summary.body().unwrap()).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["content"], "older");
        assert_eq!(input[1]["content"], "latest");
        assert!(summary.trim_oldest());
        assert!(!summary.trim_oldest());
    }
}
