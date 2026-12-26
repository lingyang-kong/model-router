use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use super::{
    RequestPlan, error_code, event,
    tools::{Object, array, encode, text},
};
use crate::error::{Error, Result};
use crate::protocol::{field, item_type, pointer, role, value};

const MARKER: &str = "model-router:compaction:v1:";
const SYNTHETIC_RESPONSE_PREFIX: &str = "resp_model_router_";
const NATIVE_PROMPT: &str = include_str!(concat!(env!("CODEX_PROMPTS_DIR"), "/compact_prompt.txt"));
const NATIVE_SUMMARY_PREFIX: &str =
    include_str!(concat!(env!("CODEX_PROMPTS_DIR"), "/summary_prefix.txt"));
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Copy, Clone, PartialEq)]
pub(super) enum Mode {
    Native,
    Text,
}

#[derive(Default)]
struct ItemMeta {
    kind: Option<String>,
    checkpoint: Option<String>,
    opaque_reasoning: bool,
    call_id: Option<String>,
    role: Option<String>,
}

#[derive(Serialize)]
#[serde(transparent)]
struct HistoryItem {
    raw: Box<RawValue>,
    #[serde(skip)]
    meta: ItemMeta,
}

pub(super) struct SummaryRequest {
    pub(super) model: Option<String>,
    instructions: Option<Box<RawValue>>,
    reasoning: Option<Box<RawValue>>,
    max_output_tokens: Option<Box<RawValue>>,
    history: Vec<HistoryItem>,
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

fn user_message(text: &str) -> Result<Box<RawValue>> {
    encode(&serde_json::json!({
        "type": item_type::MESSAGE,
        "role": role::USER,
        "content": [{"type": item_type::INPUT_TEXT, "text": text}]
    }))
}

impl SummaryRequest {
    pub(super) fn body(&self) -> Result<Vec<u8>> {
        let mut input: Vec<&RawValue> = self.history.iter().map(|item| item.raw.as_ref()).collect();
        let prompt = user_message(NATIVE_PROMPT)?;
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

    pub(super) fn trim_oldest(&mut self) -> bool {
        let last_user = self
            .history
            .iter()
            .rposition(|item| item.meta.role.as_deref() == Some(role::USER))
            .unwrap_or_else(|| self.history.len().saturating_sub(1));
        let Some(candidate) = self.history[..last_user].iter().position(|item| {
            !matches!(
                item.meta.role.as_deref(),
                Some(role::SYSTEM | role::DEVELOPER)
            ) && item.meta.kind.as_deref() != Some(item_type::INSTRUCTIONS)
        }) else {
            return false;
        };
        if let Some(id) = self.history[candidate].meta.call_id.clone() {
            let paired = |item: &HistoryItem| item.meta.call_id.as_ref() == Some(&id);
            if self.history[last_user..].iter().any(paired) {
                return false;
            }
            self.history
                .extract_if(candidate..last_user, |item| paired(item))
                .for_each(drop);
        } else {
            self.history.remove(candidate);
        }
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

fn may_contain(bytes: &[u8], token: &[u8]) -> bool {
    crate::body::has_json_unicode_escape(bytes) || memchr::memmem::find(bytes, token).is_some()
}

pub(super) fn checkpoint(content: Option<&RawValue>) -> Option<String> {
    content
        .and_then(text)?
        .strip_prefix(MARKER)
        .map(str::to_owned)
}

fn readable_reasoning(fields: &Object<'_>) -> bool {
    #[derive(Deserialize)]
    struct Text {
        text: Option<String>,
    }
    [field::SUMMARY, field::CONTENT].into_iter().any(|key| {
        fields
            .get(key)
            .and_then(|value| serde_json::from_str::<Vec<&RawValue>>(value.get()).ok())
            .is_some_and(|parts| {
                parts.iter().any(|part| {
                    serde_json::from_str::<Text>(part.get())
                        .ok()
                        .and_then(|part| part.text)
                        .is_some_and(|text| !text.trim().is_empty())
                })
            })
    })
}

fn item_meta(raw: &RawValue) -> serde_json::Result<ItemMeta> {
    let fields: Object<'_> = serde_json::from_str(raw.get())?;
    let string = |name: &str| fields.get(name).copied().and_then(text);
    let kind = string(field::TYPE);
    let encrypted = fields.get(field::ENCRYPTED_CONTENT).copied();
    let checkpoint = match kind.as_deref() {
        Some(item_type::COMPACTION) => checkpoint(encrypted),
        _ => None,
    };
    let opaque_reasoning = kind.as_deref() == Some(item_type::REASONING)
        && encrypted.is_some_and(|value| !matches!(value.get(), value::NULL | "\"\""))
        && !readable_reasoning(&fields);
    Ok(ItemMeta {
        kind,
        checkpoint,
        opaque_reasoning,
        call_id: string(field::CALL_ID),
        role: string(field::ROLE),
    })
}

pub(super) fn prepare(
    bytes: &[u8],
    mode: Mode,
    effective_model: Option<&str>,
) -> Result<RequestPlan> {
    let has_compaction = may_contain(bytes, item_type::COMPACTION.as_bytes());
    if !has_compaction && !may_contain(bytes, field::PREVIOUS_RESPONSE_ID.as_bytes()) {
        return Ok(RequestPlan::Forward(None));
    }
    let mut fields: Object<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let previous = fields.get(field::PREVIOUS_RESPONSE_ID).copied();
    let previous_id = previous.and_then(text);
    let input = if has_compaction {
        array(fields.get(field::INPUT).copied())?.unwrap_or_default()
    } else {
        Vec::new()
    };

    let mut misplaced = false;
    let mut final_trigger = false;
    let mut hydrate = false;
    let mut items = Vec::with_capacity(input.len());
    for (index, &raw) in input.iter().enumerate() {
        let meta = item_meta(raw).unwrap_or_default();
        match meta.kind.as_deref() {
            Some(item_type::COMPACTION_TRIGGER) if index + 1 == input.len() => final_trigger = true,
            Some(item_type::COMPACTION_TRIGGER) => misplaced = true,
            Some(item_type::COMPACTION) => hydrate |= meta.checkpoint.is_some(),
            _ => {}
        }
        items.push((raw, meta));
    }
    let summarize = final_trigger && mode == Mode::Text;
    let replay = previous_id
        .as_deref()
        .is_some_and(|id| summarize || id.starts_with(SYNTHETIC_RESPONSE_PREFIX));
    if misplaced && (hydrate || (mode == Mode::Text && !replay)) {
        return Err(Error::bad_request(
            "Codex compaction_trigger must be the final input item",
        ));
    }
    if replay {
        return Ok(RequestPlan::Replay(super::FULL_HISTORY_REQUIRED));
    }
    if !summarize && !hydrate {
        return Ok(RequestPlan::Forward(None));
    }

    let mut history = Vec::with_capacity(items.len());
    for (raw, meta) in items {
        if let Some(summary) = meta.checkpoint {
            history.push(HistoryItem {
                raw: user_message(&format!("{NATIVE_SUMMARY_PREFIX}\n{summary}"))?,
                meta: ItemMeta {
                    role: Some(role::USER.into()),
                    ..Default::default()
                },
            });
            continue;
        }
        if summarize {
            match meta.kind.as_deref() {
                Some(item_type::COMPACTION) => {
                    return Err(Error::bad_request(
                        "Unsupported opaque Codex compaction checkpoint",
                    ));
                }
                Some(item_type::COMPACTION_TRIGGER | item_type::ADDITIONAL_TOOLS) => continue,
                Some(item_type::REASONING) if meta.opaque_reasoning => {
                    return Err(Error::bad_request(
                        "Synthetic compaction cannot process opaque encrypted reasoning items",
                    ));
                }
                _ => {}
            }
        }
        history.push(HistoryItem {
            raw: raw.to_owned(),
            meta,
        });
    }
    if !summarize {
        let input = encode(&history)?;
        fields.insert(field::INPUT.into(), &input);
        fields.remove(field::PREVIOUS_RESPONSE_ID);
        return serde_json::to_vec(&fields)
            .map(|bytes| RequestPlan::Forward(Some(bytes)))
            .map_err(Error::bad_request);
    }
    if previous.is_some_and(|v| v.get() != value::NULL) && !hydrate {
        return Err(Error::bad_request(super::FULL_HISTORY_REQUIRED));
    }
    let owned = |key: &str| fields.get(key).map(|raw| (*raw).to_owned());
    Ok(RequestPlan::Summary(SummaryRequest {
        model: fields
            .get(field::MODEL)
            .copied()
            .and_then(text)
            .or_else(|| effective_model.map(str::to_owned)),
        instructions: owned(field::INSTRUCTIONS),
        reasoning: owned(field::REASONING),
        max_output_tokens: owned(field::MAX_OUTPUT_TOKENS),
        history,
        stream: fields
            .get(field::STREAM)
            .is_some_and(|raw| raw.get() == "true"),
    }))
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

    fn forward(bytes: &[u8], mode: Mode) -> Option<Vec<u8>> {
        match prepare(bytes, mode, None).unwrap() {
            RequestPlan::Forward(rewritten) => rewritten,
            _ => panic!("expected forward plan"),
        }
    }

    fn summary_plan(bytes: &[u8]) -> SummaryRequest {
        match prepare(bytes, Mode::Text, None).unwrap() {
            RequestPlan::Summary(summary) => summary,
            _ => panic!("expected summary plan"),
        }
    }

    #[test]
    fn native_trigger_and_unknown_checkpoint_are_exact_passthrough() {
        let trigger = request(TRIGGER);
        assert_eq!(forward(&trigger, Mode::Native), None);

        let opaque = request(r#"{"type":"compaction","encrypted_content":"ciphertext"}"#);
        assert_eq!(forward(&opaque, Mode::Native), None);
        assert_eq!(forward(&opaque, Mode::Text), None);

        let misplaced = request(&format!(r#"{TRIGGER},{{"type":"message","role":"user"}}"#));
        assert_eq!(forward(&misplaced, Mode::Native), None);
        assert!(prepare(&misplaced, Mode::Text, None).is_err());

        let escaped = request(r#"{"type":"compaction\u005ftrigger"}"#);
        assert_eq!(forward(&escaped, Mode::Native), None);
    }

    #[test]
    fn checkpoint_hydration_preserves_opaque_raw_history_and_fields() {
        let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
        let opaque = format!(r#"{{ "text": "\u96ea\n", "data": {deep} }}"#);
        let item = format!(r#"{{ "type": "message", "role": "user", "content": {opaque} }}"#);
        let bytes = format!(
            r#"{{"instructions":{opaque},"input":[{{"type":"compaction","encrypted_content":"model-router:compaction:v1:summary"}},{item}]}}"#
        );
        let native = forward(bytes.as_bytes(), Mode::Native).unwrap();
        let fields: std::collections::HashMap<String, Box<RawValue>> =
            serde_json::from_slice(&native).unwrap();
        let items: Vec<Box<RawValue>> = serde_json::from_str(fields["input"].get()).unwrap();
        assert_eq!(items[1].get(), item);
        assert_eq!(fields["instructions"].get(), opaque);

        let bytes = format!(
            r#"{{"instructions":{opaque},"reasoning":{opaque},"max_output_tokens":512,"input":[{item},{{"type":"compaction_trigger"}}]}}"#
        );
        let summary = summary_plan(bytes.as_bytes());
        assert_eq!(summary.instructions.unwrap().get(), opaque);
        assert_eq!(summary.reasoning.unwrap().get(), opaque);
        assert_eq!(summary.max_output_tokens.unwrap().get(), "512");
        assert_eq!(summary.history[0].raw.get(), item);
    }

    #[test]
    fn synthetic_compaction_hydrates_repeated_checkpoints_and_switches_to_native() {
        let first = request(&format!(
            r#"{{"type":"message","role":"user","content":"work"}},{TRIGGER}"#
        ));
        let summary = summary_plan(&first);
        assert!(summary.stream);
        let response = summary.finish(&completed("remember the work")).unwrap();
        let checkpoint = response["output"][0].clone();
        let second = serde_json::json!({
            "model":"test", "input":[checkpoint, {"type":"message","role":"user","content":"continue"}, {"type":"compaction_trigger"}]
        }).to_string().into_bytes();
        let body: Value = serde_json::from_slice(&summary_plan(&second).body().unwrap()).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["role"], "user");
        assert!(
            input[0]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("remember the work")
        );

        let rewritten: Value =
            serde_json::from_slice(&forward(&second, Mode::Native).unwrap()).unwrap();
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
        let opaque = request(&format!(
            r#"{{"type":"compaction","encrypted_content":"ciphertext"}},{TRIGGER}"#
        ));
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
        let rewritten = forward(bytes.as_bytes(), Mode::Native).unwrap();
        assert_eq!(forward(bytes.as_bytes(), Mode::Text).unwrap(), rewritten);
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
            let bytes =
                serde_json::json!({"input":[input[0], input[index], input[5], {"type":"compaction_trigger"}]})
                    .to_string();
            assert!(prepare(bytes.as_bytes(), Mode::Text, None).is_err());
        }
    }

    #[test]
    fn summary_drops_additional_tool_declarations_and_rejects_opaque_reasoning() {
        let declaration = r#"{"type":"additional_tools","tools":[{"name":"x"}]}"#;
        let native_bytes = request(&format!("{declaration},{TRIGGER}"));
        assert_eq!(forward(&native_bytes, Mode::Native), None);

        let bytes = request(&format!(
            r#"{{"type":"additional_tools","tools":[{{"name":"x"}}]}},{{"type":"message","role":"user","content":"do work"}},{TRIGGER}"#
        ));
        let body: Value = serde_json::from_slice(&summary_plan(&bytes).body().unwrap()).unwrap();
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
        let summary = summary_plan(&readable);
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
        assert_eq!(forward(bytes, Mode::Native), None);
    }

    #[test]
    fn escaped_compaction_fields_and_explicit_overflow_diagnostics_are_recognized() {
        let bytes = br#"{"model":"test","input":[{"type":"comp\u0061ction_trigger"}]}"#;
        assert!(matches!(
            prepare(bytes, Mode::Text, None),
            Ok(RequestPlan::Summary(_))
        ));
        let replay = br#"{"previous_response_\u0069d":"resp_model_router_1","input":[]}"#;
        assert!(matches!(
            prepare(replay, Mode::Native, None),
            Ok(RequestPlan::Replay(_))
        ));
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
    fn synthetic_response_ids_and_text_compaction_require_replay() {
        let synthetic = br#"{"previous_response_id":"resp_model_router_12"}"#;
        let upstream = br#"{"previous_response_id":"upstream-id"}"#;
        for mode in [Mode::Native, Mode::Text] {
            assert!(matches!(
                prepare(synthetic, mode, None),
                Ok(RequestPlan::Replay(_))
            ));
            assert_eq!(forward(upstream, mode), None);
        }

        let trigger =
            br#"{"previous_response_id":"upstream-id","input":[{"type":"compaction_trigger"}]}"#;
        assert!(matches!(
            prepare(trigger, Mode::Text, None),
            Ok(RequestPlan::Replay(_))
        ));
        assert_eq!(forward(trigger, Mode::Native), None);
    }

    #[test]
    fn replay_inspection_preserves_opaque_history_depth() {
        let deep = format!("{}0{}", "[".repeat(1000), "]".repeat(1000));
        let input = format!(
            r#"{{"previous_response_id":"upstream","input":[{{"type":"message","content":{deep}}},{TRIGGER}]}}"#
        );
        assert!(matches!(
            prepare(input.as_bytes(), Mode::Text, None),
            Ok(RequestPlan::Replay(_))
        ));
    }

    #[test]
    fn only_completed_nonempty_nonrefused_text_summaries_are_accepted() {
        let request = summary_plan(&request(TRIGGER));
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
        let mut summary = summary_plan(bytes);
        assert!(summary.trim_oldest());
        let body: Value = serde_json::from_slice(&summary.body().unwrap()).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["content"], "older");
        assert_eq!(input[1]["content"], "latest");
        assert!(summary.trim_oldest());
        assert!(!summary.trim_oldest());
    }

    #[test]
    fn trim_protects_instructions_and_calls_spanning_a_hydrated_user_message() {
        let bytes = br#"{"input":[
            {"role":"developer","content":"keep"},
            {"type":"instructions"},
            {"type":"function_call","call_id":"c1"},
            {"type":"compaction","encrypted_content":"model-router:compaction:v1:latest"},
            {"type":"function_call_output","call_id":"c1"},
            {"role":"assistant","content":"done"},
            {"type":"compaction_trigger"}
        ]}"#;
        let mut summary = summary_plan(bytes);
        assert!(!summary.trim_oldest());
        assert_eq!(summary.history.len(), 6);
    }
}
