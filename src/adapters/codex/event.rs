use serde_json::Value;

use crate::protocol::{field, value};

pub(super) const CREATE: &str = "response.create";
pub(super) const CREATED: &str = "response.created";
pub(super) const COMPLETED: &str = "response.completed";
pub(super) const IN_PROGRESS: &str = "response.in_progress";
pub(super) const FAILED: &str = "response.failed";
pub(super) const INCOMPLETE: &str = "response.incomplete";
pub(super) const OUTPUT_ITEM_ADDED: &str = "response.output_item.added";
pub(super) const OUTPUT_ITEM_DONE: &str = "response.output_item.done";

pub(super) fn compaction_sequence(response: &Value, stream_id: Option<&Value>) -> Vec<Value> {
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
    push(CREATED, serde_json::json!({"response":created}));
    for (index, item) in output.iter().enumerate() {
        push(
            OUTPUT_ITEM_ADDED,
            serde_json::json!({"output_index":index,"item":item,"response_id":id}),
        );
        push(
            OUTPUT_ITEM_DONE,
            serde_json::json!({"output_index":index,"item":item,"response_id":id}),
        );
    }
    push(COMPLETED, serde_json::json!({"response":response}));
    events
}
