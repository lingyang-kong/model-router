use crate::protocol::{field, value};
use serde_json::Value;

const GPT_IDENTITY_PREFIX: &str = "GPT-";
const IDENTITY_OPENINGS: [&str; 3] = [
    "You are ",
    "You are Codex, an agent based on ",
    "You are Codex, a coding agent based on ",
];
const TOOL_MODE: &str = "tool_mode";
const INSTRUCTIONS_TEMPLATE_PATH: &str = "/model_messages/instructions_template";

pub(crate) fn adapt_tool_instructions(row: &mut Value) {
    // Code mode can fall back to direct tools, and an omitted mode uses client settings.
    if row.get(TOOL_MODE).and_then(Value::as_str) == Some("code_mode_only") {
        return;
    }

    const CODE_MODE_BATCHING: &str = "- Batch independent searches and reads in one functions.exec using await Promise.allSettled([...]); inspect every result.";
    const CODE_MODE_PARALLELISM: &str =
        "- When calling `functions.exec`, parallelize independent tool calls by awaiting Promises.";
    const TOOL_NEUTRAL_BATCHING: &str =
        "- Batch independent searches and reads. Inspect every result.";
    const TOOL_NEUTRAL_PARALLELISM: &str = "- Parallelize independent tool calls.";

    for path in ["/base_instructions", INSTRUCTIONS_TEMPLATE_PATH] {
        let Some(Value::String(text)) = row.pointer_mut(path) else {
            continue;
        };
        if !text.contains("functions.exec") {
            continue;
        }
        let mut instructions = String::with_capacity(text.len());
        for line in text.split_inclusive('\n') {
            if let Some(rest) = line.strip_prefix(CODE_MODE_BATCHING) {
                instructions.push_str(TOOL_NEUTRAL_BATCHING);
                instructions.push_str(rest);
            } else if let Some(rest) = line.strip_prefix(CODE_MODE_PARALLELISM) {
                instructions.push_str(TOOL_NEUTRAL_PARALLELISM);
                instructions.push_str(rest);
            } else {
                instructions.push_str(line);
            }
        }
        *text = instructions;
    }
}

pub(crate) fn rewrite_inherited_instructions(
    model: &mut Value,
    local_native_model: Option<&Value>,
) {
    if local_native_model
        .and_then(|local| local.get(field::BASE_INSTRUCTIONS))
        .is_none()
        && let Some(text) = model.get(field::BASE_INSTRUCTIONS).and_then(Value::as_str)
        && let Some(rewritten) = rewrite_identity(text, model)
    {
        model[field::BASE_INSTRUCTIONS] = Value::String(rewritten);
    }
    let explicit = local_native_model
        .and_then(|local| local.get(field::MODEL_MESSAGES))
        .and_then(|messages| messages.get(field::INSTRUCTIONS_TEMPLATE))
        .is_some();
    if !explicit
        && let Some(text) = model
            .pointer(INSTRUCTIONS_TEMPLATE_PATH)
            .and_then(Value::as_str)
        && let Some(rewritten) = rewrite_identity(text, model)
    {
        model[field::MODEL_MESSAGES][field::INSTRUCTIONS_TEMPLATE] = Value::String(rewritten);
    }
}

fn rewrite_identity(template: &str, model: &Value) -> Option<String> {
    let opening = IDENTITY_OPENINGS.iter().find(|opening| {
        template
            .strip_prefix(**opening)
            .is_some_and(|text| text.starts_with(GPT_IDENTITY_PREFIX))
    })?;
    let start = opening.len();
    let token = template[start..].split(char::is_whitespace).next()?;
    let name = token.trim_end_matches(|ch: char| {
        ch.is_ascii_punctuation() || matches!(ch, '’' | '”' | '»' | '…' | '—' | '–')
    });
    if name.len() <= GPT_IDENTITY_PREFIX.len() {
        return None;
    }
    let punctuation = &token[name.len()..];
    let punctuation = if punctuation.is_empty() {
        ","
    } else {
        punctuation
    };
    let suffix = &template[start + token.len()..];
    Some(format!(
        "{}{}, not GPT{punctuation}{suffix}",
        &template[..start],
        model
            .get(field::DISPLAY_NAME)
            .and_then(Value::as_str)
            .or_else(|| model.get(field::SLUG).and_then(Value::as_str))
            .unwrap_or(value::MODEL),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inherited_gpt_openings_are_rewritten_and_local_native_openings_stay_verbatim() {
        let mut row = json!({"display_name":"local","base_instructions":"You are Codex, an agent based on GPT-6. Keep going.","model_messages":{"instructions_template":"You are Codex, a coding agent based on GPT-6. Continue."}});
        rewrite_inherited_instructions(&mut row, None);
        assert_eq!(
            row["base_instructions"],
            "You are Codex, an agent based on local, not GPT. Keep going."
        );
        assert_eq!(
            row["model_messages"]["instructions_template"],
            "You are Codex, a coding agent based on local, not GPT. Continue."
        );

        let local = json!({"model_messages":{"instructions_template":"leave exactly"}});
        row["model_messages"]["instructions_template"] = json!("leave exactly");
        rewrite_inherited_instructions(&mut row, Some(&local));
        assert_eq!(
            row["model_messages"]["instructions_template"],
            "leave exactly"
        );
    }

    #[test]
    fn identity_rewrite_consumes_model_suffixes_and_preserves_punctuation() {
        for name in [
            "GPT-4o",
            "GPT-4o-mini",
            "GPT-4.1",
            "GPT-6-luna",
            "GPT-4.beta",
            "GPT-4/vendor:variant",
        ] {
            for punctuation in [
                ".",
                ". Keep going.",
                "...",
                ",",
                ":",
                ";",
                "?!",
                ".\"",
                ".)",
                ".”",
            ] {
                let original = format!("You are {name}{punctuation}");
                assert_eq!(
                    rewrite_identity(&original, &json!({"display_name": "local"})),
                    Some(format!("You are local, not GPT{punctuation}"))
                );
            }
        }
    }

    #[test]
    fn identity_rewrite_separates_following_prose() {
        assert_eq!(
            rewrite_identity("You are GPT-4o", &json!({"display_name": "local"})),
            Some("You are local, not GPT,".into())
        );
        for whitespace in [" ", "\n", "\t"] {
            assert_eq!(
                rewrite_identity(
                    &format!("You are GPT-4o{whitespace}trained to code."),
                    &json!({"display_name": "local"}),
                ),
                Some(format!(
                    "You are local, not GPT,{whitespace}trained to code."
                ))
            );
        }
    }

    #[test]
    fn ordinary_prose_mentioning_a_model_is_left_verbatim() {
        let text = "You are Codex. Compare GPT-4.";
        let mut row = json!({"display_name":"local","base_instructions":text});
        rewrite_inherited_instructions(&mut row, None);
        assert_eq!(row["base_instructions"], text);
    }
}
