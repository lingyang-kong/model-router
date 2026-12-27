use serde_json::{Map, Value};

use super::CatalogFormat;
use super::format::{self, CatalogLayout};
use crate::capabilities::Capabilities;
use crate::protocol::{field, value};
use crate::provider::Provider;

const TOOL_MODE: &str = "tool_mode";
fn rename_reasoning_levels(value: Option<&mut Value>, from: &str, to: &str) {
    if let Some(Value::Array(levels)) = value {
        for level in levels {
            if let Value::Object(fields) = level {
                format::rename_field(fields, from, to);
            }
        }
    }
}

pub(super) fn postprocess_settings(fields: &mut Map<String, Value>) {
    rename_reasoning_levels(
        fields.get_mut(field::SUPPORTED_REASONING_LEVELS),
        field::LEVEL,
        field::EFFORT,
    );
}

pub(super) fn postprocess_shared_metadata(fields: &mut Map<String, Value>) {
    rename_reasoning_levels(
        fields.get_mut(field::REASONING_LEVELS),
        field::EFFORT,
        field::LEVEL,
    );
}

pub(super) fn apply_context_window(result: &mut Value, source: CatalogFormat, model: &Value) {
    if let Some(context) = source.context_window(model) {
        let fields = result
            .as_object_mut()
            .expect("catalog projections produce model objects");
        fields.remove(field::CONTEXT_WINDOW);
        fields.insert(field::MAX_CONTEXT_WINDOW.into(), context.clone());
    }
}

pub(crate) fn apply_configured_tool_mode(
    row: &mut Value,
    provider: &Provider,
    id: &str,
    source: CatalogFormat,
) {
    let model_mode = provider
        .models
        .get(id)
        .and_then(|model| model.codex_tool_mode.as_ref());
    let default_mode = provider
        .defaults
        .codex_tool_mode
        .as_ref()
        .filter(|_| source != CatalogFormat::Codex || row.get(TOOL_MODE).is_none());
    if let Some(mode) = model_mode.or(default_mode) {
        row[TOOL_MODE] = Value::String(mode.as_str().to_owned());
    }
}

pub(super) const CATALOG: CatalogLayout = CatalogLayout {
    models: field::MODELS,
    id: field::SLUG,
};

pub(super) fn apply_capabilities(model: &mut Value, capabilities: &Capabilities) {
    for (fact, field) in [
        (capabilities.responses_lite, field::USE_RESPONSES_LITE),
        (capabilities.tool_search, field::SUPPORTS_SEARCH_TOOL),
        (
            capabilities.image_detail_original,
            field::SUPPORTS_IMAGE_DETAIL_ORIGINAL,
        ),
        (
            capabilities.history_notes,
            field::SUPPORTS_EXPERIMENTAL_CONTEXT,
        ),
        (
            capabilities.reasoning_effort_updates,
            field::SUPPORTS_REASONING_EFFORT_UPDATES,
        ),
    ] {
        if let Some(value) = fact {
            model[field] = Value::Bool(value);
        }
    }
    apply_response_metadata(model, capabilities);

    let fields = model
        .as_object_mut()
        .expect("capabilities apply to validated catalog objects");
    if capabilities.web_search == Some(false) {
        fields.remove(field::WEB_SEARCH_TOOL_TYPE);
    }
    if capabilities.service_tiers == Some(false) || capabilities.service_tier_ids.is_some() {
        for field in [
            field::ADDITIONAL_SPEED_TIERS,
            field::SERVICE_TIERS,
            field::DEFAULT_SERVICE_TIER,
        ] {
            fields.remove(field);
        }
    }
    if capabilities.service_tiers != Some(false)
        && let Some(ids) = &capabilities.service_tier_ids
    {
        model[field::SERVICE_TIERS] = Value::Array(
            ids.iter()
                .filter(|id| !matches!(id.as_str(), value::AUTO | value::DEFAULT))
                .map(|id| serde_json::json!({"id": id, "name": id, "description": ""}))
                .collect(),
        );
    }
    if capabilities.access_programs == Some(false) {
        model[field::AVAILABLE_ACCESS_PROGRAMS] = serde_json::json!({"cyber": []});
    }

    if let Some(images) = capabilities.images {
        let modalities = model.get_mut(field::INPUT_MODALITIES);
        match (images, modalities) {
            (false, Some(Value::Array(values))) => {
                values.retain(|value| value.as_str() != Some(value::IMAGE));
            }
            (false, None) => model[field::INPUT_MODALITIES] = serde_json::json!(["text"]),
            (true, Some(Value::Array(values))) => {
                if !values
                    .iter()
                    .any(|value| value.as_str() == Some(value::IMAGE))
                {
                    values.push(Value::String(value::IMAGE.into()));
                }
            }
            // Codex's default_input_modalities includes text and image.
            // https://github.com/openai/codex/blob/main/codex-rs/protocol/src/openai_models.rs
            (true, None) => {}
            (_, Some(_)) => {}
        }
    }
}

fn apply_response_metadata(model: &mut Value, capabilities: &Capabilities) {
    if let Some(supported) = capabilities.reasoning_summary {
        model[field::SUPPORTS_REASONING_SUMMARY_PARAMETER] = Value::Bool(supported);
    }
    if let Some(default) = &capabilities.reasoning_summary_default {
        model[field::DEFAULT_REASONING_SUMMARY] = Value::String(default.clone());
    }

    if let Some(supported) = capabilities.verbosity {
        model[field::SUPPORT_VERBOSITY] = Value::Bool(supported);
    }
    if let Some(default) = &capabilities.verbosity_default {
        model[field::DEFAULT_VERBOSITY] = Value::String(default.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn codex_projection_preserves_defaults_and_applies_overrides() {
        let original = json!({
            "slug":"m", "additional_speed_tiers":[], "service_tiers":[],
            "default_service_tier":null, "available_access_programs":null,
            "web_search_tool_type":"text", "supports_search_tool":false,
            "supports_image_detail_original":false, "supports_experimental_context":false
        });
        let mut row = original.clone();
        apply_capabilities(&mut row, &Capabilities::default());
        assert_eq!(row, original);

        let mut row = json!({"slug":"m"});
        apply_capabilities(
            &mut row,
            &Capabilities {
                tool_search: Some(true),
                image_detail_original: Some(true),
                history_notes: Some(true),
                web_search: Some(true),
                service_tiers: Some(true),
                access_programs: Some(true),
                ..Default::default()
            },
        );
        assert_eq!(row["supports_search_tool"], true);
        assert_eq!(row["supports_image_detail_original"], true);
        assert_eq!(row["supports_experimental_context"], true);
    }

    #[test]
    fn codex_capability_false_values_and_unknowns_preserve_intended_distinctions() {
        let mut row = json!({
            "slug":"m", "additional_speed_tiers":["fast"],
            "service_tiers":[{"id":"fast"}], "default_service_tier":"fast",
            "web_search_tool_type":"text_and_image", "available_access_programs":{"cyber":["standard"]}
        });
        apply_capabilities(
            &mut row,
            &Capabilities {
                service_tiers: Some(false),
                web_search: Some(false),
                access_programs: Some(false),
                history_notes: Some(false),
                ..Default::default()
            },
        );
        assert!(row.get("additional_speed_tiers").is_none());
        assert!(row.get("service_tiers").is_none());
        assert!(row.get("default_service_tier").is_none());
        assert!(row.get("web_search_tool_type").is_none());
        assert_eq!(row["available_access_programs"], json!({"cyber":[]}));
        assert_eq!(row["supports_experimental_context"], false);

        let mut unknown = json!({"slug":"m","web_search_tool_type":"text_and_image"});
        apply_capabilities(&mut unknown, &Capabilities::default());
        assert_eq!(unknown["web_search_tool_type"], "text_and_image");
    }

    #[test]
    fn configured_tiers_replace_template_choices_and_default() {
        let template = json!({
            "slug":"m", "additional_speed_tiers":["fast"],
            "service_tiers":[{"id":"old","name":"Old","description":"Old pricing"}],
            "default_service_tier":"old"
        });
        let mut row = template.clone();
        let mut facts = Capabilities {
            service_tiers: Some(true),
            service_tier_ids: Some(vec![
                "auto".into(),
                "default".into(),
                "flex".into(),
                "priority".into(),
            ]),
            ..Default::default()
        };
        apply_capabilities(&mut row, &facts);
        assert_eq!(
            row["service_tiers"],
            json!([
                {"id":"flex","name":"flex","description":""},
                {"id":"priority","name":"priority","description":""}
            ])
        );
        assert!(row.get("additional_speed_tiers").is_none());
        assert!(row.get("default_service_tier").is_none());

        facts.service_tiers = Some(false);
        let mut row = template;
        apply_capabilities(&mut row, &facts);
        assert!(row.get("service_tiers").is_none());
    }

    #[test]
    fn configured_defaults_are_copied_and_omitted_defaults_preserve_the_catalog() {
        let mut row = json!({"default_reasoning_summary":"auto","default_verbosity":"high"});
        let mut capabilities = Capabilities {
            reasoning_summary: Some(false),
            verbosity: Some(true),
            ..Default::default()
        };
        apply_capabilities(&mut row, &capabilities);
        assert_eq!(row["supports_reasoning_summary_parameter"], false);
        assert_eq!(row["support_verbosity"], true);
        assert_eq!(row["default_reasoning_summary"], "auto");
        assert_eq!(row["default_verbosity"], "high");

        capabilities.reasoning_summary_default = Some("provider-summary".into());
        capabilities.verbosity_default = Some("provider-verbosity".into());
        apply_capabilities(&mut row, &capabilities);
        assert_eq!(row["default_reasoning_summary"], "provider-summary");
        assert_eq!(row["default_verbosity"], "provider-verbosity");
    }
}
