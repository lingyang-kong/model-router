use schemars::Schema;
use schemars::generate::SchemaSettings;
use schemars::transform::RecursiveTransform;
use serde_json::{Value, json};

use super::ConfigDocument;
use crate::capabilities::Capabilities;
use crate::provider::BASE_URL_SCHEMES;

const FILE: &str = "config.schema.json";
const HTTP_TOKEN: &str = r"^[A-Za-z0-9!#$%&'*+.^_`|~-]+$";

// TOML has no null value. Schemars 1.x always allows null for Option<T>
// and no longer provides the option_add_null_type setting.
// https://toml.io/en/v1.1.0#keyvalue-pair
// https://github.com/GREsau/schemars/pull/400
fn toml_types(schema: &mut Schema) {
    if let Some(Value::Array(types)) = schema.get("type")
        && let [ty, null] = types.as_slice()
        && null == "null"
    {
        schema.insert("type".into(), ty.clone());
    }
    if let Some(Value::Array(variants)) = schema.get_mut("anyOf")
        && let [Value::Object(inner), null] = variants.as_mut_slice()
        && null["type"] == "null"
    {
        let inner = std::mem::take(inner);
        schema.remove("anyOf");
        schema.ensure_object().extend(inner);
    }

    // TOML also deserializes unit variants from a single key with an empty table or array.
    // https://docs.rs/crate/toml/1.2.1+spec-1.1.0/source/src/de/deserializer/table_enum.rs
    if schema.get("type").and_then(Value::as_str) == Some("string")
        && let Some(names) = schema.remove("enum")
    {
        schema.remove("type");
        schema.insert("anyOf".into(), json!([
            {"enum": names},
            {
                "type": "object",
                "minProperties": 1,
                "maxProperties": 1,
                "propertyNames": {"enum": names},
                "additionalProperties": {"type": ["object", "array"], "maxProperties": 0, "maxItems": 0}
            }
        ]));
    }
}

fn expand_route_variants(route: &mut Value) {
    let mut common = route.as_object_mut().unwrap().remove("properties").unwrap();
    common["method"]["pattern"] = json!(HTTP_TOKEN);
    common["headers"]["propertyNames"] = json!({"pattern": HTTP_TOKEN});
    route["dependencies"] = json!({"path": {"properties": {"path_prefix": false}}});
    for variant in route["oneOf"].as_array_mut().unwrap() {
        variant["additionalProperties"] = json!(false);
        variant["properties"]
            .as_object_mut()
            .unwrap()
            .extend(common.as_object().unwrap().clone());
    }
}

// URL parsing trims leading C0 controls and space, and removes tabs and newlines.
// https://url.spec.whatwg.org/#concept-basic-url-parser
fn base_url_pattern() -> String {
    let schemes = BASE_URL_SCHEMES.map(|scheme| {
        scheme
            .chars()
            .map(|c| format!(r"[{}{c}][\t\n\r]*", c.to_ascii_uppercase()))
            .collect::<String>()
    });
    format!(r"^[\x00-\x20]*({}):[^?#]+(#|$)", schemes.join("|"))
}

fn model_settings(defs: &mut Value) {
    let mut overrides = defs["Capabilities"].clone();
    let properties = overrides["properties"].as_object_mut().unwrap();
    for (name, _) in Capabilities::default().provider_only() {
        properties.remove(name).unwrap();
    }
    defs["ModelCapabilities"] = overrides;

    let settings = &mut defs["ModelSettings"]["properties"];
    for (key, description) in [
        ("name", "Display name."),
        ("description", "Model description."),
        ("reasoning_level", "Default reasoning effort."),
        (
            "reasoning_levels",
            "Available reasoning efforts with level and description.",
        ),
    ] {
        settings[key] = json!({"description": description});
    }
    settings["capabilities"] = json!({"$ref": "#/definitions/ModelCapabilities"});

    let mut defaults = defs["ModelSettings"].clone();
    defaults["properties"]["capabilities"] = json!(false);
    defs["ModelDefaults"] = defaults;
}

fn schema() -> String {
    let mut settings = SchemaSettings::draft07();
    settings
        .transforms
        .insert(0, Box::new(RecursiveTransform(toml_types)));
    let mut schema = settings
        .into_generator()
        .into_root_schema_for::<ConfigDocument>()
        .to_value();
    schema["title"] = json!("Model router");

    let defs = &mut schema["definitions"];
    expand_route_variants(&mut defs["Route"]);
    model_settings(defs);

    let provider = &mut defs["Provider"]["properties"];
    provider["base_url"]["pattern"] = json!(base_url_pattern());
    provider["defaults"] = json!({"$ref": "#/definitions/ModelDefaults"});
    for key in ["http_headers", "env_http_headers"] {
        provider[key]["propertyNames"] = json!({"pattern": HTTP_TOKEN});
    }
    format!("{schema:#}\n")
}

pub(super) fn accepts(text: &str) -> bool {
    static VALIDATOR: std::sync::LazyLock<jsonschema::Validator> = std::sync::LazyLock::new(|| {
        jsonschema::validator_for(&serde_json::from_str(&schema()).unwrap()).unwrap()
    });
    VALIDATOR.is_valid(&toml::from_str::<Value>(text).unwrap())
}

#[test]
fn example_passes_startup_checks() {
    let text = include_str!("../../examples/config.toml");
    assert!(accepts(text));
    super::Config::from_toml(text, std::path::Path::new("examples"))
        .unwrap()
        .check_config()
        .unwrap();
}

#[test]
fn config_schema_is_current() {
    assert!(
        std::fs::read_to_string(FILE).unwrap() == schema(),
        "Run cargo schema"
    );
}

#[test]
#[ignore]
fn regenerate_schema() {
    std::fs::write(FILE, schema()).unwrap();
}
