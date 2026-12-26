use axum::http::{HeaderMap, HeaderName, HeaderValue};

use crate::{
    error::{Error, Result},
    model_overrides::ModelOverrides,
};

pub(super) const ROUTING_HINT_HEADER: HeaderName = HeaderName::from_static("x-codex-routing-hint");

pub(crate) fn model_hint(headers: &HeaderMap) -> Result<Option<&str>> {
    let mut model = None;
    for value in headers.get_all(ROUTING_HINT_HEADER) {
        let value = value
            .to_str()
            .map_err(|_| Error::bad_request("Invalid Codex routing hint"))?;
        for field in value.split(';') {
            if let Some(value) = field.trim().strip_prefix("model=") {
                if value.is_empty() || model.is_some_and(|previous| previous != value) {
                    return Err(Error::bad_request(
                        "Empty or conflicting Codex routing hints",
                    ));
                }
                model = Some(value);
            }
        }
    }
    Ok(model)
}

pub(crate) fn override_model_hint(
    headers: &mut HeaderMap,
    overrides: &ModelOverrides,
) -> Result<()> {
    if overrides.is_empty() {
        return Ok(());
    }
    let mut changed = false;
    let mut values = Vec::new();
    for value in headers.get_all(ROUTING_HINT_HEADER) {
        let Ok(text) = value.to_str() else {
            values.push(value.clone());
            continue;
        };
        let mut rewritten = String::with_capacity(text.len());
        for (index, field) in text.split(';').enumerate() {
            if index != 0 {
                rewritten.push(';');
            }
            if let Some(source) = field.trim().strip_prefix("model=") {
                let target = overrides.resolve(source)?;
                if target != source {
                    rewritten.push_str("model=");
                    rewritten.push_str(&target);
                    continue;
                }
            }
            rewritten.push_str(field);
        }
        if rewritten == text {
            values.push(value.clone());
        } else {
            values.push(HeaderValue::try_from(rewritten).map_err(Error::bad_request)?);
            changed = true;
        }
    }
    if changed {
        headers.remove(ROUTING_HINT_HEADER);
        for value in values {
            headers.append(ROUTING_HINT_HEADER, value);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_hint_overrides_preserve_unrelated_fields_and_http_hints() {
        let overrides = toml::from_str("'old-*' = 'new-*'\nnew-sol = 'final'").unwrap();
        let mut headers = HeaderMap::new();
        for hint in [
            "session=opaque; model=old-sol;extra=1",
            "model=old-sol",
            "malformed",
        ] {
            headers.append(ROUTING_HINT_HEADER, hint.parse().unwrap());
        }
        override_model_hint(&mut headers, &overrides).unwrap();
        assert_eq!(
            headers
                .get_all(ROUTING_HINT_HEADER)
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "session=opaque;model=final;extra=1",
                "model=final",
                "malformed"
            ]
        );
        headers.insert(
            ROUTING_HINT_HEADER,
            "model=unrelated;model=conflicting".parse().unwrap(),
        );
        override_model_hint(&mut headers, &overrides).unwrap();
        assert_eq!(
            headers[ROUTING_HINT_HEADER],
            "model=unrelated;model=conflicting"
        );
    }
}
