use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::{Error, Result};

#[derive(Deserialize)]
struct Item<'json> {
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(borrow)]
    call_id: Option<&'json RawValue>,
    #[serde(borrow)]
    encrypted_content: Option<&'json RawValue>,
}

pub(crate) struct Input<'json> {
    raw: &'json RawValue,
    items: Vec<(&'json RawValue, Option<Item<'json>>)>,
}

fn string(raw: Option<&RawValue>) -> Option<String> {
    raw.and_then(|raw| serde_json::from_str(raw.get()).ok())
}

impl<'json> Input<'json> {
    pub fn parse(raw: Option<&'json RawValue>) -> Result<Option<Self>> {
        let Some(raw) = raw.filter(|raw| raw.get().starts_with('[')) else {
            return Ok(None);
        };
        let items: Vec<&RawValue> = serde_json::from_str(raw.get()).map_err(Error::bad_request)?;
        let items = items
            .into_iter()
            .map(|raw| {
                let item = if raw.get().starts_with('{') {
                    serde_json::from_str(raw.get()).ok()
                } else {
                    None
                };
                (raw, item)
            })
            .collect();
        Ok(Some(Input { raw, items }))
    }

    pub fn items_of_type(&self, kind: &str) -> impl DoubleEndedIterator<Item = &'json RawValue> {
        self.items.iter().filter_map(move |(raw, item)| {
            (item.as_ref()?.kind.as_deref() == Some(kind)).then_some(*raw)
        })
    }

    pub fn filter(
        &self,
        unsupported: &BTreeSet<&str>,
        preserve: impl Fn(Option<&str>, Option<&RawValue>) -> bool,
    ) -> Option<Vec<&'json RawValue>> {
        let protected = |item: &Item<'_>| preserve(item.kind.as_deref(), item.encrypted_content);
        let unsupported_kind = |item: &Item<'_>| {
            item.kind
                .as_deref()
                .is_some_and(|kind| unsupported.contains(kind))
        };
        let mut dropped = false;
        let mut paired = BTreeSet::new();
        for (_, item) in &self.items {
            let Some(item) = item else { continue };
            if unsupported_kind(item) && !protected(item) {
                dropped = true;
                if let Some(id) = string(item.call_id).filter(|id| !id.is_empty()) {
                    paired.insert(id);
                }
            }
        }
        if !dropped {
            return None;
        }
        let paired_call = |item: &Item<'_>| {
            !paired.is_empty() && string(item.call_id).is_some_and(|id| paired.contains(&id))
        };
        let mut kept = Vec::new();
        for (raw, item) in &self.items {
            if let Some(item) = item
                && (unsupported_kind(item) || paired_call(item))
                && !protected(item)
            {
                continue;
            }
            kept.push(*raw);
        }
        Some(kept)
    }

    pub fn replace(&self, bytes: &[u8], kept: &[&RawValue]) -> Result<Vec<u8>> {
        let raw = self.raw.get();
        let start = raw.as_ptr() as usize - bytes.as_ptr() as usize;
        let mut rewritten = Vec::with_capacity(bytes.len());
        rewritten.extend_from_slice(&bytes[..start]);
        serde_json::to_writer(&mut rewritten, kept).map_err(Error::bad_request)?;
        rewritten.extend_from_slice(&bytes[start + raw.len()..]);
        Ok(rewritten)
    }
}

pub(crate) fn filter_configured(bytes: &[u8], types: &[String]) -> Result<Option<Vec<u8>>> {
    if types.is_empty() || bytes.is_empty() {
        return Ok(None);
    }
    #[derive(Deserialize)]
    struct Request<'json> {
        #[serde(borrow)]
        input: Option<&'json RawValue>,
    }
    let request: Request<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(input) = Input::parse(request.input)? else {
        return Ok(None);
    };
    input
        .filter(&types.iter().map(String::as_str).collect(), |_, _| false)
        .map(|kept| input.replace(bytes, &kept))
        .transpose()
}
