use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::{Error, Result};

#[derive(Deserialize)]
pub(crate) struct Request<'a> {
    #[serde(borrow)]
    input: Option<&'a RawValue>,
    #[serde(borrow)]
    pub tools: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Item<'a> {
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(borrow)]
    call_id: Option<&'a RawValue>,
    #[serde(borrow)]
    role: Option<&'a RawValue>,
    #[serde(borrow)]
    encrypted_content: Option<&'a RawValue>,
}

pub(crate) struct Input<'a> {
    raw: &'a RawValue,
    items: Vec<(&'a RawValue, Option<Item<'a>>)>,
}

impl<'a> Request<'a> {
    pub fn input(&self) -> Result<Option<Input<'a>>> {
        let Some(raw) = self.input.filter(|raw| raw.get().starts_with('[')) else {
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
}

fn string(raw: Option<&RawValue>) -> Option<String> {
    raw.and_then(|raw| serde_json::from_str(raw.get()).ok())
}

impl Input<'_> {
    pub fn contains(&self, kind: &str, role: &str) -> bool {
        self.items
            .iter()
            .filter_map(|(_, item)| item.as_ref())
            .any(|item| {
                item.kind.as_deref() == Some(kind) && string(item.role).as_deref() == Some(role)
            })
    }

    pub fn filter(
        &self,
        bytes: &[u8],
        unsupported: &BTreeSet<&str>,
        preserve: impl Fn(Option<&str>, Option<&RawValue>) -> bool,
    ) -> Result<Option<Vec<u8>>> {
        let protected = |item: &Item<'_>| preserve(item.kind.as_deref(), item.encrypted_content);
        let unsupported_kind = |item: &Item<'_>| {
            item.kind
                .as_deref()
                .is_some_and(|kind| unsupported.contains(kind))
        };
        let mut dropped = false;
        let paired: BTreeSet<String> = self
            .items
            .iter()
            .filter_map(|(_, item)| item.as_ref())
            .filter(|item| unsupported_kind(item) && !protected(item))
            .filter_map(|item| {
                dropped = true;
                string(item.call_id).filter(|id| !id.is_empty())
            })
            .collect();
        if !dropped {
            return Ok(None);
        }
        let kept: Vec<&RawValue> = self
            .items
            .iter()
            .filter_map(|(raw, item)| {
                let remove = item.as_ref().is_some_and(|item| {
                    (unsupported_kind(item)
                        || (!paired.is_empty()
                            && string(item.call_id).is_some_and(|id| paired.contains(&id))))
                        && !protected(item)
                });
                (!remove).then_some(*raw)
            })
            .collect();
        let raw = self.raw.get();
        let start = raw.as_ptr() as usize - bytes.as_ptr() as usize;
        let mut rewritten = Vec::with_capacity(bytes.len());
        rewritten.extend_from_slice(&bytes[..start]);
        serde_json::to_writer(&mut rewritten, &kept).map_err(Error::bad_request)?;
        rewritten.extend_from_slice(&bytes[start + raw.len()..]);
        Ok(Some(rewritten))
    }
}

pub(crate) fn filter_configured(bytes: &[u8], types: &[String]) -> Result<Option<Vec<u8>>> {
    if types.is_empty() || bytes.is_empty() {
        return Ok(None);
    }
    let request: Request<'_> = serde_json::from_slice(bytes).map_err(Error::bad_request)?;
    let Some(input) = request.input()? else {
        return Ok(None);
    };
    input.filter(
        bytes,
        &types.iter().map(String::as_str).collect(),
        |_, _| false,
    )
}
