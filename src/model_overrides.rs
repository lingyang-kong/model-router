use std::collections::{BTreeMap, HashSet};

use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(try_from = "BTreeMap<String, String>")]
pub(crate) struct ModelOverrides {
    targets: BTreeMap<String, String>,
}

impl TryFrom<BTreeMap<String, String>> for ModelOverrides {
    type Error = anyhow::Error;

    fn try_from(entries: BTreeMap<String, String>) -> anyhow::Result<Self> {
        let mut targets = BTreeMap::new();
        for (source, target) in &entries {
            anyhow::ensure!(
                !source.trim().is_empty(),
                "Model override IDs must be nonempty"
            );
            if target.is_empty() {
                targets.insert(source.clone(), String::new());
                continue;
            }
            anyhow::ensure!(
                !target.trim().is_empty()
                    && !target.contains(';')
                    && !target.bytes().any(|byte| byte.is_ascii_control()),
                "Invalid model override target {target:?} for {source:?}"
            );
        }

        let mut path = HashSet::new();
        for source in entries.keys() {
            if targets.contains_key(source) {
                continue;
            }
            let mut current = source;
            while let Some(next) = entries.get(current) {
                if targets.contains_key(current) {
                    break;
                }
                anyhow::ensure!(path.insert(current), "Model override cycle at {current:?}");
                current = next;
            }
            let destination = targets
                .get(current)
                .filter(|id| !id.is_empty())
                .unwrap_or(current)
                .clone();
            for id in path.drain() {
                targets.insert(id.clone(), destination.clone());
            }
        }
        Ok(Self { targets })
    }
}

impl ModelOverrides {
    pub(crate) fn hides(&self, model: &str) -> bool {
        self.targets.contains_key(model)
    }

    pub(crate) fn target(&self, model: &str) -> Option<&str> {
        self.targets
            .get(model)
            .map(String::as_str)
            .filter(|id| !id.is_empty())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.targets.is_empty()
    }

    pub(crate) fn into_rewrites(mut self) -> BTreeMap<String, String> {
        self.targets.retain(|_, target| !target.is_empty());
        self.targets
    }
}
