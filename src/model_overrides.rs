use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};

use anyhow::Context;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use regex_automata::meta::Regex;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use crate::error::{Error, Result};

const MAX_OVERRIDE_TRANSITIONS: usize = 64;

// Reverse substitutions can generate infinitely many predecessors. Keep startup
// work bounded; request-time resolution still checks every actual model ID.
const MAX_CANDIDATES: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum WildcardSyntax {
    Source,
    Target,
}

#[derive(Default)]
pub(crate) struct ModelOverrides {
    patterns: GlobSet,
    rules: Vec<Rule>,
    resolved: BTreeMap<String, String>,
}

struct Rule {
    pattern: String,
    target: Vec<String>,
    captures: Option<Regex>,
    source: Option<Vec<String>>,
    inverse: Option<Regex>,
}

impl<'de> Deserialize<'de> for ModelOverrides {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let entries = BTreeMap::<String, String>::deserialize(deserializer)?;
        Self::compile(entries).map_err(|error| D::Error::custom(format!("{error:#}")))
    }
}

impl ModelOverrides {
    fn compile(entries: BTreeMap<String, String>) -> anyhow::Result<Self> {
        let mut builder = GlobSetBuilder::new();
        let mut rules = Vec::with_capacity(entries.len());
        for (pattern, replacement) in entries {
            anyhow::ensure!(
                !pattern.trim().is_empty(),
                "Model override patterns must be nonempty"
            );
            let glob = GlobBuilder::new(&pattern)
                .backslash_escape(true)
                .empty_alternates(true)
                .build()?;
            builder.add(glob);
            let target = split_wildcard_chunks(&replacement, WildcardSyntax::Target)?;
            for chunk in &target {
                anyhow::ensure!(
                    !chunk.contains(';') && !chunk.bytes().any(|b| b.is_ascii_control()),
                    "Model override targets must not contain semicolons or control characters"
                );
            }
            anyhow::ensure!(
                replacement.is_empty() || target.len() > 1 || !target[0].trim().is_empty(),
                "Model override targets must not be whitespace only"
            );
            let source = split_wildcard_chunks(&pattern, WildcardSyntax::Source).ok();
            let (captures, inverse) = if target.len() > 1 {
                let source = source.as_ref().ok_or_else(|| {
                    anyhow::anyhow!(
                        "Substitution patterns support literal characters and single stars only"
                    )
                })?;
                anyhow::ensure!(
                    source.len() == target.len(),
                    "Model override wildcard counts must match: {pattern}"
                );
                (Some(capture_regex(source)?), Some(capture_regex(&target)?))
            } else {
                (None, None)
            };
            rules.push(Rule {
                pattern,
                target,
                captures,
                source,
                inverse,
            });
        }
        let mut overrides = Self {
            patterns: builder.build()?,
            rules,
            resolved: BTreeMap::new(),
        };
        overrides.resolved = overrides.analyze()?;
        Ok(overrides)
    }

    fn analyze(&self) -> anyhow::Result<BTreeMap<String, String>> {
        let mut seeds = BTreeSet::new();
        let mut witnesses = BTreeSet::new();
        for rule in &self.rules {
            if let Some(source) = &rule.source {
                if source.len() == 1 {
                    seeds.insert(source[0].clone());
                } else {
                    witnesses.insert(source.join(""));
                    witnesses.insert(source.join("x"));
                }
            }
            if rule.captures.is_none() && !rule.target[0].is_empty() {
                seeds.insert(rule.target[0].clone());
            }
        }

        for witness in witnesses.difference(&seeds) {
            if !witness.trim().is_empty() {
                self.resolve_uncached(witness)
                    .with_context(|| format!("Invalid model override for {witness:?}"))?;
            }
        }

        let mut queue: VecDeque<_> = seeds.iter().cloned().map(|seed| (seed, true)).collect();
        let mut seen = seeds;
        let mut resolved = BTreeMap::new();
        while let Some((model, configured)) = queue.pop_front() {
            if model.trim().is_empty() {
                continue;
            }
            let target = if configured {
                self.resolve_uncached(&model).map(Some)
            } else {
                self.resolve_chain(&model)
            }
            .with_context(|| format!("Invalid model override for {model:?}"))?;
            let Some(target) = target else { continue };
            if let Cow::Owned(target) = target {
                resolved.insert(model.clone(), target);
            }
            for (index, rule) in self.rules.iter().enumerate() {
                if seen.len() >= MAX_CANDIDATES {
                    break;
                }
                if let Some(previous) = rule.reverse_candidate(&model)
                    && !previous.trim().is_empty()
                    && self.patterns.matches(&previous).contains(&index)
                    && seen.insert(previous.clone())
                {
                    queue.push_back((previous, false));
                }
            }
        }
        Ok(resolved)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub(crate) fn is_match(&self, model: &str) -> bool {
        self.patterns.is_match(model)
    }

    pub(crate) fn resolve<'a>(&self, model: &'a str) -> Result<Cow<'a, str>> {
        match self.resolved.get(model) {
            Some(target) => Ok(Cow::Owned(target.clone())),
            None => self.resolve_uncached(model),
        }
    }

    pub(crate) fn resolved(&self) -> &BTreeMap<String, String> {
        &self.resolved
    }

    pub(crate) fn into_resolved(self) -> BTreeMap<String, String> {
        self.resolved
    }

    pub(crate) fn validate_and_cache(&mut self, model: &str) -> Result<()> {
        if !self.resolved.contains_key(model)
            && let Cow::Owned(target) = self.resolve_uncached(model)?
        {
            self.resolved.insert(model.to_owned(), target);
        }
        Ok(())
    }

    fn resolve_uncached<'a>(&self, model: &'a str) -> Result<Cow<'a, str>> {
        self.resolve_chain(model)?.ok_or_else(|| {
            Error::bad_request(format!(
                "Model override exceeded {MAX_OVERRIDE_TRANSITIONS} steps (possible loop)"
            ))
        })
    }

    /// None means the transition budget was exhausted, rather than a proven cycle.
    fn resolve_chain<'a>(&self, model: &'a str) -> Result<Option<Cow<'a, str>>> {
        let mut current = Cow::Borrowed(model);
        let mut visited = None;
        let mut transitions = 0;
        loop {
            let mut selected: Option<(String, &str)> = None;
            for index in self.patterns.matches(current.as_ref()) {
                let rule = &self.rules[index];
                let target = rule.expand(current.as_ref())?;
                if let Some((previous, pattern)) = &selected {
                    if previous != &target {
                        return Err(Error::bad_request(format!(
                            "Conflicting model overrides {pattern:?} and {:?} for {current:?}",
                            rule.pattern
                        )));
                    }
                } else {
                    selected = Some((target, &rule.pattern));
                }
            }
            let Some((target, _)) = selected else {
                return Ok(Some(current));
            };
            if target.is_empty() {
                return Ok(Some(current));
            }
            let visited = visited.get_or_insert_with(|| HashSet::from([model.to_owned()]));
            if !visited.insert(target.clone()) {
                return Err(Error::bad_request(format!(
                    "Model override cycle at {target:?}"
                )));
            }
            if transitions == MAX_OVERRIDE_TRANSITIONS {
                return Ok(None);
            }
            current = Cow::Owned(target);
            transitions += 1;
        }
    }
}

impl Rule {
    fn expand(&self, model: &str) -> Result<String> {
        let Some(regex) = &self.captures else {
            return Ok(self.target[0].clone());
        };
        let result = substitute_captures(regex, &self.target, model)
            .ok_or_else(|| Error::bad_request("Model override capture did not match"))?;
        if result.trim().is_empty()
            || result.contains(';')
            || result.bytes().any(|b| b.is_ascii_control())
        {
            return Err(Error::bad_request(
                "Model override produced an invalid target",
            ));
        }
        Ok(result)
    }

    fn reverse_candidate(&self, target: &str) -> Option<String> {
        let source = substitute_captures(self.inverse.as_ref()?, self.source.as_ref()?, target)?;
        // Reverse captures can be ambiguous; accept only verified forward images.
        (self.expand(&source).ok()?.as_str() == target).then_some(source)
    }
}

fn capture_regex(chunks: &[String]) -> anyhow::Result<Regex> {
    Ok(Regex::new(&format!(
        "(?s)^{}$",
        chunks
            .iter()
            .map(|chunk| regex_syntax::escape(chunk))
            .collect::<Vec<_>>()
            .join("(.*)")
    ))?)
}

fn substitute_captures(regex: &Regex, chunks: &[String], input: &str) -> Option<String> {
    let mut captures = regex.create_captures();
    regex.captures(input, &mut captures);
    let mut result = chunks[0].clone();
    for (index, suffix) in chunks.iter().enumerate().skip(1) {
        result.push_str(input.get(captures.get_group(index)?.range())?);
        result.push_str(suffix);
    }
    Some(result)
}

fn split_wildcard_chunks(value: &str, syntax: WildcardSyntax) -> anyhow::Result<Vec<String>> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => current.push(
                chars
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("Trailing escape in model override"))?,
            ),
            '*' => {
                if syntax == WildcardSyntax::Source && !chunks.is_empty() && current.is_empty() {
                    anyhow::bail!("Adjacent stars are not supported in substitution patterns");
                }
                chunks.push(std::mem::take(&mut current));
            }
            '?' | '[' | ']' | '{' | '}' if syntax == WildcardSyntax::Source => {
                anyhow::bail!(
                    "Substitution patterns support literal characters and single stars only"
                );
            }
            _ => current.push(ch),
        }
    }
    chunks.push(current);
    Ok(chunks)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(entries: &[(&str, &str)]) -> anyhow::Result<ModelOverrides> {
        ModelOverrides::compile(
            entries
                .iter()
                .map(|(source, target)| (source.to_string(), target.to_string()))
                .collect(),
        )
    }

    #[test]
    fn supports_fixed_globs_and_substitution() {
        let overrides = rules(&[("gpt-{5,6}.?-*", "fixed"), (r"literal-\*", "escaped")]).unwrap();
        assert_eq!(overrides.resolve("gpt-5.6-luna").unwrap(), "fixed");
        assert_eq!(overrides.resolve("literal-*").unwrap(), "escaped");
        let overrides = rules(&[("old-*-*", "new-*-*"), ("new-sol-x", "final")]).unwrap();
        assert_eq!(overrides.resolve("old-sol-x").unwrap(), "final");
        assert_eq!(overrides.resolve("old-雪/a-猫").unwrap(), "new-雪/a-猫");
        assert_eq!(overrides.resolve("unmatched").unwrap(), "unmatched");
    }

    #[test]
    fn fixed_globs_match_hidden_model_syntax() {
        let overrides = rules(&[
            ("vendor/{模型,other}-[0-2]?/*", "matched"),
            (r"literal-\*", "escaped"),
        ])
        .unwrap();
        for model in ["vendor/模型-1x/part/nested", "vendor/other-2a/雪"] {
            assert_eq!(overrides.resolve(model).unwrap(), "matched", "{model}");
        }
        for model in [
            "vendor/模型-3x/a",
            "vendor/Other-2a/雪",
            "vendor/模型-1/part",
        ] {
            assert_eq!(overrides.resolve(model).unwrap(), model, "{model}");
        }
        assert_eq!(overrides.resolve("literal-*").unwrap(), "escaped");
        assert_eq!(overrides.resolve("literal-x").unwrap(), "literal-x");
    }

    #[test]
    fn transition_limit_allows_exactly_64_changes() {
        let make_chain = |end| {
            (0..end)
                .map(|i| (format!("model-{i}"), format!("model-{}", i + 1)))
                .collect()
        };
        let exact = ModelOverrides::compile(make_chain(MAX_OVERRIDE_TRANSITIONS)).unwrap();
        assert_eq!(exact.resolve("model-0").unwrap(), "model-64");
        assert!(ModelOverrides::compile(make_chain(MAX_OVERRIDE_TRANSITIONS + 1)).is_err());
    }

    #[test]
    fn overlap_and_loops_are_detected() {
        assert_eq!(
            rules(&[("a*", "b"), ("*a", "b")])
                .unwrap()
                .resolve("aa")
                .unwrap(),
            "b"
        );
        assert!(rules(&[("a*", "b"), ("*a", "c")]).is_err());
        assert!(rules(&[("a", "b"), ("b", "a")]).is_err());
        assert!(rules(&[("*", "*")]).is_err());
        let overrides = rules(&[("ab*", "*ba")]).unwrap();
        let error = overrides.resolve("aba").unwrap_err();
        assert!(error.to_string().contains("cycle"), "{error}");
        assert!(rules(&[("a*", "b*"), ("b*", "a*")]).is_err());
        assert!(rules(&[("a*", "aa*")]).is_err());
    }

    #[test]
    fn rejects_invalid_patterns_and_substitutions() {
        for (source, target) in [
            ("[", "x"),
            ("a?*", "b*"),
            ("a**", "b*"),
            ("a*", "b**"),
            ("a", " "),
            ("a", "x;y"),
        ] {
            assert!(rules(&[(source, target)]).is_err(), "{source:?} {target:?}");
        }
        let overrides = rules(&[("a*", r"literal-\*")]).unwrap();
        assert_eq!(overrides.resolve("abc").unwrap(), "literal-*");
    }

    #[test]
    fn derives_specific_inputs_through_several_wildcard_rules() {
        let overrides = rules(&[
            ("gpt-5.6-*", "gpt-6-*"),
            ("gpt-6-sol", "gpt-6.1-sol"),
            ("older-*", "gpt-5.6-*"),
        ])
        .unwrap();
        let resolved = overrides.resolved();
        assert_eq!(resolved.get("gpt-5.6-sol").unwrap(), "gpt-6.1-sol");
        assert_eq!(resolved.get("older-sol").unwrap(), "gpt-6.1-sol");
        assert_eq!(resolved.get("gpt-6-sol").unwrap(), "gpt-6.1-sol");
    }

    #[test]
    fn detects_witnessed_cycles_and_growth() {
        assert!(rules(&[("a*", "b*"), ("b*", "a*")]).is_err());
        assert!(rules(&[("a*", "aa*")]).is_err());
        assert!(rules(&[("a*", "one"), ("*x", "two")]).is_err());
    }

    #[test]
    fn accepts_shrinking_rules_and_bounds_reverse_expansion() {
        let overrides = rules(&[("aa*", "a*"), ("a", "")]).unwrap();
        assert_eq!(overrides.resolve_uncached("aaaa").unwrap(), "a");
        assert!(overrides.resolved().len() <= MAX_CANDIDATES);
    }

    #[test]
    fn reverse_derivation_never_changes_greedy_capture_behavior() {
        let overrides = rules(&[("a*b*c", "X*Y*Z"), ("XfooYbarbquxZ", "final")]).unwrap();
        let candidate = "afoobbarbquxc";
        assert!(!overrides.resolved.contains_key(candidate));
        assert_eq!(overrides.resolve(candidate).unwrap(), "XfoobbarYquxZ");
        for (model, target) in &overrides.resolved {
            assert_eq!(overrides.resolve_uncached(model).unwrap().as_ref(), target);
        }
    }
}
