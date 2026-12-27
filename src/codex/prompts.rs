use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use std::{env, fs};

use anyhow::{Result, ensure};
use axum::body::{self, Body};
use axum::http::{HeaderMap, StatusCode, Uri};
use semver::{BuildMetadata, Version};
use serde::{Deserialize, Serialize};

const SOURCE: &str = "https://raw.githubusercontent.com/openai/codex";
const MAX_BYTES: usize = 64 * 1024;
const RETRY_AFTER: Duration = Duration::from_secs(300);
const MAX_RECENT_DOWNLOADS: usize = 16;

#[derive(Deserialize, Serialize, PartialEq)]
pub(crate) struct Templates {
    pub(super) prompt: String,
    pub(super) summary_prefix: String,
}

pub(super) static FALLBACK: LazyLock<Arc<Templates>> = LazyLock::new(|| {
    Arc::new(Templates {
        prompt: "Summarize the preceding history so another agent can continue the task. \
                 Preserve the user's goals and constraints, decisions, completed work, \
                 relevant references and remaining steps. Return only the summary."
            .into(),
        summary_prefix: "Continue the task using this summary of the earlier conversation.".into(),
    })
});

fn parse_version(text: &str) -> Option<Version> {
    if text.len() > 64 {
        return None;
    }
    let mut version = Version::parse(text).ok()?;
    version.build = BuildMetadata::EMPTY;
    Some(version)
}

fn client_version(headers: &HeaderMap, uri: &Uri) -> Option<Version> {
    headers
        .get(super::header::VERSION)
        .and_then(|header| header.to_str().ok())
        .and_then(parse_version)
        .or_else(|| {
            url::form_urlencoded::parse(uri.query()?.as_bytes())
                .find(|(key, _)| key == "client_version")
                .and_then(|(_, value)| parse_version(&value))
        })
}

fn cache_path() -> Option<PathBuf> {
    let absolute_path = |key| {
        env::var_os(key)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    let root = absolute_path("XDG_CACHE_HOME")
        .or_else(|| absolute_path("HOME").map(|path| path.join(".cache")))?;
    Some(root.join("model-router/codex-prompts.json"))
}

#[derive(Default, Deserialize, Serialize)]
struct Store {
    versions: BTreeMap<Version, usize>,
    templates: Vec<Arc<Templates>>,
    #[serde(skip)]
    attempts: BTreeMap<Version, Instant>,
}

impl Store {
    fn load(path: &Path) -> Option<Self> {
        let mut store: Self = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
        store.versions.retain(|_, index| {
            store.templates.get(*index).is_some_and(|template| {
                [&template.prompt, &template.summary_prefix]
                    .iter()
                    .all(|s| s.len() <= MAX_BYTES && !s.trim().is_empty())
            })
        });
        Some(store)
    }

    fn insert(&mut self, version: Version, pair: Templates) {
        let index = match self
            .templates
            .iter()
            .position(|template| **template == pair)
        {
            Some(index) => index,
            None => {
                self.templates.push(Arc::new(pair));
                self.templates.len() - 1
            }
        };
        self.versions.insert(version, index);
    }

    fn select(&self, version: &Version) -> Arc<Templates> {
        self.versions.range(..=version).next_back().map_or_else(
            || Arc::clone(&FALLBACK),
            |(_, &index)| Arc::clone(&self.templates[index]),
        )
    }

    fn request_download(&mut self, version: &Version) -> bool {
        if self.versions.contains_key(version) {
            return false;
        }
        let now = Instant::now();
        self.attempts.retain(|_, until| *until > now);
        if self.attempts.len() >= MAX_RECENT_DOWNLOADS || self.attempts.contains_key(version) {
            return false;
        }
        self.attempts.insert(version.clone(), now + RETRY_AFTER);
        true
    }
}

pub(crate) struct PromptCache {
    client: reqwest::Client,
    source: String,
    path: Option<PathBuf>,
    store: Mutex<Store>,
    writer: Mutex<()>,
}

impl PromptCache {
    fn load(client: reqwest::Client, source: String, path: Option<PathBuf>) -> Arc<Self> {
        let store = path.as_deref().and_then(Store::load).unwrap_or_default();
        Arc::new(Self {
            client,
            source,
            path,
            store: Mutex::new(store),
            writer: Mutex::new(()),
        })
    }

    pub(crate) fn new(client: reqwest::Client) -> Arc<Self> {
        Self::load(client, SOURCE.into(), cache_path())
    }

    async fn download(&self, version: &Version, file: &str) -> Result<String> {
        let url = format!(
            "{}/rust-v{version}/codex-rs/prompts/templates/compact/{file}",
            self.source
        );
        let response = self
            .client
            .get(url)
            .timeout(Duration::from_secs(10))
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::OK,
            "{file} returned {}",
            response.status()
        );
        let bytes = body::to_bytes(Body::new(reqwest::Body::from(response)), MAX_BYTES).await?;
        let text = std::str::from_utf8(&bytes)?;
        ensure!(!text.trim().is_empty(), "{file} is empty");
        Ok(text.to_owned())
    }

    fn save(&self, version: Version, pair: Templates) -> Result<()> {
        use std::io::Write;

        let _writer = self
            .writer
            .lock()
            .expect("prompt cache writer mutex is not poisoned");
        let mut store = self
            .store
            .lock()
            .expect("prompt cache store mutex is not poisoned");
        store.insert(version, pair);
        let Some(path) = &self.path else {
            return Ok(());
        };
        let bytes = serde_json::to_vec(&*store)?;
        drop(store);
        let parent = path
            .parent()
            .expect("prompt cache path includes a parent directory");
        fs::create_dir_all(parent)?;
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        file.write_all(&bytes)?;
        file.persist(path)?;
        Ok(())
    }

    async fn refresh(self: Arc<Self>, version: Version) -> Result<()> {
        let (prompt, summary_prefix) = tokio::try_join!(
            self.download(&version, "prompt.md"),
            self.download(&version, "summary_prefix.md"),
        )?;
        let pair = Templates {
            prompt,
            summary_prefix,
        };
        tokio::task::spawn_blocking(move || self.save(version, pair)).await?
    }

    pub(crate) fn for_request(self: &Arc<Self>, headers: &HeaderMap, uri: &Uri) -> Arc<Templates> {
        let Some(version) = client_version(headers, uri) else {
            return Arc::clone(&FALLBACK);
        };
        let mut store = self
            .store
            .lock()
            .expect("prompt cache store mutex is not poisoned");
        let pair = store.select(&version);
        if store.request_download(&version) {
            let cache = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(error) = cache.refresh(version.clone()).await {
                    eprintln!("Could not cache Codex {version} compaction prompts: {error}");
                }
            });
        }
        pair
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use tokio::net::TcpListener;
    use tokio::time;

    #[test]
    fn client_version_prefers_the_full_release_over_the_catalog_query() {
        let uri = "/models?other=1&client_version=0.10.0".parse().unwrap();
        let mut headers = HeaderMap::new();
        assert_eq!(client_version(&headers, &uri), Some(Version::new(0, 10, 0)));
        headers.insert("version", "0.10.0-alpha.2+local".parse().unwrap());
        assert_eq!(
            client_version(&headers, &uri).unwrap().to_string(),
            "0.10.0-alpha.2"
        );
        headers.insert("version", "0.10.0/../main".parse().unwrap());
        assert_eq!(client_version(&headers, &Uri::default()), None);
        assert_eq!(client_version(&headers, &uri), Some(Version::new(0, 10, 0)));
    }

    #[test]
    fn fallback_uses_semantic_order_and_never_selects_a_later_release() {
        let mut store = Store::default();
        for minor in [12, 9, 10] {
            store.insert(
                Version::new(0, minor, 0),
                Templates {
                    prompt: minor.to_string(),
                    summary_prefix: "shared prefix".into(),
                },
            );
        }
        let select = |v| store.select(&Version::parse(v).unwrap());
        assert!(Arc::ptr_eq(&select("0.8.0"), &FALLBACK));
        assert_eq!(select("0.10.0-alpha.1").prompt, "9");
        assert_eq!(select("0.10.0").prompt, "10");
        assert_eq!(select("0.11.0").prompt, "10");
        assert_eq!(select("0.20.0").prompt, "12");
    }

    #[test]
    fn failed_attempts_are_bounded_and_can_retry() {
        let mut store = Store::default();
        let version = Version::new(1, 0, 0);
        assert!(store.request_download(&version));
        assert!(!store.request_download(&version));
        store.attempts.insert(version.clone(), Instant::now());
        assert!(store.request_download(&version));
        for i in 1..MAX_RECENT_DOWNLOADS {
            assert!(store.request_download(&Version::new(1, 0, i as u64)));
        }
        assert!(!store.request_download(&Version::new(2, 0, 0)));
    }

    #[test]
    fn a_corrupt_or_unwritable_cache_does_not_prevent_in_memory_updates() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cache");
        fs::write(&file, b"{").unwrap();
        assert!(Store::load(&file).is_none());

        let path = file.join("prompts.json");
        let cache = PromptCache::load(reqwest::Client::new(), SOURCE.into(), Some(path));
        let uri = "/models?client_version=0.10.0".parse().unwrap();
        let pair = Templates {
            prompt: "updated".into(),
            summary_prefix: "prefix".into(),
        };
        assert!(cache.save(Version::new(0, 10, 0), pair).is_err());
        assert_eq!(cache.for_request(&HeaderMap::new(), &uri).prompt, "updated");
        assert!(Arc::ptr_eq(
            &cache.for_request(&HeaderMap::new(), &Uri::default()),
            &FALLBACK
        ));
    }

    #[tokio::test]
    async fn catalog_misses_fetch_each_pair_once_and_share_identical_releases_on_disk() {
        let (send, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().fallback(move |uri: Uri, headers: HeaderMap| {
            send.send((uri.clone(), headers)).unwrap();
            async move {
                match uri.path().rsplit('/').next().unwrap() {
                    "prompt.md" => "prompt",
                    "summary_prefix.md" if uri.path().starts_with("/rust-v0.12.0/") => " ",
                    "summary_prefix.md" => "prefix",
                    _ => unreachable!(),
                }
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache/prompts.json");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let cache = PromptCache::load(client, source, Some(path.clone()));
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret".parse().unwrap());
        headers.insert("cookie", "private=1".parse().unwrap());
        for minor in [10, 11] {
            let uri = format!("/models?client_version=0.{minor}.0")
                .parse()
                .unwrap();
            for _ in 0..2 {
                assert!(Arc::ptr_eq(&cache.for_request(&headers, &uri), &FALLBACK));
            }
        }
        let mut saved = time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(store) = Store::load(&path)
                    && store.versions.len() == 2
                {
                    break store;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let mut paths = Vec::new();
        while let Ok((uri, headers)) = requests.try_recv() {
            assert!(!headers.contains_key("authorization"));
            assert!(!headers.contains_key("cookie"));
            paths.push(uri.to_string());
        }
        paths.sort();
        let mut expected = Vec::new();
        for minor in [10, 11] {
            assert!(!saved.request_download(&Version::new(0, minor, 0)));
            for file in ["prompt.md", "summary_prefix.md"] {
                expected.push(format!(
                    "/rust-v0.{minor}.0/codex-rs/prompts/templates/compact/{file}"
                ));
            }
        }
        assert_eq!(paths, expected);
        assert_eq!(saved.templates.len(), 1);
        assert_eq!(saved.templates[0].prompt, "prompt");
        assert_eq!(saved.templates[0].summary_prefix, "prefix");

        let next = Version::new(0, 12, 0);
        assert!(Arc::clone(&cache).refresh(next.clone()).await.is_err());
        assert!(!cache.store.lock().unwrap().versions.contains_key(&next));
        assert_eq!(Store::load(&path).unwrap().versions.len(), 2);
        server.abort();
    }
}
