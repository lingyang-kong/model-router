use std::io::BufRead;
use std::process::{Command, Stdio};

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_model-router"));
    command
        .env(
            "MODEL_ROUTER_CONFIG",
            "/nonexistent/model-router-config.toml",
        )
        .env_remove("MODEL_ROUTER_CONFIG_TOML");
    command
}

fn inline_config(config: &str) -> Command {
    let mut command = command();
    command
        .env_remove("MODEL_ROUTER_CONFIG")
        .env("MODEL_ROUTER_CONFIG_TOML", config);
    command
}

fn check_config(mut command: Command) -> serde_json::Value {
    let output = command
        .arg("--check-config")
        .env("MODEL_ROUTER_PORT", "unused-by-check-config")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(crate) struct Process(std::process::Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(crate) async fn start_router(
    config: &serde_json::Value,
    cache: &std::path::Path,
) -> (Process, String) {
    let mut process = Process(
        inline_config(&toml::to_string(config).unwrap())
            .env("MODEL_ROUTER_PORT", "0")
            .env("XDG_CACHE_HOME", cache)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stderr = process.0.stderr.take().unwrap();
    let line = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            std::io::BufReader::new(stderr)
                .read_line(&mut line)
                .unwrap();
            line
        }),
    )
    .await
    .unwrap()
    .unwrap();
    let address = line
        .trim()
        .strip_prefix("Model router listening on ")
        .unwrap()
        .to_owned();
    (process, address)
}

#[test]
fn help_and_version_work_without_configuration() {
    for (flag, expected) in [
        ("--help", "MODEL_ROUTER_CONFIG"),
        ("-h", "Usage: model-router"),
        (
            "--version",
            concat!("model-router ", env!("CARGO_PKG_VERSION")),
        ),
        ("-V", concat!("model-router ", env!("CARGO_PKG_VERSION"))),
    ] {
        let output = command().arg(flag).output().unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8(output.stdout).unwrap().contains(expected));
    }
}

#[test]
fn unsupported_arguments_fail_before_loading_configuration() {
    for args in [vec!["--unknown"], vec!["--help", "extra"]] {
        let output = command().args(args).output().unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8(output.stderr)
                .unwrap()
                .contains("Unsupported arguments")
        );
    }
}

const REMOTE_CATALOG: &str = r#"
[providers.api]
base_url = "http://localhost:1"
auth = "none"
catalog = { path = "/models", format = "openai" }

[[routes]]
action = "catalog"
"#;

#[test]
fn check_config_accepts_remote_catalogs_without_starting_a_listener() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("router.toml");
    std::fs::write(&path, REMOTE_CATALOG).unwrap();
    let mut command = command();
    command.env("MODEL_ROUTER_CONFIG", path);
    assert_eq!(
        check_config(command)["resolved_model_overrides"],
        serde_json::json!({})
    );
}

#[test]
fn check_config_reports_final_destinations_and_omits_hidden_ids() {
    let config = r#"
[providers.api]
base_url = "http://localhost:1"
auth = "none"
[model_overrides]
old = "intermediate"
intermediate = "final"
second = "old"
final = ""
[[routes]]
action = "model"
"#;
    assert_eq!(
        check_config(inline_config(config))["resolved_model_overrides"],
        serde_json::json!({"old":"final", "intermediate":"final", "second":"final"})
    );
}

#[test]
fn model_override_cycles_fail_at_startup() {
    for overrides in ["a = 'b'\nb = 'a'", "a = 'a'"] {
        let config = format!(
            "[providers.api]\nbase_url = 'http://localhost:1'\nauth = 'none'\n[model_overrides]\n{overrides}\n[[routes]]\naction = 'model'\n"
        );
        for flag in [None, Some("--check-config")] {
            let mut command = inline_config(&config);
            if let Some(flag) = flag {
                command.arg(flag);
            }
            let output = command
                .env("MODEL_ROUTER_PORT", "unused-before-validation")
                .output()
                .unwrap();
            assert!(!output.status.success());
            let error = String::from_utf8(output.stderr).unwrap();
            assert!(error.contains("Model override cycle"), "{error}");
            assert!(!error.contains("listening"));
        }
    }
}

#[test]
fn file_configuration_resolves_catalog_paths_and_overrides_inline_configuration() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("models.json"), r#"{"data":[{"id":""}]}"#).unwrap();
    let path = root.path().join("router-config.toml");
    std::fs::write(
        &path,
        r#"
[providers.api]
base_url = "http://localhost"
auth = "none"
catalog = { file = "models.json", format = "openai" }

[[routes]]
action = "model"
"#,
    )
    .unwrap();
    let output = command()
        .current_dir(std::env::temp_dir())
        .env("MODEL_ROUTER_CONFIG", path)
        .env("MODEL_ROUTER_CONFIG_TOML", "invalid inline TOML")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("catalog models need a nonempty id string")
    );
}

#[tokio::test]
async fn remote_catalog_needs_no_local_file() {
    let root = tempfile::tempdir().unwrap();
    let config = model_router::Config::from_toml(REMOTE_CATALOG, root.path()).unwrap();
    assert!(model_router::router(config).is_ok());
}

#[test]
fn inline_configuration_requires_toml() {
    let valid = toml::from_str::<toml::Value>(REMOTE_CATALOG).unwrap();
    let output = inline_config(&serde_json::to_string(&valid).unwrap())
        .arg("--check-config")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Invalid router configuration"));
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_stops_accepting_and_drains_an_inflight_request() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::sync::Notify;
    use tokio::time;

    use crate::common;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let backend = common::serve(axum::Router::new().fallback({
        let entered = entered.clone();
        let release = release.clone();
        move || {
            let entered = entered.clone();
            let release = release.clone();
            async move {
                entered.notify_one();
                release.notified().await;
                "completed"
            }
        }
    }))
    .await;
    let config = serde_json::json!({
        "providers":{"api":{"base_url":backend.url,"auth":"none"}},
        "routes":[{"action":"forward","provider":"api"}]
    });
    let cache = tempfile::tempdir().unwrap();
    let (mut process, address) = start_router(&config, cache.path()).await;
    let port = url::Url::parse(&address).unwrap().port().unwrap();
    let pending = tokio::spawn(async move {
        common::http_client()
            .get(address)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    });
    time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(process.0.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    time::timeout(Duration::from_secs(5), async {
        while TcpStream::connect(("localhost", port)).await.is_ok() {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(process.0.try_wait().unwrap().is_none());
    release.notify_one();
    assert_eq!(
        time::timeout(Duration::from_secs(5), pending)
            .await
            .unwrap()
            .unwrap(),
        "completed"
    );
    let status = time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                break status;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(status.success());
}
