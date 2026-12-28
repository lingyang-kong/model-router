# Model router

A local HTTP and WebSocket proxy that selects upstreams by request rules and native model IDs. Each upstream must implement the client's inference API.

See [Codex setup and limitations](docs/codex.md) or [Claude Code setup](docs/claude-code.md).

## Run

Use Rust with edition 2024 support. The router [fetches and caches Codex compaction templates](docs/codex.md#compaction) at runtime.

Adapt [config.toml](examples/config.toml) for your providers. The example combines ChatGPT, OpenAI API keys, SCNet, SGLang and Flare.

The example links to [config.schema.json](config.schema.json) for editor completion and validation. If you copy the TOML file, adjust the first line (`#:schema ../config.schema.json`) relative to its new location. Use `--check-config` to check provider references, override cycles and local catalogs.

For SCNet, export `SCNET_API_KEY` before starting the router. Send [Responses requests](https://www.scnet.cn/help/docs/mainsite/maas/api/chat.html) to `http://localhost:4134/responses` with `model` set to `SCNet-Max` or `GLM-5.3-Flash`. Both IDs route immediately. A successful catalog refresh adds the other IDs from [SCNet's model catalog](https://www.scnet.cn/help/docs/mainsite/maas/api/modulequery.html).

```sh
MODEL_ROUTER_CONFIG=examples/config.toml cargo run --release --locked
```

| Variable | Purpose |
| --- | --- |
| `MODEL_ROUTER_CONFIG` | Path to the TOML file. Takes precedence over inline configuration. |
| `MODEL_ROUTER_CONFIG_TOML` | Inline TOML. |
| `MODEL_ROUTER_PORT` | Listener port on localhost. Defaults to `4134`. |

**The loopback listener is unauthenticated.** Restrict access to trusted local clients, especially when the router holds credentials. Restart after changing configuration or local catalogs.

### Migrating an existing configuration

- Replace `auth = "bearer"` and `env_key = "KEY"` with `auth.bearer_env = "KEY"`.
- Replace `extends = { provider = "p", model = "id" }` with `extends = "p/id"`. Rename any providers containing `/` and update references. Each donor provider needs a catalog.
- Merge `defaults.capabilities` into the provider's `capabilities`, keeping the former defaults on conflicts. Per-model settings still take precedence.

## Providers and routes

Each `[providers.NAME]` needs a `base_url` and an `auth` mode.

| `auth` | Credential handling |
| --- | --- |
| `auth = "passthrough"` | Forward incoming credentials. |
| `auth = "none"` | Strip known credential headers. |
| `auth.bearer_env = "SCNET_API_KEY"` | Strip those headers and add a bearer token from the named environment variable. |

Stripping covers authorization, cookies, API keys, OpenAI organization and project headers, and `chatgpt-` and `x-openai-` prefixes. Other custom headers can pass through. The router then applies `http_headers` followed by `env_http_headers`. Use environment variables for secrets.

The router appends the incoming path to `base_url` and preserves the query. A base ending in `/v1` plus `/responses` yields `/v1/responses`. It rejects base URLs with queries and paths that change during normalization. Redirects are disabled. Loopback upstreams bypass proxy environment variables.

The first `[[routes]]` rule matching all specified conditions wins. Combine `method`, `headers` and `query` with either `path` or `path_prefix`. Paths start with `/`. Header names ignore case and values match exactly. Unmatched requests return 404.

| Action | Behavior |
| --- | --- |
| `catalog` | Merge [catalogs](#catalogs) in the client's format. |
| `model` | Resolve [overrides](#model-overrides) and route by the resulting model ID. |
| `forward` | Stream HTTP or tunnel WebSockets. Set `provider` on the route or client profile. |

### Client selection

An `originator` header containing `codex` (case-insensitive) selects `codex`. Otherwise, `anthropic-version` selects `anthropic`, and all other requests use `openai`. Each optional client profile defaults to its own catalog `format` and has no default provider.

```toml
[clients.codex]
provider = { subscription = "chatgpt", api_key = "openai" }

[[routes]]
method = "GET"
path = "/models"
action = "catalog"

[[routes]]
path_prefix = "/responses"
action = "model"

[[routes]]
action = "forward"
```

Set `provider` to a fixed name or map credentials as above. A bearer token with `ChatGPT-Account-ID` selects `subscription`. An `sk-` bearer token without an account ID selects `api_key`. The mapping rejects missing, conflicting, malformed or unmapped credentials before contacting an upstream. It does not verify subscription status.

The selected provider owns incoming credentials and handles unknown or missing model IDs. A different destination must supply its own credentials or use `auth = "none"`. This applies even to explicit `forward` destinations. Keep the catch-all last so auxiliary requests reach the selected provider without model inspection.

### Model overrides

```toml
[model_overrides]
"gpt-reserve" = ""
"gpt-5.6-sol" = "gpt-6-sol"
"gpt-6-sol" = "gpt-6.2-sol"
```

On `model` routes the router rewrites model IDs in request bodies and Codex routing hints before selecting a provider. For example, `gpt-5.6-sol` resolves through `gpt-6-sol` to `gpt-6.2-sol`. Response model IDs stay unchanged.

Keys match exact, case-sensitive model IDs. The router resolves chains at startup and rejects cycles. An empty destination hides the model without rewriting its ID. Targets cannot contain semicolons or ASCII controls.

Check configuration and local catalogs without starting the listener or fetching remote catalogs.

```sh
MODEL_ROUTER_CONFIG=examples/config.toml cargo run --release --locked -- --check-config
```

The JSON `resolved_model_overrides` map lists each alias and its final destination.

## Catalogs

Each provider can declare one source. A format name such as `catalog = "openai"` fetches `GET /models` relative to `base_url`. For a different path or a local file use `catalog = { path = "/v1/models", format = "anthropic" }` or `catalog = { file = "models.json", format = "openai" }`.

Relative files resolve beside the config file or from the working directory for inline TOML. `~/` expands to the user's home.

| Source format | Array | Required ID |
| --- | --- | --- |
| `codex` | `models` | `slug` |
| `openai`, `anthropic` | `data` | `id` |

The client profile selects the output format independently. The first successful remote source in provider-name order matching that format supplies the response envelope and headers. Otherwise the router builds a standard envelope. Sources must return complete catalogs. The router rejects `has_more = true`.

### Metadata and inheritance

Provider defaults in `[providers.NAME.defaults]` fill missing source fields. Per-model settings override source values. Objects merge recursively, arrays and scalars replace earlier values, and the native ID cannot change.

```toml
[providers.sglang.models."vendor/model"]
extends = "chatgpt/gpt-6-luna"
name = "My coding model"
description = "A coding assistant"
reasoning_level = "high"
reasoning_levels = [
  { level = "low", description = "Quick responses" },
  { level = "high", description = "More reasoning" },
]
```

`extends` selects a donor by provider and exact ID from the same refresh. The first slash separates the provider name from the native ID, so `sglang/tencent/Hy4.1-flash-INT4` references `tencent/Hy4.1-flash-INT4` on `sglang`. It works in defaults too. Inheritance includes hidden donors and their settings, stops after one level and never transfers endpoints or credentials.

- Rows matching the output format retain native fields. Local fields take precedence over the donor's.
- Across formats, the router maps `name`, `description`, `reasoning_level` and `reasoning_levels`. Configure levels the model accepts.
- [Codex](docs/codex.md#model-metadata) needs a native row or a Codex donor to list a model. OpenAI and Anthropic can synthesize rows from shared metadata, using the Unix epoch for unknown timestamps.

### Refresh and ownership

Each catalog request fetches eligible sources. Only the selected provider receives incoming headers, credentials and query parameters. Other `passthrough` endpoints are skipped. Each remote source has three seconds to return its entire response.

- Missing provider credentials, transport failures and non-200 responses omit that source. If all fail, the selected provider's error takes priority, then the first error in provider-name order.
- Invalid data or conflicting ownership rejects the refresh without updating routes.
- `passthrough` catalogs reflect each caller's access, so they cannot claim shared routes.
- Providers using `none` or `bearer_env` claim local IDs through explicit model tables, file catalogs and successful remote refreshes. Local routes retain precedence until restart so a missing listing cannot redirect a local conversation to a hosted provider.

### Hidden models

Every `model_overrides` key hides matching rows in merged catalogs. An empty destination hides a model while keeping its ID usable. Forwarded catalogs are unaffected.

## Capabilities

Declare upstream support explicitly. The router does not probe capabilities.

```toml
[providers.sglang.capabilities]
compressed_requests = false
responses_lite = false
web_search = false
```

Set `websocket`, `compressed_requests`, `compaction_trigger`, `agent_message` and `encrypted_agent_message` only at provider scope. For other [Codex metadata](docs/codex.md#model-metadata) and [request settings](docs/codex.md#replayed-input), including `responses_lite`, `models."native/id".capabilities` overrides provider values.

## Transport

- HTTP `model` routes buffer requests to inspect `model`. Inference responses stream except for Codex JSON responses that need inspection. The router sets no body size or concurrency limit.
- Set `drop_input_item_types = ["web_search_call"]` on a provider to omit history it can safely ignore. On HTTP and Codex WebSocket `model` routes this removes exact input types and items sharing their nonempty `call_id`.
- `compressed_requests = false` buffers and decodes compressed HTTP bodies on `model` and `forward` routes. Invalid or unsupported encodings return 400. Otherwise unchanged bodies retain their compression.
- Merged catalogs support gzip and identity encoding. Rejecting both returns 406.
- [Codex WebSocket routing](docs/codex.md#websocket-routing) requires `websocket = true`. HTTP is the default. WebSocket `forward` routes tunnel traffic regardless of this setting.

## Deployment

Run `cargo build --release --locked`. Adjust the paths, service user and credentials in [model-router.service](model-router.service), then install it under `/etc/systemd/system/`.

The systemd unit reads an optional `/srv/shared/model-router/.env` file. Set its mode to `0600` before adding `SCNET_API_KEY=...`.

```sh
sudo systemctl daemon-reload
sudo systemctl start model-router
```

SIGINT and SIGTERM initiate graceful HTTP shutdown.

## Development

Follow the [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html)
for application code.

- `cargo style` formats the project.
- `cargo schema` regenerates the editor schema after configuration changes.

Run the following checks before committing.

```sh
cargo style --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```
