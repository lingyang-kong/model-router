# Claude Code

Use an [Anthropic Messages-compatible upstream](https://code.claude.com/docs/en/llm-gateway-protocol). Claude Code estimates context usage if token counting is unavailable.

## Router setup

Replace the inference URL and `vendor/model` with your server's URL and exact model ID, then [start the router](../README.md#run). Claude Code supplies the `/v1` prefix.

```toml
[providers.anthropic]
base_url = "https://api.anthropic.com"
auth = "passthrough"

[providers.inference]
base_url = "http://localhost:30000"
auth = "none"

[providers.inference.models."vendor/model"]

[clients.anthropic]
provider = "anthropic"

[[routes]]
method = "GET"
path = "/v1/models"
action = "forward"
provider = "anthropic"

[[routes]]
path_prefix = "/v1/messages"
action = "model"

[[routes]]
action = "forward"
```

The Messages rule routes inference and token counting for `vendor/model` to the local server. Other IDs and auxiliary requests go to Anthropic.

## Client setup

```sh
export ANTHROPIC_BASE_URL="http://localhost:4134"
export ANTHROPIC_CUSTOM_MODEL_OPTION="vendor/model"
export ANTHROPIC_CUSTOM_MODEL_OPTION_NAME="Custom model"
claude
```

Select the [custom model](https://code.claude.com/docs/en/model-config) with `/model` or run `claude --model 'vendor/model'`. Persist variables under `env` in `~/.claude/settings.json` or `.claude/settings.local.json`.

## Authentication

| Credentials | Setup |
| --- | --- |
| Subscription | Keep your login and leave `ANTHROPIC_API_KEY` and `ANTHROPIC_AUTH_TOKEN` unset. Check `/status`. |
| Client API key | Set `ANTHROPIC_API_KEY` for passthrough. |
| Router API key | Set `auth = "none"` and `env_http_headers = { "x-api-key" = "UPSTREAM_API_KEY" }` on the provider. The client may need a placeholder credential. |

## Optional settings

- `CLAUDE_CODE_SUBAGENT_MODEL="vendor/model"` sets the default for subagents without an explicit model.
- `CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY=1` queries Anthropic's `/v1/models` through the router. [Discovery](https://code.claude.com/docs/en/llm-gateway-protocol#model-discovery) filters for IDs containing `claude` or `anthropic`.
- [`CLAUDE_CODE_MAX_CONTEXT_TOKENS`](https://code.claude.com/docs/en/env-vars) can correct the assumed context window. Avoid a global override when models have different limits.
