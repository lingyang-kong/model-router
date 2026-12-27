# Codex

## Setup

1. Adapt the [example providers and models](../examples/router-config.toml) to your Responses-compatible endpoints and [start the router](../README.md#run).
2. Keep Codex's built-in OpenAI provider and existing login. Set the following at the top level of `~/.codex/config.toml`.

   ```toml
   openai_base_url = "http://localhost:4134"
   ```

3. Select a model with `/model`. Configure upstreams and their [capabilities](../README.md#capabilities) in the router. Request adaptation applies to HTTP and WebSocket `model` routes only.

## Limitations

### Switching models and forking threads

Catalog settings cannot change inherited history. A [forked Codex thread](https://github.com/openai/codex/blob/main/codex-rs/core/src/agent/history.rs) can replay the parent's `additional_tools` even on classic Responses. The router [adapts history](#replayed-input) to the destination's capabilities.

- If a [WebSocket provider switch](#websocket-routing) fails because a response ID belongs to the previous provider, retry with **full input**.
- Full replay cannot translate model-specific reasoning, decrypt agent messages or convert opaque provider checkpoints. If the destination rejects these items, **start a fresh thread** or spawn with `fork_turns = "none"`.

### Model selection

- With API-key login and a custom base URL, [Codex may skip catalog discovery](https://github.com/openai/codex/blob/main/codex-rs/model-provider/src/models_endpoint.rs). Known local IDs still route even when absent from the picker.
- Codex can choose internal models independently of the agent. [Overrides](../README.md#model-overrides) affect only requests reaching a `model` route. Replacing a classifier or approval model can change its decisions.

### Web search

The [Codex catalog](https://github.com/openai/codex/blob/main/codex-rs/protocol/src/openai_models.rs) has no per-model off switch for hosted search. Use the router's `web_search = false` to filter hosted search for a destination.

Codex can still offer [standalone search](https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/spec_plan.rs) (`web.run`) with Responses Lite or `features.standalone_web_search = true`. Running a search sends [recent conversation input](https://github.com/openai/codex/blob/main/codex-rs/ext/web-search/src/tool.rs) to the search service even with local inference.

To disable both built-in search modes, set [`web_search = "disabled"`](https://learn.chatgpt.com/docs/config-file/config-reference) at the top level of Codex's config.

### SGLang tool availability

[SGLang's Responses converter](https://github.com/sgl-project/sglang/blob/main/python/sglang/srt/entrypoints/openai/serving_responses.py) can silently drop namespaced tool declarations such as `collaboration.send_message` with a non-Muse parser. This affects the example Qwen, MiMo and Hy models. The router's `tool_call_namespace` setting changes replayed calls and outputs only.

## Model metadata

For [catalog inheritance](../README.md#metadata-and-inheritance), choose a Codex donor with suitable instructions and reasoning levels. The router substitutes the local name or ID in recognized opening lines such as `You are Codex, an agent based on GPT-…`. Explicit local identities take precedence.

Set `tool_mode` to `direct`, `code_mode` or `code_mode_only`. Precedence is per-model setting, native Codex row, provider default, then donor. The router adapts GPT's `functions.exec` batching instructions wherever direct tools are possible.

| Setting | Codex catalog effect |
| --- | --- |
| OpenAI-source `max_model_len` | Replaces inherited `context_window` with `max_context_window`. |
| `service_tier_ids` | Replaces tier choices. `auto` and `default` are implicit. |
| `service_tiers = false` | Clears tier choices and defaults. |
| `access_programs = false` | Advertises an empty list of cyber programs. |
| `history_notes` | Controls `supports_experimental_context`. Leave Codex's token budget disabled without History/Notes. |
| `responses_lite`, `tool_search`, `reasoning_effort_updates` | Set `use_responses_lite`, `supports_search_tool` and `supports_reasoning_effort_updates`, respectively. |
| `images`, `image_detail_original` | Control image input and original detail. |
| `reasoning_summary`, `verbosity` | Advertise support. Set defaults separately with `reasoning_summary_default` and `verbosity_default`. |

## Replayed input

Set `responses_lite = false` for a provider or model that requires classic Responses. The router honors an explicit `tools` array, even `[]`, so inherited declarations cannot revive removed tools. Without it, `additional_tools` may contain the [only tool list](https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs).

If the current Lite list is missing from the start of input, the router reconstructs it from potentially incomplete declarations and removal notices. It flattens only the default `functions` namespace. Translating a Lite continuation requires full input without `previous_response_id`.

Filtering covers `tools`, `additional_tools` and replayed items, including during compaction.

| Setting | Request change |
| --- | --- |
| `web_search = false` | Removes hosted search declarations and `web_search_call`. |
| `tool_search = false` | Removes tool discovery declarations, `tool_search_call` and `tool_search_output`. |
| `image_generation = false` | Drops replayed `image_generation_call` items. |
| `reasoning_effort_updates = false` | Drops `configuration_update` items, keeping the latest valid effort in `reasoning.effort`. |
| `standalone_tool_output = false` | Converts readable function outputs lacking a call ID to `role: "tool"` messages. Requires tool-role support. Encrypted outputs pass through. |
| `tool_call_namespace = false` | Strips namespaces from function and custom tool calls and outputs. Leave unset on Flare to distinguish same-named tools. |

Use the [provider input filter](../README.md#transport) for other item types the destination can safely omit.

## Agent messages

The router cannot decrypt a task for another provider. By default it requests plaintext by removing [`message.encrypted`](https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/handlers/multi_agents_spec.rs) from `spawn_agent`, `send_message` and `followup_task`.

For direct calls to these tools, [Codex requires an explicit `encrypted_function_args: []`](https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/router.rs) to recognize plaintext. If the provider omits it, Codex [treats the task as encrypted](https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/handlers/multi_agents_v2.rs). This can leave plaintext in the child's saved `encrypted_content` and prevent resuming the task.

The [adapter](../src/adapters/codex/multiagent.rs) fills in the missing marker while restoring the upstream alias `collaboration_compat` to `collaboration`. If you remove the alias, preserve that check for direct calls.

- Set `encrypted_agent_message = true` on the sender's provider to preserve native encryption when recipients can read its ciphertext.
- If the recipient's provider rejects `agent_message` items, set `agent_message = false` there. Plaintext becomes a user message without routing metadata. Items containing ciphertext pass through intact.

## Compaction

Native compaction is the default. With `compaction_trigger = false` on a provider, the router asks that provider to summarize full input over HTTP with tools disabled, even for WebSocket clients.

On each context-length HTTP 400, the router removes the oldest eligible item and retries. A tool call and its results count as one item. The router preserves instructions and the latest user segment.

[Codex expects exactly one `compaction` item](https://github.com/openai/codex/blob/main/codex-rs/core/src/compact_remote_v2.rs). Synthetic checkpoints store a **lossy plaintext summary** in `encrypted_content`. A prefix lets the router recognize and expand its own summaries on replay, even after a provider switch. Direct OpenAI requests cannot use them.

Synthetic compaction rejects unknown checkpoints and encrypted reasoning without readable content or a summary.

The router uses the [`version` header](https://github.com/openai/codex/blob/main/codex-rs/model-provider-info/src/lib.rs) or the catalog's [`client_version` query parameter](https://github.com/openai/codex/blob/main/codex-rs/codex-api/src/endpoint/models.rs). It fetches missing [templates](https://github.com/openai/codex/tree/main/codex-rs/prompts/templates/compact) in the background from `raw.githubusercontent.com`, sending only the version. Failed downloads retry on demand after five minutes.

Requests use the newest cached prompt and prefix at or below the client version. If the version is unknown or no such pair exists, the router uses generic text. Identical pairs share one entry in `$XDG_CACHE_HOME/model-router/codex-prompts.json` (default `~/.cache/model-router/codex-prompts.json`). If unwritable, the cache stays in memory.

## WebSocket routing

Codex can [reuse a connection](https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs) across model changes. Routing only at upgrade could send a local turn to a hosted provider. The handshake hint selects the initial provider. Each `response.create` requires a `model`. The router resolves it for each turn and reuses the upstream socket when the provider stays the same.

- A provider switch with `previous_response_id` returns `previous_response_not_found`. Omit the ID on retry. Switching cancels unfinished upstream inference and queued writes.
- Overrides to models with `reasoning_effort_updates = false` require full retries because continuations can omit effort changes.
- Only a fresh upgrade can return HTTP 426, [Codex's HTTP fallback signal](https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs). For HTTP-only destinations the router closes a reused socket and returns 426 on reconnect.
