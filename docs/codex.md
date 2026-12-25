# Codex

Use GPT through a ChatGPT subscription and custom models through Responses-compatible upstreams, with both available in the model picker.

## Setup

1. Adapt [router-config.toml](../examples/router-config.toml) to your upstream and model, then [start the router](../README.md#run).
2. Set this top-level option in `~/.codex/config.toml`:

   ```toml
   openai_base_url = "http://localhost:4134"
   ```

3. Keep your existing ChatGPT or API-key login and select models with `/model`.

Keep Codex's built-in OpenAI provider selected. The router maps ChatGPT account authentication through `subscription` and API-key authentication through `api_key`. Configure only the modes you want to accept. The router rejects requests using an unmapped mode.

Configure other upstreams in the router's `[providers.*]` tables. For this integration, setup and troubleshooting should use those tables and the Codex catalog fields the router emits. Codex's custom `model_provider` and `[model_providers.*]` settings belong to a different setup.

For other client options, see the [Codex configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference).

The router selects Codex handling when the `originator` header contains `codex`, ignoring ASCII case. It adapts HTTP and WebSocket `model` routes; other clients and `forward` routes remain unadapted. No router-specific client header is needed. `[clients.codex]` selects the provider from the request authentication and uses the `codex` catalog format. The same catalog route serves OpenAI and Anthropic clients through their own profiles. The ChatGPT catalog source declares its source format independently.

## API-key picker discovery

In API-key mode, Codex may use its built-in model list instead of fetching the router's `/models` catalog through the base URL. Local models may therefore be absent from the picker. This discovery limitation does not affect inference: a recognized local model ID routes to its local upstream without a catalog refresh, and other IDs route to the provider selected by the request credentials. No catalog setting is required for routing.

## Internal model requests

Codex may select internal models independently of agent settings. The example [model overrides](../README.md#model-overrides) replace GPT-5.6 requests that reach the router's `model` routes. Catalog hiding alone does not prevent explicit requests. Overrides cannot affect calls that bypass the router or model selection inside OpenAI's servers. Replacing a classifier or approval model may change its decisions.

## Model metadata

Use [catalog inheritance](../README.md#metadata-and-inheritance) to supply a custom model with a native Codex catalog entry. The example inherits a ChatGPT row, including instructions and native settings, then applies local shared settings and configured capabilities.

Set `tool_mode` under `[providers.NAME.models."native/id"]` to select a model’s Codex tool interface. Use `[providers.NAME.defaults]` when the provider’s models generally use the same interface. The setting applies only to the Codex catalog. Precedence runs from the per-model setting to the native Codex source value, the provider default, and finally the inherited Codex value. Configured values must be `direct`, `code_mode`, or `code_mode_only`. [Codex tool modes](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/protocol/src/openai_models.rs#L369-L375)

Identity rewriting replaces the first `GPT-…` token in inherited `base_instructions` and `model_messages.instructions_template` with the local display name or ID. Explicit local instruction fields in a Codex-format source keep their identity text. The router adapts the GPT template's two `functions.exec` batching bullets in either field wherever Codex can use direct tools. This covers `direct`, `code_mode` with its direct-tool fallback, and an omitted mode that follows client settings.

| Setting | Codex projection |
| --- | --- |
| OpenAI-source `max_model_len` | Sets `max_context_window` and removes inherited `context_window`. |
| `service_tier_ids` | Replaces inherited tier choices with the configured IDs. Codex treats `auto` and `default` as implicit. |
| `service_tiers = false` | Removes tier choices and defaults. |
| `access_programs = false` | Emits `available_access_programs = {"cyber": []}`; omission would mean unknown. |
| `history_notes` | Controls `supports_experimental_context`, independently of compaction. |
| `responses_lite`, `tool_search` | Control `use_responses_lite` and `supports_search_tool`, using configured capability values. |
| `reasoning_effort_updates` | Controls `supports_reasoning_effort_updates`, which lets Codex change reasoning effort through an input item. |
| `images`, `image_detail_original` | Refine image input modalities and original-detail support. |
| `reasoning_summary`, `reasoning_summary_default`, `verbosity`, `verbosity_default` | Refine summary and verbosity support and defaults. Reasoning effort choices still come from shared settings or the donor. |

`reasoning_summary` and `verbosity` indicate support. The router copies explicit defaults into the Codex catalog as supplied and preserves catalog defaults when the settings are omitted. Token-budget behavior depends on History/Notes, so providers without that protocol need `[features.token_budget]` with `enabled = false` in Codex configuration.

Setting `web_search = false` clears the hosted web-search metadata. Codex interprets an omitted standalone search type as text search. The adapter omits fields equal to Codex defaults, including false Lite, tool search, original image detail, and History/Notes flags. It keeps explicit empty access-program lists.

## Replayed input compatibility

The router applies the destination's capabilities to replayed input on Codex model routes, including compaction.

Set `responses_lite = false` for a provider or model that requires classic Responses. An explicit top-level `tools` array takes precedence. Otherwise, the router promotes a current Lite tool list or reconstructs one from the declarations and standard removal notices in the supplied history. Promoted tools in Codex's default `functions` namespace become top-level functions or custom tools. The router removes the Lite transport markers and requests full input when a marked Lite continuation uses `previous_response_id`. Translation uses the schemas Codex sent and depends on Codex for tool execution.

- `web_search = false` removes hosted web-search declarations and `web_search_call` items.
- `tool_search = false` removes native tool-discovery declarations and `tool_search_call` and `tool_search_output` items.
- `image_generation = false` removes hosted image-generation declarations and `image_generation_call` items.
- `standalone_tool_output = false` converts readable `function_call_output` items without a nonempty `call_id` to labeled messages with `role: "tool"`. Use this only on endpoints that accept tool messages, such as Flare. Encrypted output stays opaque.
- `tool_call_namespace = false` removes `namespace` from replayed function and custom tool calls and outputs after the router normalizes collaboration names. For example, `collaboration.spawn_agent` becomes `spawn_agent` with the same call ID. Leave this unset on Flare, which uses namespaces to distinguish tools with the same name.
- `reasoning_effort_updates = false` omits `configuration_update` items.

The router filters declarations in both top-level `tools` and `additional_tools`. A declaration-only item is removed when filtering empties it. A `tool_choice` for a disabled tool falls back to `auto`. For additional unsupported replay item types, use the [provider input filter](../README.md#transport). The Codex compaction adapter handles triggers and router checkpoints.

## Multi-agent v2 compatibility

The adapter renames the `collaboration` namespace to `collaboration_compat` upstream, maps replayed tool identities, and restores identities in returned calls. Set `agent_message = false` under provider capabilities to convert plaintext agent-message envelopes to ordinary user messages. Encrypted input envelopes pass through intact.

By default the adapter removes `message.encrypted` from the `spawn_agent`, `send_message`, and `followup_task` schemas and adds `encrypted_function_args: []` to restored message calls that omit it. Codex uses the empty list for plaintext delivery and persistence. Set `encrypted_agent_message = true` to preserve the outgoing tool schema and let Codex use its normal encryption handling. Use `encrypted_agent_message = true` only with providers that support native agent messages.

Payloads needing no edit retain their bytes. The implementation opens only relevant JSON envelopes with `RawValue` to preserve opaque schema and payload depth. Its byte prefilter admits escaped names for correctness. Adapted SSE uses LF framing, forwards comments promptly, and removes literal CR/LF whitespace from rewritten JSON data without changing string contents; unmarked SSE passes through unchanged.

## Remote V2 compaction

The Codex adapter handles `compaction_trigger` items in Responses input. Native compaction is the default. Set `compaction_trigger = false` under provider capabilities to use synthetic compaction.

For synthetic compaction, the router sends full input history to the same provider over HTTP with tools disabled and the pinned Codex compaction prompt. Only a completed, nonempty text summary without tool calls, refusal, or errors becomes a checkpoint. The summary is stored as plaintext inside the router-marked checkpoint; there is no separate router-side history store. Prompt provenance and fetching are defined in [build.rs](../build.rs).

On continuation, the router hydrates its own checkpoints into text messages. Unknown opaque checkpoints pass through ordinary inference, but synthetic summarization rejects unknown checkpoints or unreadable encrypted reasoning rather than silently dropping them. Router checkpoints require the router for hydration and are not portable directly to OpenAI. Text summaries are lossy; Codex owns retained history and persistence.

Full history is required for synthetic compaction. Requests relying on `previous_response_id` may require a full-history retry. On an explicit upstream context-length HTTP 400, the router follows Codex's behavior by retrying after removing the oldest eligible input item or call/result group. Instructions and the latest user segment are preserved. Other upstream errors, and context-length errors when no further trim is possible, are surfaced to the client.

HTTP JSON, SSE, and WebSocket replies are supported. Summary generation always uses HTTP, including for WebSocket clients, so the provider must expose the corresponding Responses HTTP endpoint. Disconnecting during SSE or WebSocket summary generation cancels the work.

## WebSocket routing

Codex's native routing hint selects a recognized local model's provider for the initial handshake. The request's authentication selects the provider when the hint is absent or unrecognized. Providers default to HTTP. Set `websocket = true` under `[providers.NAME.capabilities]` to allow the router to attempt a WebSocket upgrade on Codex model routes. Otherwise, the router returns HTTP 426 without contacting the provider. If an opted-in provider rejects the handshake, the router forwards its status and error. A successful response without an upgrade returns HTTP 502.

Every model request is routed again. The router reuses an upstream WebSocket for requests to the same provider. When a request selects a different provider, the router cancels unfinished inference and queued upstream writes before connecting to the new provider. If the new provider requires HTTP, the router sends a Close frame so Codex can retry. On a fresh handshake that selects the HTTP-only provider, Codex receives HTTP 426 and can resend the request as an HTTP POST.

Requests without a model use the original handshake model or the provider selected by the handshake authentication. A request that changes providers and includes `previous_response_id` gets a `previous_response_not_found` error because the ID belongs to the original provider. Changing providers requires a new thread because saved reasoning may use a provider-specific format.

Control and unknown typed events are forwarded when a native upstream WebSocket is active. Upstream WebSocket writes remain ordered while request preparation continues. Pending local summaries and replies survive switches. Client disconnects cancel pending work, including replacement handshakes. Other upgrade rejections and unexpected upstream WebSocket disconnects end the client session. Adapted handshakes disable `permessage-deflate`. WebSocket `forward` routes retain negotiated extensions.
