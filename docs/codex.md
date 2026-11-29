# Codex

Use GPT through a ChatGPT subscription and custom models through Responses-compatible upstreams, with both available in the model picker.

## Setup

1. Adapt [router-config.toml](../examples/router-config.toml) to your upstream and model, then [start the router](../README.md#run).
2. Set this top-level option in `~/.codex/config.toml`:

   ```toml
   openai_base_url = "http://localhost:4134"
   ```

3. Keep your existing ChatGPT or API-key login and select models with `/model`.

This setup uses Codex's built-in OpenAI provider with either ChatGPT or API-key authentication. The router maps ChatGPT account authentication through `subscription` and API-key authentication through `api_key`. Configure only the modes you want to accept; requests using an unmapped mode are rejected. Remove a custom `model_provider` selection if it would bypass that setup. The endpoint is the only client setting required by the router.

For other client options, see the [Codex configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference).

The router selects Codex handling when the `originator` header contains `codex`, ignoring ASCII case. It adapts HTTP and WebSocket `model` routes; other clients and `forward` routes remain unadapted. No router-specific client header is needed. `[clients.codex]` selects the provider from the request authentication and uses the `codex` catalog format. The same catalog route serves OpenAI and Anthropic clients through their own profiles. The ChatGPT catalog source declares its source format independently.

## API-key picker discovery

In API-key mode, Codex may use its built-in model list instead of fetching the router's `/models` catalog through the base URL. Local models may therefore be absent from the picker. This discovery limitation does not affect inference: a recognized local model ID routes to its local upstream without a catalog refresh, and other IDs route to the provider selected by the request credentials. No catalog setting is required for routing.

## Internal model requests

Codex may select internal models independently of agent settings. The example [model overrides](../README.md#model-overrides) replace GPT-5.6 requests that reach the router's `model` routes. Catalog hiding alone does not prevent explicit requests. Overrides cannot affect calls that bypass the router or model selection inside OpenAI's servers. Replacing a classifier or approval model may change its decisions.

## Model metadata

Use [catalog inheritance](../README.md#metadata-and-inheritance) to supply a custom model with a native Codex catalog entry. The example inherits a ChatGPT row, including instructions and native settings, then applies local shared settings and discovered capabilities.

Set `tool_mode` under `[providers.NAME.models."native/id"]` to select a model’s Codex tool interface. Use `[providers.NAME.defaults]` when the provider’s models generally use the same interface. The setting applies only to the Codex catalog. Precedence runs from the per-model setting to the native Codex source value, the provider default, and finally the inherited Codex value. Codex recognizes `direct`, `code_mode`, and `code_mode_only`. [Codex tool modes](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/protocol/src/openai_models.rs#L369-L375)

Identity rewriting replaces the first `GPT-…` token in inherited `base_instructions` and `model_messages.instructions_template` with the local display name or ID. Explicit local instruction fields in a Codex-format source keep their identity text. The router adapts the GPT template's two `functions.exec` batching bullets in either field wherever Codex can use direct tools. This covers `direct`, `code_mode` with its direct-tool fallback, and an omitted mode that follows client settings.

| Discovery or setting | Codex projection |
| --- | --- |
| OpenAI-source `max_model_len` | Sets `max_context_window` and removes inherited `context_window`. |
| Closed Responses `service_tier` enum | Replaces inherited tier choices with the provider's IDs; `auto` and `default` are implicit. Labels carry no inherited pricing or speed claims. |
| `service_tiers = false` | Removes tier choices and defaults. |
| `access_programs = false` | Emits `available_access_programs = {"cyber": []}`; omission would mean unknown. |
| `history_notes` | Controls `supports_experimental_context`, independently of compaction. |
| `responses_lite`, `tool_search` | Control `use_responses_lite` and `supports_search_tool`, subject to the probes below when unknown. |
| `reasoning_effort_updates` | Controls `supports_reasoning_effort_updates`, which lets Codex change reasoning effort through an input item. |
| `images`, `image_detail_original` | Refine image input modalities and original-detail support. |
| Responses `reasoning.summary` and `text.verbosity` enums/defaults | Refine support and defaults that Codex can express. Reasoning effort choices still come from shared settings or the donor. |

Schema deductions use relevant Responses request fields and supported references/compositions. Open schemas and missing fields do not prove lack of support. A tool-type enum can refine hosted web-search metadata, but `web_search = false` cannot disable Codex's standalone search tool: its catalog field has no disabled value, and omission means text search.

The adapter omits values equivalent to known Codex defaults, including false Lite/search/original-image/experimental-context flags, empty tier lists, and reasoning-summary `true`/`auto`. Explicit empty access-program lists are retained. Verbosity support and reasoning choices remain explicit; Codex has no field for a restricted list of verbosity choices. See `apply_capabilities` and `prune_defaults` in [the adapter](../src/adapters/codex.rs) when changing these mappings.

Unknown capabilities continue to inherit. Catalog format alone does not establish provider identity or compatibility. Token-budget behavior depends on History/Notes, not just compaction. For providers without that protocol, keep `[features.token_budget]` with `enabled = false` in Codex configuration.

## Capability probes

Some compatibility decisions use a POST to the selected provider's Responses endpoint:

| Tested input item | When tested | Effect of explicit rejection |
| --- | --- | --- |
| `additional_tools` | Catalog projection enables Responses Lite and its capability is unknown. | Disable Lite in the projected row. |
| `additional_tools` | An inference request has both a top-level `tools` array and a developer `additional_tools` item, and Lite support is unknown. | Omit the Lite declarations. |
| `tool_search_output` | Catalog projection enables tool search and its capability is unknown. | Disable search support in the projected row. |
| `configuration_update` | A projected row inherits update support and the model's capability is unknown. | Clear the inherited catalog flag. |
| `agent_message` | An inference request contains an actual item of that type without encrypted content. | Convert it to an ordinary user-message envelope. |
| `compaction_trigger` | A request contains an actual trigger item. | Generate a synthetic text summary. |

Each probe appends an invalid sentinel, uses `max_output_tokens: 1` and `store: false`, and has a three-second timeout. Rejection requires HTTP 400/422 with an error identifying the tested item as unsupported. Other outcomes remain unknown and retain inherited or native behavior. A loosely validating provider could generate up to one token. Results are not cached; catalog probes repeat on refresh and request probes repeat on applicable inference requests.

Catalog probes use `base_url + /responses`; request probes use the incoming path and effective model, omitting the model when HTTP leaves it to the provider. Mentions in text do not trigger request probes. A schema tool declaration does not prove acceptance of a separate input item. The current parser nevertheless treats a native inventory entry of type `tool_search` as a known positive capability, which skips that probe.

Codex uses `supports_reasoning_effort_updates` on the selected model when creating new updates and replaying saved ones. For a model without support, Codex uses request-level `reasoning.effort` and filters updates from the outgoing request. Saved history retains the updates, so Codex can replay them after switching back to a supported model. [Codex request builder](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/core/src/client.rs#L1182-L1209)

## Replayed input compatibility

The router filters replayed input on Codex model routes, including compaction. Set `responses_lite = false` to omit `additional_tools` without probing, even when it is the only tool declaration. Set `reasoning_effort_updates = false` to omit `configuration_update` items.

For other item types, use the [provider input filter](../README.md#transport). The Codex compaction adapter handles triggers and router checkpoints itself.

## Multi-agent v2 compatibility

The adapter renames the `collaboration` namespace to `collaboration_compat` upstream, removes `message.encrypted` from the `spawn_agent`, `send_message`, and `followup_task` schemas, maps replayed tool identities, and restores identities in returned calls. Encrypted agent messages pass through unchanged, including their envelopes. Only plaintext agent-message envelopes are converted after the rejection described above. Nested code-mode calls are not rewritten.

Restored collaboration message calls receive `encrypted_function_args: []` if that metadata is absent. Codex uses an explicit empty list for plaintext delivery and persistence; absence means encrypted handling. Preserve this distinction and any existing encryption metadata.

Subagent guidance lists non-hidden, currently listed source IDs from the routing catalog. Before remote discovery is ready it leaves the client's existing listing intact; a successful empty refresh clears the choices. Guidance currently reads source descriptions and reasoning levels, so donor-only inherited fields shown in the picker may be missing from it. IDs can also be listed even when they cannot be projected into the Codex picker.

Payloads needing no edit retain their bytes. The implementation opens only relevant JSON envelopes with `RawValue` to preserve opaque schema and payload depth. Its byte prefilter admits escaped names for correctness. Adapted SSE uses LF framing, forwards comments promptly, and removes literal CR/LF whitespace from rewritten JSON data without changing string contents; unmarked SSE passes through unchanged.

## Remote V2 compaction

Compaction is detected through `compaction_trigger` in normal Responses input; `/responses/compact` support does not establish trigger support. Providers without an explicit probe rejection receive native compaction requests. No compaction setting is required.

For synthetic compaction, the router sends full input history to the same provider over HTTP with tools disabled and the pinned Codex compaction prompt. Only a completed, nonempty text summary without tool calls, refusal, or errors becomes a checkpoint. The summary is stored as plaintext inside the router-marked checkpoint; there is no separate router-side history store. Prompt provenance and fetching are defined in [build.rs](../build.rs).

On continuation, the router hydrates its own checkpoints into text messages. Unknown opaque checkpoints pass through ordinary inference, but synthetic summarization rejects unknown checkpoints or unreadable encrypted reasoning rather than silently dropping them. Router checkpoints require the router for hydration and are not portable directly to OpenAI. Text summaries are lossy; Codex owns retained history and persistence.

Full history is required for synthetic compaction. Requests relying on `previous_response_id` may require a full-history retry. On explicit context-length HTTP 400 errors, the router retries after removing the oldest removable non-instruction item or call/result group, preserving paired calls/results and the latest user segment. This can omit earlier information.

HTTP JSON, SSE, and WebSocket replies are supported. Summary generation always uses HTTP, including for WebSocket clients, so the provider must expose the corresponding Responses HTTP endpoint. Disconnecting during SSE or WebSocket summary generation cancels the work.

## WebSocket routing

Codex's native routing hint selects a recognized local model's provider for the initial handshake; otherwise the request's authentication selects the provider. The router requires a real upstream handshake before accepting the client socket, including prewarm connections. Successful non-upgrade responses and HTTP 404/405/426/501 become HTTP 426 so the client can fall back to HTTP. Authentication, rate-limit, and server errors remain errors.

Every subsequent model request is routed again. Each client socket has one upstream connection, reused for requests to the same provider. When a subsequent inference request on the same client WebSocket selects a different provider, the router drops the old upstream connection immediately, cancelling unfinished inference and abandoning any queued or in-flight writes on it, before opening its replacement; switching back opens a fresh connection. A cross-provider request with `previous_response_id` receives a full-history retry error before the current connection is closed.

Requests without a model use the original handshake model or the provider selected by the handshake authentication. Control and unknown typed events stay on the current connection. Upstream writes remain ordered, while slow writes do not block preparation of later requests. Pending local summaries and replies survive switches. Client disconnects cancel pending work, including replacement handshakes. A rejected replacement upgrade emits an error and closes the client socket; an unexpected upstream disconnect also ends the client session.

There is no WebSocket-to-HTTP bridge for ordinary inference, so seamless switching to an HTTP-only provider is not guaranteed. Adapted handshakes disable `permessage-deflate`; request-body compression can remain enabled. WebSocket `forward` routes retain negotiated extensions.
