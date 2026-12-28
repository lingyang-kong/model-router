use serde::Deserialize;

#[cfg_attr(test, derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capabilities {
    /// Allow model routing over WebSockets. Defaults to false.
    pub websocket: Option<bool>,
    /// Accept compressed request bodies. Set false to decode before forwarding.
    pub compressed_requests: Option<bool>,

    /// Set false to summarize full input over HTTP for compaction.
    pub compaction_trigger: Option<bool>,
    /// Set false to translate plaintext agent messages into user messages.
    pub agent_message: Option<bool>,
    /// Preserve encrypted agent messaging. Defaults to false.
    pub encrypted_agent_message: Option<bool>,

    /// Set false to remove service tiers and their defaults.
    pub service_tiers: Option<bool>,
    /// Replace the available tier IDs. The auto and default tiers are implicit.
    pub service_tier_ids: Option<Vec<String>>,
    /// Set false to clear available access programs.
    pub access_programs: Option<bool>,

    /// Set false to translate Responses Lite requests to classic Responses.
    pub responses_lite: Option<bool>,
    /// Advertise support for experimental History and Notes context.
    pub history_notes: Option<bool>,

    /// Set false to remove hosted web search tools and calls.
    pub web_search: Option<bool>,
    /// Set false to remove tool search declarations, calls and outputs.
    pub tool_search: Option<bool>,
    /// Set false to strip namespaces from replayed tool calls and outputs.
    pub tool_call_namespace: Option<bool>,
    /// Set false to convert readable standalone tool output to tool messages.
    pub standalone_tool_output: Option<bool>,

    /// Advertise image input support.
    pub images: Option<bool>,
    /// Advertise support for original image detail.
    pub image_detail_original: Option<bool>,
    /// Set false to drop replayed image generation calls.
    pub image_generation: Option<bool>,

    /// Set false to apply the latest reasoning effort to the whole request.
    pub reasoning_effort_updates: Option<bool>,
    /// Advertise reasoning summary support.
    pub reasoning_summary: Option<bool>,
    /// Default reasoning summary mode advertised to the client.
    pub reasoning_summary_default: Option<String>,

    /// Advertise response verbosity support.
    pub verbosity: Option<bool>,
    /// Default response verbosity advertised to the client.
    pub verbosity_default: Option<String>,
}

impl Capabilities {
    pub(crate) fn supports_websocket(&self) -> bool {
        self.websocket == Some(true)
    }

    pub(crate) fn supports_encrypted_agent_messages(&self) -> bool {
        self.encrypted_agent_message == Some(true)
    }

    pub(crate) fn requires_uncompressed_requests(&self) -> bool {
        self.compressed_requests == Some(false)
    }

    pub(crate) fn provider_only(&self) -> [(&'static str, Option<bool>); 5] {
        [
            ("websocket", self.websocket),
            ("compressed_requests", self.compressed_requests),
            ("compaction_trigger", self.compaction_trigger),
            ("agent_message", self.agent_message),
            ("encrypted_agent_message", self.encrypted_agent_message),
        ]
    }

    pub(crate) fn with_overrides(&self, overrides: Self) -> anyhow::Result<Self> {
        for (name, value) in overrides.provider_only() {
            if value.is_some() {
                anyhow::bail!("{name} must be set at provider scope");
            }
        }
        let mut resolved = self.clone();
        macro_rules! apply {
            ($($field:ident),+ $(,)?) => {
                $(if overrides.$field.is_some() {
                    resolved.$field = overrides.$field;
                })+
            };
        }
        apply!(
            service_tiers,
            service_tier_ids,
            access_programs,
            responses_lite,
            history_notes,
            web_search,
            tool_search,
            tool_call_namespace,
            standalone_tool_output,
            images,
            image_detail_original,
            image_generation,
            reasoning_effort_updates,
            reasoning_summary,
            reasoning_summary_default,
            verbosity,
            verbosity_default,
        );
        Ok(resolved)
    }
}
