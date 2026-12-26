use serde::Deserialize;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capabilities {
    pub websocket: Option<bool>,
    pub compressed_requests: Option<bool>,
    pub service_tiers: Option<bool>,
    pub service_tier_ids: Option<Vec<String>>,
    pub web_search: Option<bool>,
    pub access_programs: Option<bool>,
    pub history_notes: Option<bool>,
    pub responses_lite: Option<bool>,
    pub tool_search: Option<bool>,
    pub image_generation: Option<bool>,
    pub standalone_tool_output: Option<bool>,
    pub tool_call_namespace: Option<bool>,
    pub image_detail_original: Option<bool>,
    pub images: Option<bool>,
    pub reasoning_effort_updates: Option<bool>,
    pub reasoning_summary: Option<bool>,
    pub reasoning_summary_default: Option<String>,
    pub verbosity: Option<bool>,
    pub verbosity_default: Option<String>,
    pub agent_message: Option<bool>,
    pub encrypted_agent_message: Option<bool>,
    pub compaction_trigger: Option<bool>,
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

    pub(crate) fn with_overrides(&self, overrides: Self) -> anyhow::Result<Self> {
        for (name, value) in [
            ("websocket", overrides.websocket),
            ("compressed_requests", overrides.compressed_requests),
            ("agent_message", overrides.agent_message),
            ("encrypted_agent_message", overrides.encrypted_agent_message),
            ("compaction_trigger", overrides.compaction_trigger),
        ] {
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
            web_search,
            access_programs,
            history_notes,
            responses_lite,
            tool_search,
            image_generation,
            standalone_tool_output,
            tool_call_namespace,
            image_detail_original,
            images,
            reasoning_effort_updates,
            reasoning_summary,
            reasoning_summary_default,
            verbosity,
            verbosity_default,
        );
        Ok(resolved)
    }
}
