use serde::Deserialize;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capabilities {
    pub service_tiers: Option<bool>,
    pub service_tier_ids: Option<Vec<String>>,
    pub web_search: Option<bool>,
    pub access_programs: Option<bool>,
    pub history_notes: Option<bool>,
    pub responses_lite: Option<bool>,
    pub tool_search: Option<bool>,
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
    pub(crate) fn validate_model_scope(&self) -> anyhow::Result<()> {
        if self.agent_message.is_some() || self.encrypted_agent_message.is_some() {
            anyhow::bail!(
                "agent_message and encrypted_agent_message must be set at provider scope"
            );
        }
        Ok(())
    }

    pub(crate) fn apply_overrides(&mut self, overrides: &Self) {
        macro_rules! apply {
            ($($field:ident),+ $(,)?) => {
                $(if let Some(value) = &overrides.$field {
                    self.$field = Some(value.clone());
                })+
            };
        }
        apply!(
            service_tiers,
            service_tier_ids,
            web_search,
            access_programs,
            history_notes,
            tool_search,
            image_detail_original,
            images,
            reasoning_effort_updates,
            reasoning_summary,
            reasoning_summary_default,
            verbosity,
            verbosity_default,
        );
    }
}
