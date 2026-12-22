//! Local-loop prompt and tool defaults for Cursor 3.35.11.
use super::codec::{
    run_inference_flag_value::Value, RunInferenceAgentModeConfig, RunInferenceAskQuestionConfig,
    RunInferenceFlagValue, RunInferencePromptModelMetadata,
};

pub(super) fn local_loop_defaults() -> RunInferencePromptModelMetadata {
    // A nonempty flag map replaces, rather than merges with, the client's pinned defaults.
    // Preserve all fourteen pinned values and the pre-field all-static tool layout.
    let feature_flags = [
        ("closeStdin", Value::BoolValue(true)),
        ("disableBackgroundTaskFollowUp", Value::BoolValue(false)),
        ("enableAwaitForSubagents", Value::BoolValue(true)),
        ("enableBackgroundTaskProgress", Value::BoolValue(true)),
        ("enableBoundedSubagentAwait", Value::BoolValue(true)),
        ("enableDebugSubagent", Value::BoolValue(true)),
        ("enableEmptyResponseRetry", Value::BoolValue(true)),
        ("enableExploreSubagent", Value::BoolValue(true)),
        ("enableReadToolNegativeOffset", Value::BoolValue(true)),
        ("enableSandboxSharedBuildCache", Value::BoolValue(true)),
        ("nalLoopDetection", Value::BoolValue(true)),
        ("outputNotificationLimit", Value::NumberValue(1000.0)),
        ("subagentSupportInterrupt", Value::BoolValue(true)),
        ("useClientSideSubagent", Value::BoolValue(true)),
        (
            "dynamicToolProfile",
            Value::StringValue("all-static".into()),
        ),
    ]
    .into_iter()
    .map(|(key, value)| (key.into(), RunInferenceFlagValue { value: Some(value) }))
    .collect();

    // The local-loop router supports these five modes; Ask's config ID is "chat".
    // The client handles Ask's read-only restrictions; do not offer AskQuestion in Ask.
    let agent_mode_configs = [
        ("agent", true),
        ("plan", true),
        ("chat", false),
        ("debug", true),
        ("multitask", true),
    ]
    .into_iter()
    .map(
        |(mode_id, enable_ask_question_tool)| RunInferenceAgentModeConfig {
            mode_id: mode_id.into(),
            enable_ask_question_tool,
            switch_mode_tool_config: None,
        },
    )
    .collect();

    RunInferencePromptModelMetadata {
        feature_flags,
        agent_mode_configs,
        use_new_plan_mode_prompts: Some(false),
        ask_question_config: Some(RunInferenceAskQuestionConfig {
            tool_name: "AskQuestion".into(),
            auto_reject_first: false,
        }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::cursor::inference::codec::{
        run_inference_server_message, RunInferenceRunReady, RunInferenceServerMessage,
    };

    #[test]
    fn run_ready_defaults_preserve_pinned_flags_and_supported_modes() {
        let ready = RunInferenceServerMessage {
            message: Some(run_inference_server_message::Message::RunReady(
                RunInferenceRunReady {
                    prompt_model_metadata: Some(RunInferencePromptModelMetadata {
                        effort_level: Some("high".into()),
                        supports_assistant_message_prefill: false,
                        ..local_loop_defaults()
                    }),
                    accepts_agent_events: false,
                    ..Default::default()
                },
            )),
            seq: 1,
        };

        let decoded = RunInferenceServerMessage::decode(ready.encode_to_vec().as_slice()).unwrap();
        let Some(run_inference_server_message::Message::RunReady(decoded)) = decoded.message else {
            panic!("expected run ready");
        };
        assert!(!decoded.accepts_agent_events);
        let metadata = decoded.prompt_model_metadata.unwrap();
        assert_eq!(metadata.feature_flags.len(), 15);
        for key in [
            "closeStdin",
            "enableAwaitForSubagents",
            "enableBackgroundTaskProgress",
            "enableBoundedSubagentAwait",
            "enableDebugSubagent",
            "enableEmptyResponseRetry",
            "enableExploreSubagent",
            "enableReadToolNegativeOffset",
            "enableSandboxSharedBuildCache",
            "nalLoopDetection",
            "subagentSupportInterrupt",
            "useClientSideSubagent",
        ] {
            assert_eq!(
                metadata.feature_flags[key].value,
                Some(Value::BoolValue(true))
            );
        }
        assert_eq!(
            metadata.feature_flags["disableBackgroundTaskFollowUp"].value,
            Some(Value::BoolValue(false))
        );
        assert_eq!(
            metadata.feature_flags["outputNotificationLimit"].value,
            Some(Value::NumberValue(1000.0))
        );
        assert_eq!(
            metadata.feature_flags["dynamicToolProfile"].value,
            Some(Value::StringValue("all-static".into()))
        );
        assert_eq!(metadata.effort_level.as_deref(), Some("high"));
        assert!(!metadata.supports_assistant_message_prefill);

        assert_eq!(
            metadata
                .agent_mode_configs
                .iter()
                .map(|row| (row.mode_id.as_str(), row.enable_ask_question_tool))
                .collect::<Vec<_>>(),
            [
                ("agent", true),
                ("plan", true),
                ("chat", false),
                ("debug", true),
                ("multitask", true)
            ]
        );
        assert!(metadata
            .agent_mode_configs
            .iter()
            .all(|row| row.switch_mode_tool_config.is_none()));
        assert_eq!(metadata.use_new_plan_mode_prompts, Some(false));
        assert_eq!(
            metadata.ask_question_config,
            Some(RunInferenceAskQuestionConfig {
                tool_name: "AskQuestion".into(),
                auto_reject_first: false,
            })
        );
    }
}
