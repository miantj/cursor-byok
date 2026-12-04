//! Single source of truth for Cursor RPC paths intercepted by the local server.

pub const RUN_SSE: &str = "/agent.v1.AgentService/RunSSE";
pub const BIDI_APPEND: &str = "/aiserver.v1.BidiService/BidiAppend";

// Compatibility routes only mocked for local-token sessions (real accounts bypass MITM).
pub const AVAILABLE_DOCS: &str = "/aiserver.v1.AiService/AvailableDocs";
pub const EFFECTIVE_USER_PLUGINS: &str = "/aiserver.v1.DashboardService/GetEffectiveUserPlugins";
pub const USER_PRIVACY_MODE: &str = "/aiserver.v1.DashboardService/GetUserPrivacyMode";
pub const UPDATE_CONVERSATION_METADATA: &str = "/agent.v1.AgentService/UpdateConversationMetadata";

pub const AI_GET_SERVER_CONFIG: &str = "/aiserver.v1.AiService/GetServerConfig";
pub const SERVER_CONFIG_GET: &str = "/aiserver.v1.ServerConfigService/GetServerConfig";
pub const AVAILABLE_MODELS: &str = "/aiserver.v1.AiService/AvailableModels";
pub const AGENT_GET_USABLE_MODELS: &str = "/agent.v1.AgentService/GetUsableModels";
pub const AI_GET_USABLE_MODELS: &str = "/aiserver.v1.AiService/GetUsableModels";
pub const WRITE_GIT_COMMIT_MESSAGE: &str = "/aiserver.v1.AiService/WriteGitCommitMessage";
pub const IS_CONNECTED: &str = "/aiserver.v1.NetworkService/IsConnected";
pub const AGENT_DEFAULT_MODEL_FOR_CLI: &str = "/agent.v1.AgentService/GetDefaultModelForCli";
pub const AI_DEFAULT_MODEL_FOR_CLI: &str = "/aiserver.v1.AiService/GetDefaultModelForCli";
pub const AI_DEFAULT_MODEL: &str = "/aiserver.v1.AiService/GetDefaultModel";
pub const DEFAULT_MODEL_NUDGE_DATA: &str = "/aiserver.v1.AiService/GetDefaultModelNudgeData";
pub const NEW_CHAT_NUDGE_MODEL_PICKER: &str =
    "/agent.v1.AgentService/GetNewChatNudgeParameterizedModelPicker";

pub const GET_EMAIL: &str = "/aiserver.v1.AuthService/GetEmail";
pub const GET_USER_META: &str = "/aiserver.v1.AuthService/GetUserMeta";
pub const GET_ME: &str = "/aiserver.v1.DashboardService/GetMe";
pub const GET_TEAMS: &str = "/aiserver.v1.DashboardService/GetTeams";
pub const GET_USER_PROFILE: &str = "/aiserver.v1.DashboardService/GetUserProfile";
pub const GET_CURRENT_PERIOD_USAGE: &str = "/aiserver.v1.DashboardService/GetCurrentPeriodUsage";
pub const GET_USAGE_LIMIT_STATUS: &str =
    "/aiserver.v1.DashboardService/GetUsageLimitStatusAndActiveGrants";

pub const KNOWLEDGE_BASE_ADD: &str = "/aiserver.v1.AiService/KnowledgeBaseAdd";
pub const KNOWLEDGE_BASE_LIST: &str = "/aiserver.v1.AiService/KnowledgeBaseList";
pub const KNOWLEDGE_BASE_UPDATE: &str = "/aiserver.v1.AiService/KnowledgeBaseUpdate";
pub const KNOWLEDGE_BASE_REMOVE: &str = "/aiserver.v1.AiService/KnowledgeBaseRemove";

pub const BOOTSTRAP_STATSIG: &str = "/aiserver.v1.AnalyticsService/BootstrapStatsig";
pub const FULL_STRIPE_PROFILE: &str = "/auth/full_stripe_profile";
pub const STRIPE_PROFILE: &str = "/auth/stripe_profile";

pub(crate) fn is_local_token_only_path(path: &str) -> bool {
    matches!(
        path,
        AVAILABLE_DOCS | EFFECTIVE_USER_PLUGINS | USER_PRIVACY_MODE | UPDATE_CONVERSATION_METADATA
    )
}

pub(crate) fn is_local_path(path: &str) -> bool {
    matches!(
        path,
        RUN_SSE
            | BIDI_APPEND
            | AI_GET_SERVER_CONFIG
            | SERVER_CONFIG_GET
            | AVAILABLE_MODELS
            | AGENT_GET_USABLE_MODELS
            | AI_GET_USABLE_MODELS
            | AGENT_DEFAULT_MODEL_FOR_CLI
            | AI_DEFAULT_MODEL_FOR_CLI
            | AI_DEFAULT_MODEL
            | DEFAULT_MODEL_NUDGE_DATA
            | NEW_CHAT_NUDGE_MODEL_PICKER
            | GET_EMAIL
            | GET_USER_META
            | GET_ME
            | GET_TEAMS
            | GET_USER_PROFILE
            | GET_CURRENT_PERIOD_USAGE
            | GET_USAGE_LIMIT_STATUS
            | KNOWLEDGE_BASE_ADD
            | KNOWLEDGE_BASE_LIST
            | KNOWLEDGE_BASE_UPDATE
            | KNOWLEDGE_BASE_REMOVE
            | WRITE_GIT_COMMIT_MESSAGE
            | IS_CONNECTED
            | BOOTSTRAP_STATSIG
            | FULL_STRIPE_PROFILE
            | STRIPE_PROFILE
    )
}
