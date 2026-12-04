CREATE INDEX IF NOT EXISTS llm_calls_conversation
    ON llm_calls(conversation_id, created_at_ms DESC);
