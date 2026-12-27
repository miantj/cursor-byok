-- Drops obsolete pre-local_loop agent state tables and removes orphaned CAS blobs
-- while preserving llm_calls, llm_call_requests, llm_call_response_chunks,
-- cursor_run_traces, cursor_run_trace_artifacts, active trace blobs,
-- model_configs, and service_settings.
-- Index cursor_run_trace_artifacts(blob_id) first so deleting blobs does not
-- trigger an O(N*M) foreign-key table scan under PRAGMA foreign_keys = ON.
CREATE INDEX IF NOT EXISTS cursor_run_trace_artifacts_blob
ON cursor_run_trace_artifacts(blob_id);

DROP TABLE IF EXISTS tool_round_calls;
DROP TABLE IF EXISTS tool_rounds;
DROP TABLE IF EXISTS input_anchors;
DROP TABLE IF EXISTS checkpoint_messages;
DROP TABLE IF EXISTS runs;
DROP TABLE IF EXISTS conversation_checkpoints;
DROP TABLE IF EXISTS messages;
DROP TABLE IF EXISTS conversations;
DROP TABLE IF EXISTS blob_edges;

DELETE FROM blobs
WHERE NOT EXISTS (
    SELECT 1
    FROM cursor_run_trace_artifacts a
    WHERE a.blob_id = blobs.blob_id
);
