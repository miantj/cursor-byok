---
name: cursor-prefix-stability
description: Implement and review Cursor BYOK conversation projection with append-only provider history and prefix-cache stability. Use when changing RunInference translation, model projection, provider history serialization, prompt-cache keys, or context-summarization invocation handling under server.
---

# Cursor prefix stability

On Cursor 3.35+ `local_loop`, Cursor owns conversation state and sends the current message history on each `RunInference` call. cursor-byok translates that history and must keep provider-visible prefixes stable.

```text
Cursor RunInference
→ server/src/cursor/inference/codec.rs          Connect frames
→ server/src/cursor/inference/translate.rs      Cursor messages → ModelInvocation
→ server/src/model/projection.rs                Canonical projected history
→ server/src/provider/                          Provider serialization and routing
```

Do not solve prefix instability independently in each provider adapter. Produce one stable canonical history before dispatching to OpenAI Responses, OpenAI Chat, or Anthropic.

## Required invariants

- Keep translated history order identical to the Cursor request. Never edit, remove, merge, reorder, or regenerate an earlier message unless Cursor itself replaced the history.
- Keep `PromptSpec.instructions` and tool definitions byte-stable when their inputs have not changed. Deterministic ordering is required; do not use unordered iteration in provider-visible output.
- Cursor context-summarization invocations set `ModelInvocation.compaction = true`. `ProviderRouter` must not backfill reasoning for those calls.
- Prompt-cache keys must stay conversation-scoped and length-bounded.
- Provider replay payloads (Anthropic thinking signatures, Chat `reasoning_content`, Responses reasoning items) must round-trip through Cursor `reasoning_parts` (`signature` / `redacted_data`). Do not drop `ProviderReplayState` or invent a local checkpoint.

## Change workflow

Trace the whole path that applies:

```text
RunInference request
→ translate.rs history and tools
→ projected ModelRequest
→ provider serialization
```

If a proposed change rewrites an earlier provider-visible value, keep the rewrite inside the current Cursor-supplied history rather than inventing local checkpoint state.

## Verification

```bash
cargo test --lib cursor::inference
cargo test --lib provider
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

Do not repair unrelated dirty-worktree failures while validating. Report them separately.
