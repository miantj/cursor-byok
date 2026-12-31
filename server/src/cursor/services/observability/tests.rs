use std::time::Duration;

use crate::{model::CursorRunTraceSummary, store::BlobId};

use super::*;

async fn wait_for_running(store: &Store, request_id: &str) -> CursorRunTraceSummary {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(trace) = store.cursor_trace(request_id).await.unwrap() {
                return trace;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("trace must be inserted")
}

async fn wait_for_terminal(store: &Store, request_id: &str) -> CursorRunTraceSummary {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(trace) = store.cursor_trace(request_id).await.unwrap() {
                if trace.status != "running" {
                    return trace;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("trace must reach a terminal state")
}

#[tokio::test]
async fn records_summary_with_or_without_detailed_logging() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", directory.path().join("trace.db").display());
    let store = Store::connect(&url).await.unwrap();
    for (detailed, request_id, route, source) in [
        (false, "summary-only", "cursor_official", "cursor_official"),
        (true, "with-details", "local_byok", "byok_server"),
        (
            true,
            "official-details",
            "cursor_official",
            "cursor_official",
        ),
    ] {
        store.set_detailed_logging(detailed).await.unwrap();
        let recorder = CursorTraceRecorder::start(
            store.clone(),
            request_id.into(),
            Some("conversation"),
            route,
            Some("model"),
        );
        assert_eq!(recorder.request_id(), request_id);
        let running = wait_for_running(&store, request_id).await;
        assert_eq!(running.status, "running");
        assert_eq!(running.conversation_id.as_deref(), Some("conversation"));
        assert_eq!(running.model_id.as_deref(), Some("model"));
        assert_eq!(running.route, route);

        // All clones share counts and exactly one terminal write.
        let clone = recorder.clone();
        recorder.request(Bytes::from_static(b"request"));
        clone.response_started(200);
        clone.response(Bytes::from_static(b"first"));
        recorder.response(Bytes::from_static(b"second"));
        clone.finish("completed", None);
        recorder.response(Bytes::from_static(b"late"));
        recorder.finish("error", Some("late error".into()));
        drop(clone);
        drop(recorder);

        let trace = wait_for_terminal(&store, request_id).await;
        assert_eq!(trace.status, "completed");
        assert_eq!(trace.request_bytes, 7);
        assert_eq!(trace.response_bytes, 11);
        assert_eq!(trace.response_event_count, 2);
        assert_eq!(trace.http_status, Some(200));
        assert_eq!(trace.error_message, None);
        assert!(trace.first_response_at_ms.unwrap() >= trace.received_at_ms);
        assert!(trace.finished_at_ms.unwrap() >= trace.first_response_at_ms.unwrap());
        let artifacts = store.cursor_trace_artifacts(request_id).await.unwrap();
        if detailed {
            assert_eq!(artifacts.len(), 3);
            assert_eq!(artifacts[0].data, b"request");
            assert_eq!(artifacts[0].source, "cursor_client");
            assert_eq!(artifacts[0].artifact_type, "run_inference_request");
            assert_eq!(artifacts[1].data, b"first");
            assert_eq!(artifacts[1].source, source);
            assert_eq!(artifacts[1].artifact_type, "run_inference_response");
            assert_eq!(artifacts[2].data, b"second");
            assert_eq!(artifacts[2].metadata["byte_count"], 6);
        } else {
            assert!(artifacts.is_empty());
            let blob = store.get_blob(&BlobId::digest(b"request")).await.unwrap();
            assert!(blob.is_none());
        }
    }
    let traces = store.official_cursor_traces(10).await.unwrap();
    assert_eq!(traces.len(), 2);
    store.pool().close().await;
    let store = Store::connect(&url).await.unwrap();
    assert_eq!(
        store
            .cursor_trace("summary-only")
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
}

#[tokio::test]
async fn dropping_last_clone_cancels_and_explicit_error_is_preserved() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    store.set_detailed_logging(true).await.unwrap();
    let recorder =
        CursorTraceRecorder::start(store.clone(), "cancelled".into(), None, "local_byok", None);
    let clone = recorder.clone();
    recorder.request(Bytes::from_static(b"partial request"));
    drop(recorder);
    assert_eq!(
        wait_for_running(&store, "cancelled").await.status,
        "running"
    );
    clone.response(Bytes::from_static(b"partial response"));
    drop(clone);
    let trace = wait_for_terminal(&store, "cancelled").await;
    assert_eq!(trace.status, "cancelled");
    assert_eq!(trace.request_bytes, 15);
    assert_eq!(trace.response_bytes, 16);
    assert_eq!(trace.response_event_count, 1);
    assert_eq!(
        store
            .cursor_trace_artifacts("cancelled")
            .await
            .unwrap()
            .len(),
        2
    );

    let recorder = CursorTraceRecorder::start(
        store.clone(),
        "failed".into(),
        None,
        "cursor_official",
        None,
    );
    recorder.response_started(502);
    recorder.finish("error", Some("upstream unavailable".into()));
    let trace = wait_for_terminal(&store, "failed").await;
    assert_eq!(trace.status, "error");
    assert_eq!(trace.error_message.as_deref(), Some("upstream unavailable"));
    assert_eq!(trace.http_status, Some(502));
    assert_eq!(trace.response_event_count, 0);
    assert!(trace.first_response_at_ms.is_some());
}

#[tokio::test]
async fn start_does_not_block_on_sqlite_writes_and_cancellation_still_closes_row() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    let write = store.writes.lock().await;
    // Must return synchronously without waiting for the SQLite write lock.
    let recorder = CursorTraceRecorder::start(
        store.clone(),
        "cancelled-start".into(),
        None,
        "cursor_official",
        None,
    );
    drop(recorder);
    drop(write);
    let trace = wait_for_terminal(&store, "cancelled-start").await;
    assert_eq!(trace.status, "cancelled");
    assert!(trace.finished_at_ms.is_some());
}

#[tokio::test]
async fn duplicate_start_failure_does_not_modify_existing_trace() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    let first = CursorTraceRecorder::start(
        store.clone(),
        "duplicate".into(),
        None,
        "cursor_official",
        None,
    );
    wait_for_running(&store, "duplicate").await;
    let second =
        CursorTraceRecorder::start(store.clone(), "duplicate".into(), None, "local_byok", None);
    second.request(Bytes::from_static(b"wrong request"));
    second.finish("error", Some("wrong error".into()));
    first.request(Bytes::from_static(b"right request"));
    first.finish("completed", None);
    let trace = wait_for_terminal(&store, "duplicate").await;
    assert_eq!(trace.route, "cursor_official");
    assert_eq!(trace.status, "completed");
    assert_eq!(trace.request_bytes, 13);
    assert_eq!(trace.error_message, None);
}

#[tokio::test]
async fn capture_limits_never_truncate_summary_counts() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    store.set_detailed_logging(true).await.unwrap();
    let recorder = CursorTraceRecorder::start(
        store.clone(),
        "bounded-bytes".into(),
        None,
        "cursor_official",
        None,
    );
    recorder.request(Bytes::from(vec![b'x'; MAX_CAPTURE_BYTES + 1]));
    recorder.response(Bytes::from_static(b"omitted"));
    recorder.finish("completed", None);
    let trace = wait_for_terminal(&store, "bounded-bytes").await;
    assert_eq!(trace.request_bytes, (MAX_CAPTURE_BYTES + 1) as i64);
    assert_eq!(trace.response_bytes, 7);
    let artifacts = store.cursor_trace_artifacts("bounded-bytes").await.unwrap();
    assert_eq!(artifacts.len(), 1);
    assert_eq!(artifacts[0].data.len(), MAX_CAPTURE_BYTES);
    assert_eq!(artifacts[0].metadata["truncated"], true);
    assert_eq!(artifacts[0].metadata["byte_count"], MAX_CAPTURE_BYTES + 1);

    let recorder = CursorTraceRecorder::start(
        store.clone(),
        "bounded-chunks".into(),
        None,
        "cursor_official",
        None,
    );
    for _ in 0..MAX_CAPTURE_ARTIFACTS + 1 {
        recorder.response(Bytes::from_static(b"x"));
    }
    assert_eq!(
        recorder
            .inner
            .recording
            .lock()
            .as_ref()
            .unwrap()
            .data
            .artifacts
            .len(),
        MAX_CAPTURE_ARTIFACTS
    );
    // Don't write thousands of rows just to exercise the in-memory allocation cap.
    recorder
        .inner
        .recording
        .lock()
        .as_mut()
        .unwrap()
        .data
        .artifacts
        .clear();
    recorder.finish("completed", None);
    let trace = wait_for_terminal(&store, "bounded-chunks").await;
    assert_eq!(
        trace.response_event_count,
        (MAX_CAPTURE_ARTIFACTS + 1) as i64
    );
    assert_eq!(trace.response_bytes, (MAX_CAPTURE_ARTIFACTS + 1) as i64);
}

#[tokio::test]
async fn terminal_write_does_not_recreate_removed_rows_or_blobs() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    store.set_detailed_logging(true).await.unwrap();
    let recorder =
        CursorTraceRecorder::start(store.clone(), "cleared".into(), None, "local_byok", None);
    let received_at_ms = wait_for_running(&store, "cleared").await.received_at_ms;
    recorder.request(Bytes::from_static(b"deleted body"));
    store.clear_all_statistics_storage().await.unwrap();
    recorder.finish("completed", None);
    // The worker must not repopulate the deleted row or create an orphan blob.
    // A direct terminal-write check in the same transaction path is deterministic.
    let finish = CursorTraceFinish {
        status: "completed",
        error: None,
        finished_at_ms: now_ms(),
        data: CursorTraceData {
            request_bytes: 12,
            artifacts: vec![CursorTraceArtifactWrite {
                artifact_type: "run_inference_request",
                source: "cursor_client",
                data: b"deleted body".to_vec(),
                byte_count: 12,
                created_at_ms: now_ms(),
            }],
            ..CursorTraceData::default()
        },
    };
    store
        .finish_cursor_trace("cleared", received_at_ms, &finish)
        .await
        .unwrap();
    assert!(store.cursor_trace("cleared").await.unwrap().is_none());
    assert!(store
        .cursor_trace_artifacts("cleared")
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .get_blob(&BlobId::digest(b"deleted body"))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn detail_failure_does_not_lose_summary_or_leave_partial_artifacts() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    store.set_detailed_logging(true).await.unwrap();
    sqlx::query("CREATE TRIGGER reject_second_trace_artifact BEFORE INSERT ON cursor_run_trace_artifacts WHEN NEW.seq = 1 BEGIN SELECT RAISE(ABORT, 'injected detail failure'); END")
        .execute(store.pool()).await.unwrap();
    let recorder = CursorTraceRecorder::start(
        store.clone(),
        "failed-detail".into(),
        None,
        "local_byok",
        None,
    );
    recorder.request(Bytes::from_static(b"first"));
    recorder.response(Bytes::from_static(b"second"));
    recorder.finish("completed", None);
    let trace = wait_for_terminal(&store, "failed-detail").await;
    assert_eq!(trace.status, "completed");
    assert_eq!(trace.request_bytes, 5);
    assert_eq!(trace.response_bytes, 6);
    assert!(store
        .cursor_trace_artifacts("failed-detail")
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .get_blob(&BlobId::digest(b"first"))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn deferred_trace_skips_db_when_unused_and_preserves_monotonic_counts_when_activated() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();

    // Unused deferred trace writes nothing on finish or drop.
    let unused = CursorTraceRecorder::start_deferred(
        store.clone(),
        "deferred-unused".into(),
        Some("conv"),
        "local_byok",
        Some("model"),
    );
    unused.request(Bytes::from_static(b"prewarm"));
    unused.response_started(200);
    unused.response(Bytes::from_static(b"ready"));
    unused.finish("cancelled", None);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(store
        .cursor_trace("deferred-unused")
        .await
        .unwrap()
        .is_none());

    // Activated deferred trace keeps summary bytes even beyond capture cap and
    // measures first_response_at_ms from the first post-adoption response, not prewarm RunReady.
    let adopted = CursorTraceRecorder::start_deferred(
        store.clone(),
        "deferred-adopted".into(),
        Some("conv"),
        "local_byok",
        Some("model"),
    );
    adopted.request(Bytes::from(vec![b'x'; MAX_CAPTURE_BYTES + 10]));
    adopted.response_started(200);
    adopted.response(Bytes::from_static(b"ready"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(adopted.activate());
    assert!(!adopted.activate());
    tokio::time::sleep(Duration::from_millis(20)).await;
    adopted.response(Bytes::from_static(b"delta"));
    adopted.finish("completed", None);

    let trace = wait_for_terminal(&store, "deferred-adopted").await;
    assert_eq!(trace.status, "completed");
    assert_eq!(trace.request_bytes, (MAX_CAPTURE_BYTES + 10) as i64);
    assert_eq!(trace.response_bytes, 10);
    assert_eq!(trace.response_event_count, 2);
    assert!(
        trace.first_response_at_ms.unwrap() >= trace.received_at_ms + 15,
        "adopted prewarm first_response_at_ms ({:?}) must reflect post-adoption response, not received_at_ms ({})",
        trace.first_response_at_ms,
        trace.received_at_ms
    );
    assert!(trace.finished_at_ms.unwrap() >= trace.first_response_at_ms.unwrap());

    // Activated deferred trace that finishes without any post-adoption response
    // leaves first_response_at_ms unset rather than reporting a 0ms response.
    let adopted_no_reply = CursorTraceRecorder::start_deferred(
        store.clone(),
        "deferred-adopted-no-reply".into(),
        Some("conv"),
        "local_byok",
        Some("model"),
    );
    adopted_no_reply.response_started(200);
    adopted_no_reply.response(Bytes::from_static(b"ready"));
    assert!(adopted_no_reply.activate());
    adopted_no_reply.finish("cancelled", None);
    let trace = wait_for_terminal(&store, "deferred-adopted-no-reply").await;
    assert_eq!(trace.status, "cancelled");
    assert_eq!(trace.first_response_at_ms, None);
}

#[tokio::test]
async fn control_frames_and_http_status_do_not_stamp_first_response_at_ms() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!(
        "sqlite://{}",
        directory.path().join("trace.db").display()
    ))
    .await
    .unwrap();
    let recorder = CursorTraceRecorder::start(
        store.clone(),
        "local-byok-ttfr".into(),
        Some("conv"),
        "local_byok",
        Some("model"),
    );
    recorder.set_http_status(200);
    recorder.response_control(Bytes::from_static(b"run-ready"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    recorder.response(Bytes::from_static(b"first-token"));
    recorder.finish("completed", None);

    let trace = wait_for_terminal(&store, "local-byok-ttfr").await;
    assert_eq!(trace.http_status, Some(200));
    assert_eq!(trace.response_event_count, 2);
    assert!(
        trace.first_response_at_ms.unwrap() >= trace.received_at_ms + 15,
        "first_response_at_ms ({:?}) must reflect first real response, not RunReady at {}",
        trace.first_response_at_ms,
        trace.received_at_ms
    );

    let control_only = CursorTraceRecorder::start(
        store.clone(),
        "local-byok-control-only".into(),
        Some("conv"),
        "local_byok",
        Some("model"),
    );
    control_only.set_http_status(200);
    control_only.response_control(Bytes::from_static(b"run-ready"));
    control_only.finish("completed", None);
    let trace = wait_for_terminal(&store, "local-byok-control-only").await;
    assert_eq!(trace.http_status, Some(200));
    assert_eq!(trace.first_response_at_ms, None);
}
