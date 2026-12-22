//! A restart must recover the engine from its durable seams alone: the projection's rows are read back, the
//! log is replayed from the cursor those rows reached, and appends continue where the log left off.

use spica_engine::ExecutionState;

use spica_testing::{engine_over, entry_count, execution_until, flow_until};

const DEFINITION: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

/// The server a caller stopped must come back as it was, and the log it resumes must be the same history —
/// replayed, not rewritten: a restart that appended its own replay would record every state twice.
#[tokio::test]
async fn a_restart_recovers_the_state_and_continues_the_log() {
    let log_dir = tempfile::tempdir().expect("a temporary directory is available");
    let storage_dir = tempfile::tempdir().expect("a temporary directory is available");

    let (engine, logstream) = engine_over(log_dir.path(), storage_dir.path()).await;
    engine
        .create_flow("orders", DEFINITION)
        .await
        .expect("the flow is created");
    flow_until(&engine, "orders").await;
    engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the run is created");
    execution_until(&engine, "run-1", |run| {
        matches!(run.status.state, ExecutionState::Completed(_))
    })
    .await;
    let entries = entry_count(&logstream).await;
    assert!(entries > 0, "the run recorded its progress on the log");
    let activities = engine
        .list_activities("run-1")
        .await
        .expect("the read succeeds");
    assert_eq!(activities.len(), 1, "the first run has one activity");
    assert_eq!(
        activities[0].meta.name.as_str(),
        "run-1.1",
        "the first generated name takes the initial sequence"
    );
    drop(engine);
    drop(logstream);

    let (engine, logstream) = engine_over(log_dir.path(), storage_dir.path()).await;
    assert_eq!(
        engine.list_flows().await.expect("the read succeeds").len(),
        1,
        "the flow survived the restart"
    );
    let run = execution_until(&engine, "run-1", |run| {
        matches!(run.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        engine
            .list_executions()
            .await
            .expect("the read succeeds")
            .len(),
        1,
        "the run survived the restart"
    );
    assert_eq!(
        engine
            .list_activities("run-1")
            .await
            .expect("the read succeeds")
            .len(),
        1,
        "the run's activity survived the restart"
    );
    assert_eq!(
        entry_count(&logstream).await,
        entries,
        "the restart replays the log without appending to it"
    );

    engine
        .create_flow("orders-2", DEFINITION)
        .await
        .expect("the flow is created after the restart");
    flow_until(&engine, "orders-2").await;
    assert_eq!(
        entry_count(&logstream).await,
        entries + 2,
        "the next request appends its flow and version after the recovered position"
    );
    assert_eq!(
        engine
            .get_execution("run-1")
            .await
            .expect("the read succeeds"),
        Some(run),
        "the recovered run is unchanged"
    );

    engine
        .create_execution("run-2", "orders", None, None)
        .await
        .expect("the second run is created");
    execution_until(&engine, "run-2", |run| {
        matches!(run.status.state, ExecutionState::Completed(_))
    })
    .await;
    let activities = engine
        .list_activities("run-2")
        .await
        .expect("the read succeeds");
    assert_eq!(activities.len(), 1, "the second run has one activity");
    assert_eq!(
        activities[0].meta.name.as_str(),
        "run-2.2",
        "the generated-name sequence resumes above every recovered name"
    );
}
