//! A restart must recover the engine from its durable seams alone: the projection's rows are read back, the
//! log is replayed from the cursor those rows reached, and appends continue where the log left off.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use spica_engine::{
    Engine, EngineBuilder, Execution, ExecutionError, ExecutionState, LogStream, Storage,
};
use spica_logstream_rocksdb::RocksDbLogStream;
use spica_storage_rocksdb::RocksDbStorage;

const DEFINITION: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

/// RocksDB releases a directory only once its last handle is dropped, and the runtime keeps its handles a
/// moment after the engine it served is gone — so a reopen waits for the lock instead of assuming the
/// shutdown has already run.
async fn reopen<T>(mut open: impl FnMut() -> Result<T, ExecutionError>) -> T {
    for _ in 0..500 {
        if let Ok(seam) = open() {
            return seam;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the durable seams did not reopen in time");
}

/// An engine over the durable seams at `log` and `storage`, with the log handle a test reads back.
async fn engine_over(log: &Path, storage: &Path) -> (Engine, Arc<dyn LogStream>) {
    let logstream: Arc<dyn LogStream> = Arc::new(reopen(|| RocksDbLogStream::open(log)).await);
    let projection: Arc<dyn Storage> = Arc::new(reopen(|| RocksDbStorage::open(storage)).await);
    let engine = EngineBuilder::new(Arc::clone(&logstream), projection)
        .build()
        .await
        .expect("the engine builds");
    (engine, logstream)
}

/// Wait until the named Flow reads back at all: a request answers once its entry is durable, but the
/// projection catches up a moment later.
async fn flow_until(engine: &Engine, name: &str) {
    for _ in 0..200 {
        if engine
            .get_flow(name)
            .await
            .expect("the read succeeds")
            .is_some()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create the flow {name:?} in time");
}

/// Wait until the named Execution reads back in the state the run is expected to reach.
async fn execution_until(
    engine: &Engine,
    name: &str,
    done: impl Fn(&Execution) -> bool,
) -> Execution {
    for _ in 0..500 {
        if let Some(execution) = engine.get_execution(name).await.expect("the read succeeds")
            && done(&execution)
        {
            return execution;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not move the execution {name:?} to the expected state in time");
}

async fn entry_count(logstream: &Arc<dyn LogStream>) -> u64 {
    let mut count = 0;
    let mut position = 1;
    while logstream
        .stream_read(position)
        .await
        .expect("the read succeeds")
        .is_some()
    {
        count += 1;
        position += 1;
    }
    count
}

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
        entries + 1,
        "the next request appends after the recovered position"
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
