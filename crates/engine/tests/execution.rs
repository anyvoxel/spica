//! An Execution goes from a request to a row through the whole chain, so these tests drive the engine the
//! way a caller does — ask, then read — instead of reaching into the runtime.

use std::sync::Arc;
use std::time::Duration;

use spica_engine::{
    Engine, EngineBuilder, Execution, ExecutionError, InMemoryLogStream, InMemoryStorage,
    LogStream, ObjectKind, Storage,
};

/// The definition every flow starts with: an execution only needs a published version to pin, since the
/// engine does not interpret definitions.
const INITIAL: &str = r#"{"StartAt":"Init","States":{}}"#;

/// An engine over fresh in-memory seams, with the log it was built on.
async fn engine() -> (Engine, Arc<dyn LogStream>) {
    let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
    let storage: Arc<dyn Storage> = Arc::new(InMemoryStorage::default());
    let engine = EngineBuilder::new(Arc::clone(&logstream), storage)
        .build()
        .await
        .expect("the engine builds");
    (engine, logstream)
}

/// Wait until the named Execution reads back. A request answers once its write is durable, but the
/// projection catches up a moment later, so what a caller waits on is still the state it produces.
async fn execution_once_there(engine: &Engine, name: &str) -> Execution {
    for _ in 0..200 {
        if let Some(execution) = engine.get_execution(name).await.expect("the read succeeds") {
            return execution;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create the execution {name:?} in time");
}

/// Wait until the named Flow reads back at `latest_version`. A create answers once durable, but the
/// projection catches up a moment later — and an execution resolves its flow from the projection, so a
/// caller that creates one straight after the flow waits for the row the way any reader would.
async fn flow_once_at(engine: &Engine, name: &str, latest_version: u64) {
    for _ in 0..200 {
        if engine
            .get_flow(name)
            .await
            .expect("the read succeeds")
            .is_some_and(|flow| flow.latest_version == latest_version)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not move {name:?} to version {latest_version} in time");
}

/// An Execution names a version, not a flow: the version's owner already names its flow and pins that
/// incarnation, so the row itself carries only the version reference.
#[tokio::test]
async fn a_created_execution_names_the_version_it_runs() {
    let (engine, _) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    let created = engine
        .create_execution("run-1", "orders", None)
        .await
        .expect("the request is accepted");
    let read_back = execution_once_there(&engine, "run-1").await;

    assert_eq!(
        created, read_back,
        "the answer is the row the projection applied"
    );
    assert_eq!(created.flow_version.kind, ObjectKind::FlowVersion);
    assert_eq!(
        created.flow_version.name.as_str(),
        "orders.v1",
        "without a version, the create pins the one the flow names"
    );
    assert!(!created.meta.uid.as_str().is_empty(), "a uid was minted");

    let flow = engine
        .get_flow("orders")
        .await
        .expect("the read succeeds")
        .expect("orders was created");
    let version = engine
        .get_flow_version("orders", 1)
        .await
        .expect("the read succeeds")
        .expect("v1 was written with the flow");
    assert_eq!(
        created.flow_version.uid, version.meta.uid,
        "the row pins the version's own incarnation"
    );
    assert_eq!(
        version
            .meta
            .owner
            .as_ref()
            .expect("a version belongs to its flow")
            .uid,
        flow.meta.uid,
        "the flow is reached through the version's owner"
    );

    let executions = engine.list_executions().await.expect("the read succeeds");
    assert_eq!(executions, [created]);
}

/// An explicit version is the one pinned even after the flow moves on: a caller re-running history asks
/// for that definition, not the newest one.
#[tokio::test]
async fn an_execution_pins_the_version_it_was_created_with() {
    let (engine, _) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    engine
        .publish_flow_version("orders", r#"{"v":2}"#)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 2).await;

    let latest = engine
        .create_execution("run-latest", "orders", None)
        .await
        .expect("the request is accepted");
    let pinned = engine
        .create_execution("run-pinned", "orders", Some(1))
        .await
        .expect("the request is accepted");

    assert_eq!(latest.flow_version.name.as_str(), "orders.v2");
    assert_eq!(pinned.flow_version.name.as_str(), "orders.v1");
    assert_ne!(
        latest.flow_version.uid, pinned.flow_version.uid,
        "each execution carries the version it actually runs"
    );
}

#[tokio::test]
async fn creating_an_execution_of_an_absent_flow_is_refused() {
    let (engine, logstream) = engine().await;

    let error = engine
        .create_execution("run-1", "ghost", None)
        .await
        .expect_err("the flow does not exist");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        engine
            .get_execution("run-1")
            .await
            .expect("the read succeeds")
            .is_none(),
        "a refused create leaves no row"
    );
    assert!(
        logstream
            .stream_read(1)
            .await
            .expect("the read succeeds")
            .is_none(),
        "a refused create appended nothing"
    );
}

#[tokio::test]
async fn a_version_that_was_never_published_is_refused() {
    let (engine, logstream) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");

    let error = engine
        .create_execution("run-1", "orders", Some(9))
        .await
        .expect_err("the version does not exist");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        engine
            .list_executions()
            .await
            .expect("the read succeeds")
            .is_empty(),
        "a refused create leaves no row"
    );
    assert!(
        logstream
            .stream_read(2)
            .await
            .expect("the read succeeds")
            .is_none(),
        "the flow's create is the only entry"
    );
}

#[tokio::test]
async fn creating_the_same_execution_twice_keeps_the_first_run() {
    let (engine, logstream) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    let created = engine
        .create_execution("run-1", "orders", None)
        .await
        .expect("the request is accepted");

    let error = engine
        .create_execution("run-1", "orders", None)
        .await
        .expect_err("the name is taken");
    assert!(matches!(error, ExecutionError::AlreadyExists(_)));

    let again = engine
        .get_execution("run-1")
        .await
        .expect("the read succeeds")
        .expect("run-1 is still there");
    assert_eq!(
        again.meta.uid, created.meta.uid,
        "the repeated request left the existing run alone"
    );
    assert!(
        logstream
            .stream_read(3)
            .await
            .expect("the read succeeds")
            .is_none(),
        "the repeated request appended nothing: flow, then execution"
    );
}

#[tokio::test]
async fn a_name_that_is_not_a_label_is_refused() {
    let (engine, logstream) = engine().await;

    let error = engine
        .create_execution("Not A Label", "orders", None)
        .await
        .expect_err("the name is refused before it reaches the chain");
    assert!(matches!(error, ExecutionError::InvalidRequest(_)));

    assert!(
        engine
            .get_execution("Not A Label")
            .await
            .expect("the read succeeds")
            .is_none(),
        "no object can carry a name that is not a label"
    );
    assert!(
        logstream
            .stream_read(1)
            .await
            .expect("the read succeeds")
            .is_none(),
        "a refused name appended nothing"
    );
}

#[tokio::test]
async fn a_restart_rebuilds_executions_from_the_log() {
    let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
    let engine = EngineBuilder::new(
        Arc::clone(&logstream),
        Arc::new(InMemoryStorage::default()) as Arc<dyn Storage>,
    )
    .build()
    .await
    .expect("the engine builds");
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    let created = engine
        .create_execution("run-1", "orders", None)
        .await
        .expect("the request is accepted");
    execution_once_there(&engine, "run-1").await;
    drop(engine);

    // A fresh projection: what comes back can only come from the log.
    let recovered =
        EngineBuilder::new(Arc::clone(&logstream), Arc::new(InMemoryStorage::default()))
            .build()
            .await
            .expect("the engine rebuilds from the log");

    let run = recovered
        .get_execution("run-1")
        .await
        .expect("the read succeeds")
        .expect("the replay rebuilt the execution");
    assert_eq!(run, created, "the row survived the restart unchanged");
}
