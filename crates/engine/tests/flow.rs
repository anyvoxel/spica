//! A Flow goes from a request to a row through the whole chain, so these tests drive the engine the way a
//! caller does — ask, then read — instead of reaching into the runtime.

mod support;

use std::sync::Arc;
use std::time::Duration;

use spica_engine::{
    Engine, EngineBuilder, ExecutionError, Flow, FlowVersion, LogStream, Object, ObjectKey,
    ObjectKind, ObjectName, ObjectUid,
};

use support::{Point, TestDirs, open_log, open_storage, read_event, start};

/// The definition every flow starts with.
const INITIAL: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

/// A second valid definition, distinct from [`INITIAL`], for publish tests.
const SECOND: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Next":"After"},"After":{"Type":"Succeed"}}}"#;

/// A third valid definition, distinct from the first two, for publish tests.
const THIRD: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Succeed"}}}"#;

/// An engine over fresh durable seams, with the log it was built on and the directories they live in.
async fn engine() -> (Engine, Arc<dyn LogStream>, TestDirs) {
    let dirs = TestDirs::open();
    let logstream = open_log(&dirs.log);
    let engine = EngineBuilder::new(Arc::clone(&logstream), open_storage(&dirs.storage))
        .build()
        .await
        .expect("the engine builds");
    (engine, logstream, dirs)
}

/// Wait until `count` Flows read back. A request answers once its write is durable, but the projection
/// catches up a moment later, so what a caller waits on is still the state it produces.
async fn flows_once_there_are(engine: &Engine, count: usize) -> Vec<Flow> {
    for _ in 0..200 {
        let flows = engine.list_flows().await.expect("the read succeeds");
        if flows.len() == count {
            return flows;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create {count} flows in time");
}

/// Wait until the named Flow reads back.
async fn flow_once_there(engine: &Engine, name: &str) -> Flow {
    for _ in 0..200 {
        if let Some(flow) = engine.get_flow(name).await.expect("the read succeeds") {
            return flow;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create the flow {name:?} in time");
}

/// Wait until the named Flow points at `latest_version`.
async fn flow_once_at(engine: &Engine, name: &str, latest_version: u64) -> Flow {
    for _ in 0..200 {
        if let Some(flow) = engine.get_flow(name).await.expect("the read succeeds")
            && flow.status.latest_version == latest_version
        {
            return flow;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not move {name:?} to version {latest_version} in time");
}

#[tokio::test]
async fn a_created_flow_is_readable_with_its_first_version() {
    let (engine, _, _dirs) = engine().await;

    let created = engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    assert_eq!(
        created.status.latest_version, 1,
        "a create answers the flow it wrote, already naming v1"
    );
    engine
        .create_flow("payments", INITIAL)
        .await
        .expect("the request is accepted");

    let flows = flows_once_there_are(&engine, 2).await;
    let names: Vec<String> = flows.iter().map(|flow| flow.meta.name.as_str()).collect();
    assert_eq!(names, ["orders", "payments"], "listed in address order");

    let orders = engine
        .get_flow("orders")
        .await
        .expect("the read succeeds")
        .expect("orders was created");
    assert_eq!(
        orders.meta.key(),
        ObjectKey::new(
            ObjectKind::Flow,
            ObjectName::new("orders").expect("the name is valid")
        )
    );
    assert_eq!(orders.meta.generation, 1, "the first incarnation");
    assert_eq!(
        orders.status.latest_version, 1,
        "a flow always names a version"
    );
    assert_ne!(orders.meta.uid, ObjectUid::from(0u128), "a uid was minted");
    assert_eq!(
        created, orders,
        "the answer is the row the projection applied"
    );

    let version = engine
        .get_flow_version("orders", 1)
        .await
        .expect("the read succeeds")
        .expect("v1 was written with the flow");
    assert_eq!(version.spec.version, 1);
    assert_eq!(version.spec.definition, INITIAL);
    assert_eq!(version.meta.name.as_str(), "orders.v1");
    let owner = version
        .meta
        .owner
        .as_ref()
        .expect("a version belongs to its flow");
    assert_eq!(owner.kind, ObjectKind::Flow);
    assert_eq!(owner.name.as_str(), "orders");
    assert_eq!(owner.uid, orders.meta.uid, "the owner is this incarnation");

    let versions = engine
        .list_flow_versions("orders")
        .await
        .expect("the read succeeds");
    assert_eq!(
        versions.iter().map(|v| v.spec.version).collect::<Vec<_>>(),
        [1],
        "another flow's versions are not mixed in"
    );
    assert!(
        engine
            .get_flow_version("orders", 2)
            .await
            .expect("the read succeeds")
            .is_none(),
        "a version that was never published is absent"
    );
}

/// A request's answer means durable: by the time a create returns, the entry it caused is already on the
/// log — even though the projection may still lag behind it.
#[tokio::test]
async fn an_accepted_create_has_already_reached_the_log() {
    let (engine, logstream, _dirs) = engine().await;

    let created = engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");

    let event = read_event(&logstream, 1)
        .await
        .expect("the create returned only after its entry was durable");
    let Object::Flow(durable) = &event.object else {
        panic!("the entry the create wrote carries the Flow");
    };
    assert_eq!(
        &created, durable,
        "the answer names exactly the row the durable entry carries"
    );
}

#[tokio::test]
async fn creating_the_same_flow_twice_keeps_the_first_incarnation() {
    let (engine, logstream, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    let created = flow_once_there(&engine, "orders").await;

    let error = engine
        .create_flow("orders", SECOND)
        .await
        .expect_err("the name is taken");
    assert!(matches!(error, ExecutionError::AlreadyExists(_)));

    let again = engine
        .get_flow("orders")
        .await
        .expect("the read succeeds")
        .expect("orders is still there");
    assert_eq!(
        again.meta.uid, created.meta.uid,
        "the repeated request left the existing incarnation alone"
    );
    assert_eq!(again.meta.generation, created.meta.generation);
    assert_eq!(
        again.status.latest_version, 1,
        "a duplicated create does not publish a version"
    );
    assert_eq!(
        engine
            .list_flow_versions("orders")
            .await
            .expect("the read succeeds")
            .len(),
        1,
        "a duplicated create leaves one version"
    );
    assert!(
        read_event(&logstream, 3).await.is_none(),
        "the repeated request appended nothing"
    );
}

#[tokio::test]
async fn a_name_that_is_not_a_label_is_refused() {
    let (engine, _, _dirs) = engine().await;

    let error = engine
        .create_flow("Not A Label", INITIAL)
        .await
        .expect_err("the name is refused before it reaches the chain");
    assert!(matches!(error, ExecutionError::InvalidRequest(_)));

    let error = engine
        .publish_flow_version("Not A Label", INITIAL)
        .await
        .expect_err("the name is refused before it reaches the chain");
    assert!(matches!(error, ExecutionError::InvalidRequest(_)));

    assert!(
        engine
            .get_flow("Not A Label")
            .await
            .expect("the read succeeds")
            .is_none(),
        "no object can carry a name that is not a label"
    );
    assert!(
        engine
            .list_flows()
            .await
            .expect("the read succeeds")
            .is_empty()
    );
    assert!(
        engine
            .list_flow_versions("Not A Label")
            .await
            .expect("the read succeeds")
            .is_empty()
    );
}

#[tokio::test]
async fn publishing_appends_a_version_and_moves_the_pointer() {
    let (engine, logstream, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_there(&engine, "orders").await;

    let second_publish = engine
        .publish_flow_version("orders", SECOND)
        .await
        .expect("the request is accepted");
    assert_eq!(
        second_publish.spec.version, 2,
        "a publish answers the version it appended"
    );
    let third_publish = engine
        .publish_flow_version("orders", THIRD)
        .await
        .expect("the request is accepted");
    let flow = flow_once_at(&engine, "orders", 3).await;

    assert_eq!(
        third_publish.spec.version, 3,
        "each publish answers its own version"
    );
    assert_eq!(flow.meta.generation, 3, "two publishes, two updates");
    assert_eq!(flow.status.latest_version, 3);

    let second = engine
        .get_flow_version("orders", 2)
        .await
        .expect("the read succeeds")
        .expect("v2 was published");
    assert_eq!(
        second_publish, second,
        "the answer is the version row the projection applied"
    );
    assert_eq!(second.spec.definition, SECOND);
    assert_eq!(second.meta.name.as_str(), "orders.v2");
    assert_eq!(
        second
            .meta
            .owner
            .as_ref()
            .expect("v2 belongs to its flow")
            .uid,
        flow.meta.uid,
        "every version points at the flow it was published to"
    );

    let versions = engine
        .list_flow_versions("orders")
        .await
        .expect("the read succeeds");
    assert_eq!(
        versions
            .iter()
            .map(|v| (v.spec.version, v.spec.definition.as_str()))
            .collect::<Vec<_>>(),
        [(1, INITIAL), (2, SECOND), (3, THIRD)],
        "each definition stays readable under its own version"
    );
    assert!(
        read_event(&logstream, 7).await.is_none(),
        "the create and two publishes are three batches of two records"
    );
}

#[tokio::test]
async fn versions_list_in_numeric_order() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_there(&engine, "orders").await;

    for _ in 2..=11 {
        engine
            .publish_flow_version("orders", INITIAL)
            .await
            .expect("the request is accepted");
    }
    flow_once_at(&engine, "orders", 11).await;

    let versions = engine
        .list_flow_versions("orders")
        .await
        .expect("the read succeeds");
    assert_eq!(
        versions.iter().map(|v| v.spec.version).collect::<Vec<_>>(),
        (1..=11).collect::<Vec<u64>>(),
        "v10 follows v9 even though its name sorts before v2"
    );
}

#[tokio::test]
async fn publishing_to_an_absent_flow_writes_nothing() {
    let (engine, logstream, _dirs) = engine().await;

    let error = engine
        .publish_flow_version("ghost", INITIAL)
        .await
        .expect_err("the flow does not exist");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        engine
            .get_flow("ghost")
            .await
            .expect("the read succeeds")
            .is_none(),
        "publishing does not invent the flow"
    );
    assert!(
        engine
            .list_flow_versions("ghost")
            .await
            .expect("the read succeeds")
            .is_empty()
    );
    assert!(
        read_event(&logstream, 1).await.is_none(),
        "a refused publish appended nothing"
    );
}

/// An invalid definition is refused at publish time: the command answers an error, appends nothing, and
/// leaves the flow's latest version where it was.
#[tokio::test]
async fn an_invalid_definition_is_refused_at_create_and_publish() {
    let (engine, logstream, _dirs) = engine().await;
    let invalid = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Next":"Ghost"}}}"#;

    let error = engine
        .create_flow("orders", invalid)
        .await
        .expect_err("an invalid initial definition refuses the create");
    assert!(
        matches!(error, ExecutionError::InvalidRequest(_)),
        "a bad definition is an invalid request: {error:?}"
    );
    assert!(
        error.to_string().contains("Ghost"),
        "the refusal carries the compiler's reason: {error}"
    );
    assert!(
        engine
            .get_flow("orders")
            .await
            .expect("the read succeeds")
            .is_none(),
        "a refused create leaves no flow"
    );
    assert!(
        read_event(&logstream, 1).await.is_none(),
        "a refused create appends nothing"
    );

    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the valid create is accepted");
    flow_once_there(&engine, "orders").await;

    let error = engine
        .publish_flow_version("orders", invalid)
        .await
        .expect_err("an invalid definition refuses the publish");
    assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    assert!(
        error.to_string().contains("Ghost"),
        "the refusal carries the compiler's reason: {error}"
    );

    let flow = engine
        .get_flow("orders")
        .await
        .expect("the read succeeds")
        .expect("orders is still there");
    assert_eq!(
        flow.status.latest_version, 1,
        "a refused publish does not move the latest version"
    );
    assert!(
        engine
            .list_flow_versions("orders")
            .await
            .expect("the read succeeds")
            .iter()
            .all(|version| version.spec.version == 1),
        "a refused publish creates no version row"
    );
    assert!(
        read_event(&logstream, 3).await.is_none(),
        "a refused publish appends nothing"
    );
}

#[tokio::test]
async fn a_restart_rebuilds_flows_and_versions_from_the_log() {
    let log_dir = tempfile::tempdir().expect("a temporary directory is available");
    let storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let recovered_storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let logstream = open_log(&log_dir);
    let engine = EngineBuilder::new(Arc::clone(&logstream), open_storage(&storage_dir))
        .build()
        .await
        .expect("the engine builds");
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_there(&engine, "orders").await;
    engine
        .publish_flow_version("orders", SECOND)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 2).await;
    drop(engine);

    // A fresh projection: what comes back can only come from the log.
    let recovered =
        EngineBuilder::new(Arc::clone(&logstream), open_storage(&recovered_storage_dir))
            .build()
            .await
            .expect("the engine rebuilds from the log");

    let orders = recovered
        .get_flow("orders")
        .await
        .expect("the read succeeds")
        .expect("the replay rebuilt the flow");
    assert_eq!(orders.status.latest_version, 2);
    let versions = recovered
        .list_flow_versions("orders")
        .await
        .expect("the read succeeds");
    assert_eq!(
        versions
            .iter()
            .map(|version: &FlowVersion| (version.spec.version, version.spec.definition.as_str()))
            .collect::<Vec<_>>(),
        [(1, INITIAL), (2, SECOND)]
    );
}

/// The applier can apply a durable batch before its worker registers what it owes, because the log tail
/// wakes it immediately. The flow must still be released so the next publish can run.
#[test]
fn a_batch_applied_before_its_worker_registers_still_releases_the_flow() {
    let runtime = support::runtime();
    runtime.block_on(async {
        let dirs = TestDirs::open();
        let (server, mut watcher) = start(dirs.log.path(), dirs.storage.path()).await;
        let flow_key = ObjectKey::new(
            ObjectKind::Flow,
            ObjectName::new("orders").expect("the name is valid"),
        );
        server
            .gate
            .hold(Point::AfterAppend, Some(flow_key.clone()), 1);
        server.gate.hold(Point::AfterApply, Some(flow_key), 1);

        let create = tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.create_flow("orders", INITIAL).await }
        });

        let after_append = watcher.next().await;
        assert_eq!(after_append.point(), Point::AfterAppend);
        let after_apply = watcher.next().await;
        assert_eq!(after_apply.point(), Point::AfterApply);

        // Finish the apply while the worker is still parked inside append, so `scheduler.applied` runs
        // before the worker can return and register its append.
        after_apply.release();
        tokio::task::yield_now().await;

        after_append.release();
        create
            .await
            .expect("the create task finishes")
            .expect("the flow is created");

        let published = tokio::time::timeout(
            Duration::from_secs(1),
            server.engine.publish_flow_version("orders", SECOND),
        )
        .await
        .expect("the publish request is not stranded behind the flow")
        .expect("the publish succeeds");
        assert_eq!(published.spec.version, 2);
    });
}
