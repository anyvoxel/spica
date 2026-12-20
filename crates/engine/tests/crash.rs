//! A crash may land anywhere between deciding a batch and announcing it, and every landing place has to leave
//! the engine able to finish the run after a restart. These tests stop the engine at exactly those places —
//! by holding a seam and tearing the runtime down while the held task is still parked — and then restart over
//! the same directories.

mod support;

use std::path::Path;
use std::time::Duration;

use spica_engine::{
    Activity, ActivityState, Execution, ExecutionError, ExecutionState, FlowVersion, ObjectKey,
    ObjectKind, ObjectName, StopCause,
};

use support::{Gate, Point, Server};

/// The definition every run starts with: one Pass state that ends, which is the shortest run that still goes
/// through an Activity and back.
const DEFINITION: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

fn name(value: &str) -> ObjectName {
    ObjectName::new(value).expect("the fixture name is a label")
}

fn execution_key(execution: &str) -> ObjectKey {
    ObjectKey::new(ObjectKind::Execution, name(execution))
}

fn activity_key(execution: &str, state: &str) -> ObjectKey {
    Activity::key(&name(execution), state)
}

fn version_key(flow: &str, version: u64) -> ObjectKey {
    FlowVersion::key(&name(flow), version)
}

/// Wait until the named Flow reads back at all: a request answers once its entry is durable, but the
/// projection catches up a moment later.
async fn flow_until(server: &Server, flow: &str) {
    for _ in 0..200 {
        if server
            .engine
            .get_flow(flow)
            .await
            .expect("the read succeeds")
            .is_some()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not create the flow {flow:?} in time");
}

/// Wait until the named Execution reads back in the state the test is looking for.
async fn execution_until(
    server: &Server,
    execution: &str,
    done: impl Fn(&Execution) -> bool,
) -> Execution {
    for _ in 0..500 {
        if let Some(row) = server
            .engine
            .get_execution(execution)
            .await
            .expect("the read succeeds")
            && done(&row)
        {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not move the execution {execution:?} to the expected state in time");
}

/// Wait until the named Activity reads back in the state a deletion test is looking for.
async fn activity_until(
    server: &Server,
    execution: &str,
    state: &str,
    done: impl Fn(&Activity) -> bool,
) {
    for _ in 0..500 {
        if let Some(row) = server
            .engine
            .get_activity(execution, state)
            .await
            .expect("the read succeeds")
            && done(&row)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the engine did not move the activity {execution}.{state} to the expected state in time"
    );
}

/// A run driven to completion, the state the deletion tests start from.
async fn completed_run(server: &Server, flow: &str, run: &str) {
    server
        .engine
        .create_execution(run, flow, None, None)
        .await
        .expect("the run is created");
    execution_until(server, run, |row| {
        matches!(row.status.state, ExecutionState::Completed(_))
    })
    .await;
}

/// Wait until the named Flow's versions read back as `expected`: a publish answers about its entry, not
/// about the projection, so the rows arrive a moment later.
async fn versions_until(server: &Server, flow: &str, expected: &[u64]) {
    for _ in 0..200 {
        let versions: Vec<u64> = server
            .engine
            .list_flow_versions(flow)
            .await
            .expect("the read succeeds")
            .into_iter()
            .map(|version| version.spec.version)
            .collect();
        if versions == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not publish the versions {expected:?} in time");
}

/// Wait until the Execution reads as gone, and so do all its Activities — the state a completed deletion
/// leaves behind.
async fn deleted_by(server: &Server, execution: &str) {
    for _ in 0..500 {
        let gone = server
            .engine
            .get_execution(execution)
            .await
            .expect("the read succeeds")
            .is_none();
        let drained = server
            .engine
            .list_activities(execution)
            .await
            .expect("the read succeeds")
            .is_empty();
        let frameless = server
            .engine
            .get_fiber(execution)
            .await
            .expect("the read succeeds")
            .is_none();
        if gone && drained && frameless {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the engine did not finish deleting {execution:?} in time");
}

/// The run is created and its row is already in the projection when the process dies, so the entry that
/// announced it was never announced. A restart has to discover the run from the projection and finish it.
#[test]
fn a_run_whose_creation_was_applied_before_the_crash_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::AfterApply, Some(execution_key("run-1")), 1);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        execution_until(&server, "run-1", |run| {
            run.status.state == ExecutionState::Running
        })
        .await;
        assert_eq!(
            server.entries().await,
            2,
            "the log holds the flow and the run, and the run has done no work yet"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the restart drives the run to completion and appends exactly that work"
        );
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity survived");
        assert!(matches!(
            activity.status.state,
            ActivityState::Completed { .. }
        ));
    });
}

/// The Activity finished, the engine decided to record that, and the process died before the record was
/// written: after a restart the Activity is still Running and has to be run again.
#[test]
fn a_run_whose_completion_was_never_appended_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        // The first batch naming the Activity creates it; the second is its completion.
        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::BeforeAppend);
        assert_eq!(
            server.entries().await,
            4,
            "the flow, the run, the frame and the Activity exist; the completion does not"
        );
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert_eq!(activity.status.state, ActivityState::Running);
        execution_until(&server, "run-1", |run| {
            run.status.state == ExecutionState::Running
        })
        .await;
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the restart re-runs the unrecorded Activity and finishes the run"
        );
    });
}

/// The Activity's completion was recorded but the run was never told: after a restart the run has to read
/// its Activity again and finish.
#[test]
fn a_run_whose_completion_was_applied_before_the_crash_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::AfterApply, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        assert_eq!(
            server.entries().await,
            5,
            "the flow, the run, the frame, the Activity and its completion are on the log"
        );
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert!(matches!(
            activity.status.state,
            ActivityState::Completed { .. }
        ));
        execution_until(&server, "run-1", |run| {
            run.status.state == ExecutionState::Running
        })
        .await;
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the restart only has the frame's and the run's completion left to record"
        );
    });
}

/// A deletion is several batches converging on one mark. A crash right after the mark is recorded must leave
/// the restart able to finish removing the run and its Activity.
#[test]
fn a_deletion_whose_mark_was_applied_before_the_crash_completes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;

        server
            .gate
            .hold(Point::AfterApply, Some(execution_key("run-1")), 1);
        server
            .engine
            .delete_execution("run-1")
            .await
            .expect("the deletion is requested");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        execution_until(&server, "run-1", |run| {
            run.meta.deletion_timestamp.is_some()
        })
        .await;
        assert_eq!(
            server.entries().await,
            8,
            "the mark is the only entry the deletion has recorded so far"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        deleted_by(&server, "run-1").await;
    });
}

/// The answer to a create was lost: the entry is durable, so the caller cannot know whether its request
/// happened. A retry has to be refused by name rather than create a second run.
#[test]
fn a_create_whose_answer_was_lost_is_refused_when_retried() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        // The command parks inside the append, so its reply is never flushed: exactly what a caller sees when
        // the process dies before it answers.
        server
            .gate
            .hold(Point::AfterAppend, Some(execution_key("run-1")), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.create_execution("run-1", "orders", None, None).await }
        });
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterAppend);
        assert_eq!(hit.position(), 2);
        assert_eq!(
            server.entries().await,
            2,
            "the entry is durable before the engine answers"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;

        let error = server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect_err("the retried create collides with the run that already exists");
        assert!(
            matches!(error, ExecutionError::AlreadyExists(_)),
            "the retry is refused by name, not executed twice: {error:?}"
        );
        assert_eq!(
            server.entries().await,
            7,
            "the refused retry appends nothing"
        );
    });
}

/// A publish whose answer was lost is not refused on retry: publishing again is a new version, and the
/// caller has to decide from the version it reads back whether its first publish landed.
#[test]
fn a_publish_whose_answer_was_lost_adds_another_version_when_retried() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::AfterAppend, Some(version_key("orders", 2)), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move {
                engine
                    .publish_flow_version("orders", r#"{"StartAt":"Other"}"#)
                    .await
            }
        });
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterAppend);
        assert_eq!(
            server.entries().await,
            2,
            "v2 is durable before the engine answers"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        let flow = server
            .engine
            .get_flow("orders")
            .await
            .expect("the read succeeds")
            .expect("the flow survived");
        assert_eq!(flow.status.latest_version, 2, "v2 survived the crash");

        let version = server
            .engine
            .publish_flow_version("orders", DEFINITION)
            .await
            .expect("the retried publish succeeds as a new version");
        assert_eq!(version.spec.version, 3);
        versions_until(&server, "orders", &[1, 2, 3]).await;
    });
}

/// The projection is a cache and never the authority (§5.1): losing it entirely must cost a replay, not
/// the state. The log is untouched, so the rebuilt rows are the same rows.
#[test]
fn a_lost_projection_is_rebuilt_from_the_log() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let server = runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        server
    });
    let entries = runtime.block_on(server.entries());
    support::crash(server, runtime);

    let empty = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), empty.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server
                .engine
                .list_flows()
                .await
                .expect("the read succeeds")
                .len(),
            1,
            "the flow was rebuilt from the log"
        );
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity was rebuilt from the log");
        assert!(matches!(
            activity.status.state,
            ActivityState::Completed { .. }
        ));
        assert_eq!(
            server.entries().await,
            entries,
            "rebuilding a projection replays the log, it does not append to it"
        );
    });
}

/// A projection that lost part of its rows still holds a cursor past them, so replay alone would skip them
/// forever. Resetting the cursor is the recovery: every entry is a full post-image, so replaying from the
/// start rewrites the same rows.
#[test]
fn a_partially_lost_projection_is_rebuilt_by_replaying_from_the_start() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let server = runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        server
    });
    let entries = runtime.block_on(server.entries());
    support::crash(server, runtime);

    support::reset_cursor(storage.path());

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert!(matches!(
            activity.status.state,
            ActivityState::Completed { .. }
        ));
        assert_eq!(
            server.entries().await,
            entries,
            "replaying entries that were already folded writes the same rows, not new ones"
        );
    });
}

/// The Activity was decided but never appended: the reconcile's transaction is dropped uncommitted, so after a
/// restart the run finds no Activity and has to activate the state again.
#[test]
fn a_run_whose_activity_creation_was_never_appended_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 1);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::BeforeAppend);
        assert_eq!(
            server.entries().await,
            3,
            "the flow, the run and its frame are on the log; the Activity never was"
        );
        assert!(
            server
                .engine
                .get_activity("run-1", "Init")
                .await
                .expect("the read succeeds")
                .is_none(),
            "an unappended Activity leaves no row behind"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the restart activates the state again and records the whole run"
        );
    });
}

/// The Activity's creation is durable but was never folded: replay and the synthetic round must agree on one
/// Activity, not two.
#[test]
fn a_run_whose_activity_creation_was_appended_but_never_applied_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::AfterAppend, Some(activity_key("run-1", "Init")), 1);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterAppend);
        assert_eq!(hit.position(), 4);
        assert_eq!(
            server.entries().await,
            4,
            "the Activity's creation is durable, whatever the projection has folded"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert!(matches!(
            activity.status.state,
            ActivityState::Completed { .. }
        ));
        assert_eq!(
            server.entries().await,
            7,
            "the same Activity finishes once, and the frame and the run complete once"
        );
    });
}

/// The Activity's creation is folded but was never announced: the run reads it back after the restart and
/// finishes without activating a second one.
#[test]
fn a_run_whose_activity_creation_was_applied_before_the_crash_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::AfterApply, Some(activity_key("run-1", "Init")), 1);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        activity_until(&server, "run-1", "Init", |activity| {
            activity.status.state == ActivityState::Running
        })
        .await;
        assert_eq!(server.entries().await, 4);
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server
                .engine
                .list_activities("run-1")
                .await
                .expect("the read succeeds")
                .len(),
            1,
            "the recovered Activity is the only one the run has"
        );
        assert_eq!(server.entries().await, 7);
    });
}

/// The run's completion was folded but never announced. The object view already says Completed, so the
/// restart must find nothing to do — a level-triggered reconcile that re-raised work here would append a
/// second completion.
#[test]
fn a_run_that_was_completed_before_the_crash_is_not_advanced_again() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        // The run's second appearance on the log is its completion: the first is its creation.
        server
            .gate
            .hold(Point::AfterApply, Some(execution_key("run-1")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        assert_eq!(hit.position(), 7);
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        // Give a wrongful duplicate append the time to show up before asserting that none happened.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            server.entries().await,
            7,
            "a completed run is not pushed forward again by the restart"
        );
    });
}

/// A flow and its first version are one batch, so a crash either loses both or keeps both. A restart that
/// recovered only the flow would leave a Flow pointing at a version that does not exist.
#[test]
fn a_flow_and_its_first_version_are_recovered_together() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server.gate.hold(
            Point::AfterAppend,
            Some(ObjectKey::new(ObjectKind::Flow, name("orders"))),
            1,
        );
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.create_flow("orders", DEFINITION).await }
        });
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterAppend);
        assert_eq!(hit.position(), 1);
        assert_eq!(server.entries().await, 1);
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        let flow = server
            .engine
            .get_flow("orders")
            .await
            .expect("the read succeeds")
            .expect("the flow survived");
        assert_eq!(flow.status.latest_version, 1);
        assert!(
            server
                .engine
                .get_flow_version("orders", 1)
                .await
                .expect("the read succeeds")
                .is_some(),
            "the version the flow points at survived with it"
        );
        assert_eq!(
            server.entries().await,
            1,
            "recovering the pair replays one entry, it does not append"
        );
    });
}

/// A delete whose answer was lost already marked the run. The retry has to be refused — marking it again
/// would overwrite the original time — and the deletion still completes.
#[test]
fn a_delete_whose_answer_was_lost_is_refused_when_retried() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;
        completed_run(&server, "orders", "run-1").await;

        server
            .gate
            .hold(Point::AfterAppend, Some(execution_key("run-1")), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.delete_execution("run-1").await }
        });
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterAppend);
        assert_eq!(hit.position(), 8, "the mark is the deletion's first entry");
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    // The retry needs the run to still be there. Holding the Activity's removal after it commits leaves the
    // run and its frame marked and unremoved — the frame's reconciler is only woken by the removal being
    // announced — while the execution's key stays free for the retried request.
    let (gate, mut watcher) = Gate::new();
    gate.hold(Point::AfterApply, Some(activity_key("run-1", "Init")), 2);
    let log_path = log.path().to_path_buf();
    let storage_path = storage.path().to_path_buf();
    let runtime = support::runtime();
    runtime.block_on(async move {
        let server = support::start_with(gate, &log_path, &storage_path).await;
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        assert_eq!(
            server.entries().await,
            11,
            "the Activity's mark and removal are recorded, the frame's and the run's removal are not"
        );
        let error = server
            .engine
            .delete_execution("run-1")
            .await
            .expect_err("the run is already being deleted");
        assert!(
            matches!(error, ExecutionError::InvalidRequest(_)),
            "the retry is refused instead of moving the mark: {error:?}"
        );
        assert_eq!(
            server.entries().await,
            11,
            "the refused retry appends nothing"
        );

        hit.release();
        deleted_by(&server, "run-1").await;
        assert_eq!(
            server.entries().await,
            13,
            "the rest of the deletion records the frame's and the run's removals"
        );
    });
}

/// The Activity's removal was folded but never announced, so the run's reconciler had not yet seen it. The
/// restart finds the mark and the missing row, and only has the run's own removal left to record.
#[test]
fn a_deletion_whose_activity_was_removed_before_the_crash_completes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;
        completed_run(&server, "orders", "run-1").await;

        // The Activity appears twice in the deletion: its mark, then its removal.
        server
            .gate
            .hold(Point::AfterApply, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .delete_execution("run-1")
            .await
            .expect("the deletion is requested");
        let hit = watcher.next().await;

        assert_eq!(hit.point(), Point::AfterApply);
        assert_eq!(hit.position(), 11);
        assert!(
            server
                .engine
                .get_activity("run-1", "Init")
                .await
                .expect("the read succeeds")
                .is_none(),
            "the Activity is removed in the projection"
        );
        assert!(
            execution_until(&server, "run-1", |run| {
                run.meta.deletion_timestamp.is_some()
            })
            .await
            .meta
            .deletion_timestamp
            .is_some(),
            "the run is only marked so far"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        deleted_by(&server, "run-1").await;
        assert_eq!(
            server.entries().await,
            13,
            "the restart records only the frame's and the run's removals"
        );
    });
}

/// A run can be deleted while it is still running. Here the Activity's completion is held, so the deletion
/// marks both rows and neither removal can happen before the crash.
#[test]
fn a_deletion_of_a_running_run_finishes_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        // Hold the Activity's completion: the run stays Running and its job keeps the Activity occupied.
        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let hit = watcher.next().await;
        assert_eq!(hit.point(), Point::BeforeAppend);
        assert_eq!(server.entries().await, 4);

        server
            .engine
            .delete_execution("run-1")
            .await
            .expect("the deletion is requested");
        // The run's frame marks the Activity, but the Activity's own job cannot remove it while the completion
        // is held, so every mark is durable and nothing has been removed.
        activity_until(&server, "run-1", "Init", |activity| {
            activity.meta.deletion_timestamp.is_some()
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the run's mark, the frame's mark and the Activity's mark are recorded"
        );
        (server, hit)
    });

    support::crash(server, runtime);
    drop(hit);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        deleted_by(&server, "run-1").await;
        assert_eq!(
            server.entries().await,
            10,
            "a marked running Activity is removed without being run to its end"
        );
    });
}

/// Recovery has to survive being interrupted itself. The replay commits one entry at a time with the cursor
/// moving in the same transaction, so a crash inside the replay resumes where the last commit left off.
#[test]
fn a_crash_during_recovery_resumes_the_replay() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    // Leave the run's creation durable but unfolded, which is the state a restart starts replaying from.
    let (server, hit) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::AfterAppend, Some(execution_key("run-1")), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.create_execution("run-1", "orders", None, None).await }
        });
        let hit = watcher.next().await;
        (server, hit)
    });
    support::crash(server, runtime);
    drop(hit);

    // The next start is held in the middle of its replay, so `build` never returns.
    let (gate, mut watcher) = Gate::new();
    gate.hold(Point::AfterApply, Some(execution_key("run-1")), 1);
    let log_path = log.path().to_path_buf();
    let storage_path = storage.path().to_path_buf();
    let runtime = support::runtime();
    let hit = runtime.block_on(async move {
        tokio::spawn(async move { support::start_with(gate, &log_path, &storage_path).await });
        watcher.next().await
    });
    assert_eq!(hit.point(), Point::AfterApply);
    assert_eq!(hit.position(), 2);
    support::kill(runtime);
    drop(hit);

    // The entry was folded before the crash, so the next start replays nothing and drives the run onward.
    let runtime = support::runtime();
    assert_eq!(
        runtime.block_on(support::cursor(storage.path())),
        2,
        "the replay's progress is durable entry by entry"
    );
    drop(runtime);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the interrupted recovery continues instead of replaying from the start"
        );
    });
}

/// A restart raises work for every row at once. Several runs recovered together must all finish, and a run
/// recovered once must survive being recovered again.
#[test]
fn a_restart_recovers_every_run_and_survives_being_recovered_again() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let server = runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        for flow in ["orders-a", "orders-b", "orders-c"] {
            server
                .engine
                .create_flow(flow, DEFINITION)
                .await
                .expect("the flow is created");
            flow_until(&server, flow).await;
        }
        for (flow, run) in [
            ("orders-a", "run-a"),
            ("orders-b", "run-b"),
            ("orders-c", "run-c"),
        ] {
            completed_run(&server, flow, run).await;
        }
        server
    });
    assert_eq!(runtime.block_on(server.entries()), 21);
    support::crash(server, runtime);

    let runtime = support::runtime();
    let server = runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        for run in ["run-a", "run-b", "run-c"] {
            execution_until(&server, run, |row| {
                matches!(row.status.state, ExecutionState::Completed(_))
            })
            .await;
        }
        server
    });
    assert_eq!(
        runtime.block_on(server.entries()),
        21,
        "recovering three runs replays their history instead of recording it again"
    );
    support::crash(server, runtime);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        for run in ["run-a", "run-b", "run-c"] {
            execution_until(&server, run, |row| {
                matches!(row.status.state, ExecutionState::Completed(_))
            })
            .await;
        }
        assert_eq!(
            server.entries().await,
            21,
            "a recovered projection can be recovered again unchanged"
        );
    });
}

/// The name the child process runs under: this test re-executes its own binary with `--exact`.
const CHILD: &str = "a_failed_commit_exits_the_process_and_a_restart_continues";

/// A projection that cannot fold an entry takes the whole process down, so the only way to see that policy is
/// to be a process: this test re-runs itself, makes one commit fail, and checks that the restart after the
/// exit continues the run.
#[test]
fn a_failed_commit_exits_the_process_and_a_restart_continues() {
    if std::env::var_os("SPICA_FATAL_CHILD").is_some() {
        failed_commit_child();
        return;
    }
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");

    let child = std::process::Command::new(
        std::env::current_exe().expect("the test binary knows its own path"),
    )
    .args(["--exact", CHILD, "--nocapture"])
    .env("SPICA_FATAL_CHILD", "1")
    .env("SPICA_FATAL_LOG", log.path())
    .env("SPICA_FATAL_STORAGE", storage.path())
    .output()
    .expect("the child test binary runs");
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert_eq!(
        child.status.code(),
        Some(1),
        "the engine exits with a failure instead of serving an unfolded log: {stderr}"
    );
    assert!(
        stderr.contains("applying the log failed"),
        "the exit says what could not be done: {stderr}"
    );

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the entry the failed commit could not fold is replayed and the run finishes"
        );
    });
}

/// The child side of [`a_failed_commit_exits_the_process_and_a_restart_continues`]. It never returns: the
/// refused commit makes the engine end the process.
fn failed_commit_child() {
    let log = std::env::var("SPICA_FATAL_LOG").expect("the child is told where the log is");
    let storage =
        std::env::var("SPICA_FATAL_STORAGE").expect("the child is told where the projection is");
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let runtime = support::runtime();
    runtime.block_on(async {
        let (gate, _watcher) = Gate::new();
        // The third commit is the frame's creation: the flow and the run fold, the frame does not.
        gate.fail_commit(3);
        let server = support::start_with(gate, Path::new(&log), Path::new(&storage)).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        // A process that survived the refused commit would fall through to here, which the parent reads as a
        // failure of the test rather than of the engine.
        tokio::time::sleep(Duration::from_secs(10)).await;
        std::process::exit(2);
    });
}

/// The caller's cancel is durable, and the run has not acted on it yet. A crash there must leave the restart
/// able to carry the cancel out: no new state is activated, and the run ends `Cancelled` once its child stops.
#[test]
fn a_cancel_whose_mark_was_applied_before_the_crash_ends_the_run_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, completion, mark) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        // Hold the Activity's completion so the run and its child are both still Running when the cancel
        // arrives: a cancel with nothing to stop would end the run before the crash could matter.
        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let completion = watcher.next().await;
        assert_eq!(completion.point(), Point::BeforeAppend);
        assert_eq!(server.entries().await, 4);

        server
            .gate
            .hold(Point::AfterApply, Some(execution_key("run-1")), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.cancel_execution("run-1").await }
        });
        let mark = watcher.next().await;
        assert_eq!(mark.point(), Point::AfterApply);
        assert_eq!(mark.position(), 5);
        let row = execution_until(&server, "run-1", |run| run.spec.stop.is_some()).await;
        assert_eq!(
            row.status.state,
            ExecutionState::Running,
            "the mark is recorded, but the run has not acted on it yet"
        );
        (server, completion, mark)
    });

    support::crash(server, runtime);
    drop(completion);
    drop(mark);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            run.status.state == ExecutionState::Cancelled
        })
        .await;
        // Which woken job reads the mark first decides whether the child finishes its step or records the
        // cancel; both are a stop, and either way the recovery must not keep working on the run.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let entries = server.entries().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            server.entries().await,
            entries,
            "a cancelled run is not advanced again after the restart"
        );
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert_ne!(
            activity.status.state,
            ActivityState::Running,
            "the run only ended once its child did"
        );
    });
}

/// A cancel whose entry never reached the log is lost with the crash: the run is free to finish, and the
/// caller's retry afterwards is refused because the run is already past stopping.
#[test]
fn a_cancel_whose_mark_was_never_appended_is_lost_with_the_crash() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, completion, lost) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let completion = watcher.next().await;
        assert_eq!(completion.point(), Point::BeforeAppend);
        assert_eq!(server.entries().await, 4);

        server
            .gate
            .hold(Point::BeforeAppend, Some(execution_key("run-1")), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.cancel_execution("run-1").await }
        });
        let lost = watcher.next().await;
        assert_eq!(lost.point(), Point::BeforeAppend);
        assert_eq!(
            server.entries().await,
            4,
            "the mark never became durable, so the caller's intent is gone with the process"
        );
        (server, completion, lost)
    });

    support::crash(server, runtime);
    drop(completion);
    drop(lost);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            matches!(run.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            server.entries().await,
            7,
            "the restart finishes the run that nothing cancelled"
        );

        let error = server
            .engine
            .cancel_execution("run-1")
            .await
            .expect_err("the run has already finished");
        assert!(
            matches!(error, ExecutionError::InvalidRequest(_)),
            "the retry is refused instead of cancelling a finished run: {error:?}"
        );
        assert_eq!(
            server.entries().await,
            7,
            "the refused retry appends nothing"
        );
    });
}

/// The mark is durable but was neither folded nor answered. The restart replays it, the run ends `Cancelled`,
/// and the caller's retry is refused rather than recorded a second time.
#[test]
fn a_cancel_whose_mark_was_appended_but_never_applied_ends_the_run_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, completion, mark) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let completion = watcher.next().await;
        assert_eq!(completion.point(), Point::BeforeAppend);
        assert_eq!(server.entries().await, 4);

        server
            .gate
            .hold(Point::AfterAppend, Some(execution_key("run-1")), 1);
        tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.cancel_execution("run-1").await }
        });
        let mark = watcher.next().await;
        assert_eq!(mark.point(), Point::AfterAppend);
        assert_eq!(mark.position(), 5);
        assert_eq!(
            server.entries().await,
            5,
            "the mark is durable before the engine answers"
        );
        let row = server
            .engine
            .get_execution("run-1")
            .await
            .expect("the read succeeds")
            .expect("the run is there");
        assert!(
            row.spec.stop.is_none(),
            "the mark is on the log, not yet in the projection"
        );
        (server, completion, mark)
    });

    support::crash(server, runtime);
    drop(completion);
    drop(mark);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        let error = server
            .engine
            .cancel_execution("run-1")
            .await
            .expect_err("the replay already recorded the cancel");
        assert!(
            matches!(error, ExecutionError::InvalidRequest(_)),
            "the retry is refused instead of appending a second mark: {error:?}"
        );

        execution_until(&server, "run-1", |run| {
            run.status.state == ExecutionState::Cancelled
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let entries = server.entries().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            server.entries().await,
            entries,
            "a cancelled run is not advanced again after the restart"
        );
    });
}

/// The run had already asked its Activity to stop, and that entry is durable. The restart must finish both
/// halves of the cancel: the child records the end it was asked for, and the run ends `Cancelled`.
#[test]
fn a_cancel_whose_mark_reached_its_activity_before_the_crash_ends_the_run_after_a_restart() {
    let log = tempfile::tempdir().expect("a temporary directory is available");
    let storage = tempfile::tempdir().expect("a temporary directory is available");
    let runtime = support::runtime();

    let (server, completion, mark) = runtime.block_on(async {
        let (server, mut watcher) = support::start(log.path(), storage.path()).await;
        server
            .engine
            .create_flow("orders", DEFINITION)
            .await
            .expect("the flow is created");
        flow_until(&server, "orders").await;

        server
            .gate
            .hold(Point::BeforeAppend, Some(activity_key("run-1", "Init")), 2);
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");
        let completion = watcher.next().await;
        assert_eq!(completion.point(), Point::BeforeAppend);
        assert_eq!(server.entries().await, 4);

        // The child's only remaining append is the mark the frame is about to write, since its completion is
        // still held.
        server
            .gate
            .hold(Point::AfterAppend, Some(activity_key("run-1", "Init")), 1);
        let answered = server
            .engine
            .cancel_execution("run-1")
            .await
            .expect("the cancel is accepted");
        assert!(
            answered.spec.stop == Some(StopCause::Cancel),
            "the answer carries the mark"
        );
        assert_eq!(
            answered.status.state,
            ExecutionState::Running,
            "accepting the cancel is not carrying it out"
        );

        let mark = watcher.next().await;
        assert_eq!(mark.point(), Point::AfterAppend);
        assert_eq!(mark.position(), 7);
        assert_eq!(
            server.entries().await,
            7,
            "the frame's mark on its child is durable"
        );
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert!(
            activity.spec.stop.is_none(),
            "the child's mark is on the log, not yet in the projection"
        );
        (server, completion, mark)
    });

    support::crash(server, runtime);
    drop(completion);
    drop(mark);

    let runtime = support::runtime();
    runtime.block_on(async {
        let (server, _watcher) = support::start(log.path(), storage.path()).await;
        execution_until(&server, "run-1", |run| {
            run.status.state == ExecutionState::Cancelled
        })
        .await;
        let activity = server
            .engine
            .get_activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the activity is there");
        assert_eq!(
            activity.status.state,
            ActivityState::Cancelled,
            "the child recorded the end it was asked for"
        );
        assert_eq!(
            server.entries().await,
            11,
            "the restart records the child's stop, its end, the frame's and the run's"
        );
    });
}
