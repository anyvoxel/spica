//! A task locks only its own key, so two tasks with different keys can both read one object, and the
//! later append silently reverts what the earlier one wrote. These tests drive the real chain to show it.

use std::time::Duration;

use spica_engine::{
    Execution, ExecutionState, Fiber, ObjectKey, ObjectKind, ObjectName, StopCause,
};

use spica_testing as support;
use spica_testing::{Point, Server, TestDirs, start};

/// A Wait long enough that the run stays on its first Activity for the whole test.
const WAIT_LONG: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":60,"End":true}}}"#;

fn fiber_key(execution: &str) -> ObjectKey {
    ObjectKey::new(
        ObjectKind::Fiber,
        ObjectName::new(execution).expect("the fixture name is a label"),
    )
}

async fn fiber_until(server: &Server, execution: &str, done: impl Fn(&Fiber) -> bool) -> Fiber {
    for _ in 0..500 {
        if let Some(fiber) = server
            .engine
            .get_fiber(execution)
            .await
            .expect("the read succeeds")
            && done(&fiber)
        {
            return fiber;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the root fiber of {execution:?} did not reach the expected state in time");
}

async fn execution_until(
    server: &Server,
    execution: &str,
    done: impl Fn(&Execution) -> bool,
) -> Execution {
    for _ in 0..500 {
        if let Some(execution) = server
            .engine
            .get_execution(execution)
            .await
            .expect("the read succeeds")
            && done(&execution)
        {
            return execution;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the execution of {execution:?} did not reach the expected state in time");
}

/// The root frame's activation is parked before its append when the cancel arrives. The cancel conflicts
/// with the pending activation, so it waits instead of overwriting it; once the activation commits, the
/// cancel retries on a snapshot that includes the activation and stops the frame it opened.
#[test]
fn a_later_cancel_waits_for_a_pending_fiber_activation_and_then_stops_it() {
    let runtime = support::runtime();
    runtime.block_on(async {
        let dirs = TestDirs::open();
        let (server, mut watcher) = start(dirs.log.path(), dirs.storage.path()).await;
        let fiber = fiber_key("run-1");
        server.gate.hold(Point::BeforeAppend, Some(fiber), 2);

        server
            .engine
            .create_flow("orders", WAIT_LONG)
            .await
            .expect("the flow is created");
        server
            .engine
            .create_execution("run-1", "orders", None, None)
            .await
            .expect("the run is created");

        let activation = watcher.next().await;
        assert_eq!(activation.point(), Point::BeforeAppend);

        let mut cancel = tokio::spawn({
            let engine = server.engine.clone();
            async move { engine.cancel_execution("run-1").await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !cancel.is_finished(),
            "the later cancel waits for the pending activation instead of superseding it"
        );

        activation.release();
        tokio::time::timeout(Duration::from_secs(5), &mut cancel)
            .await
            .expect("the cancel finishes once the activation settles")
            .expect("the cancel task finishes")
            .expect("the cancel is accepted");

        let stopped = fiber_until(&server, "run-1", |fiber| fiber.spec.stop.is_some()).await;
        assert_eq!(stopped.spec.stop, Some(StopCause::Cancel));
        let execution = execution_until(&server, "run-1", |execution| {
            matches!(
                execution.status.state,
                ExecutionState::Cancelling | ExecutionState::Cancelled
            )
        })
        .await;
        assert_eq!(execution.spec.stop, Some(StopCause::Cancel));
        assert!(
            matches!(
                execution.status.state,
                ExecutionState::Cancelling | ExecutionState::Cancelled
            ),
            "the retried cancel stops the run opened by the activation"
        );
    });
}
