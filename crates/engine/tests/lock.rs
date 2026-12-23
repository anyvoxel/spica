//! A task locks only its own key, so two tasks with different keys can both read one object, and the
//! later append silently reverts what the earlier one wrote. These tests drive the real chain to show it.

use std::time::Duration;

use spica_engine::{ExecutionState, Fiber, ObjectKey, ObjectKind, ObjectName, StopCause};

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

/// The root frame's activation batch is parked before its append; the execution's reconciler runs under
/// its own key and writes the cancel's stop onto the frame; releasing the parked batch then overwrites
/// that stop with the snapshot read before it. Applied third, that batch is the one the AfterApply hold
/// stops on, with the projection committed but not yet broadcast to wake the heal.
// TODO(lock): remove the ignore once the scheduler locks every object a task writes.
#[test]
#[ignore = "reproduces a cross-key lost update in the current scheduler"]
fn a_cancel_written_stop_is_not_overwritten_by_a_stale_fiber_activation() {
    let runtime = support::runtime();
    runtime.block_on(async {
        let dirs = TestDirs::open();
        let (server, mut watcher) = start(dirs.log.path(), dirs.storage.path()).await;
        let fiber = fiber_key("run-1");
        server
            .gate
            .hold(Point::BeforeAppend, Some(fiber.clone()), 2);
        server.gate.hold(Point::AfterApply, Some(fiber), 3);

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

        server
            .engine
            .cancel_execution("run-1")
            .await
            .expect("the cancel is accepted");
        let stopped = fiber_until(&server, "run-1", |fiber| fiber.spec.stop.is_some()).await;
        assert_eq!(stopped.spec.stop, Some(StopCause::Cancel));
        assert!(
            stopped.status.current_activity.is_none(),
            "the parked frame has not activated its first step yet"
        );

        activation.release();

        let applied = watcher.next().await;
        assert_eq!(applied.point(), Point::AfterApply);

        let execution = server
            .engine
            .get_execution("run-1")
            .await
            .expect("the read succeeds")
            .expect("the run exists");
        assert_eq!(execution.spec.stop, Some(StopCause::Cancel));
        assert_eq!(execution.status.state, ExecutionState::Cancelling);

        let fiber = server
            .engine
            .get_fiber("run-1")
            .await
            .expect("the read succeeds")
            .expect("the run has a root frame");
        assert!(
            fiber.status.current_activity.is_some(),
            "the stale activation batch landed and wrote the frame it had read earlier"
        );
        assert_eq!(
            fiber.spec.stop,
            Some(StopCause::Cancel),
            "the stale snapshot must not wipe the stop the execution wrote in between"
        );
        applied.release();
    });
}
