use async_trait::async_trait;
use spica_asl::StateMachine;
use tracing::{debug, info};

use spica_protocol::{
    Activity, ActivityState, ChangeKind, Event, Object, ObjectKey, ObjectKind, StopCause,
    Termination,
};

use super::states;
use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Task};

/// Queues the work that runs the states Executions activate.
pub struct ActivityTaskDispatcher;

impl TaskDispatcher for ActivityTaskDispatcher {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        match &event.object {
            Object::Activity(activity)
                if event.kind != ChangeKind::Deleted
                    && (!activity.status.state.is_terminal()
                        || activity.meta.deletion_timestamp.is_some()) =>
            {
                // A marked Activity still has work even when it is terminal: removing itself. An Activity
                // that is stopping has its end still to record.
                queue.enqueue(Box::new(ActivityReconciler {
                    key: activity.meta.key(),
                }));
            }
            // A terminal Activity has nothing left to run: its outcome is the run's to read. A removed one
            // cannot be read at all.
            Object::Activity(_) => {}
            // A step is owned by its frame; the frame's own changes are not this step's to run.
            Object::Fiber(_) | Object::Flow(_) | Object::FlowVersion(_) | Object::Execution(_) => {}
        }
    }

    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool {
        match request {
            Request::WakeActivity { activity } => {
                queue.enqueue(Box::new(ActivityReconciler {
                    key: activity.clone(),
                }));
                true
            }
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::CreateExecution { .. }
            | Request::DeleteExecution { .. }
            | Request::CancelExecution { .. } => false,
        }
    }
}

/// Reconciles an Activity: it resolves the definition the Activity runs, then hands the state to the
/// reconciler for its type.
///
/// The resolution failures — a missing owner, a recreated version, an unparsable machine — belong here
/// because no state can run without them. What a state means, its transitions and data, belongs to the
/// state's own reconciler, so nothing outside it has to know a state's type.
struct ActivityReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for ActivityReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(activity) = ctx.txn().get_activity(&self.key).await? else {
            return Ok(());
        };
        // A marked Activity's job is to leave: it does not need its owner to still be readable, and a
        // terminal one is removed just the same.
        if activity.meta.deletion_timestamp.is_some() {
            info!(activity = %self.key, "an activity was removed");
            ctx.txn().delete_activity(activity);
            return Ok(());
        }
        // A step under a stop ends it before anything else: the owner — or the step's own earlier look —
        // decided its outcome, so running the state would only overwrite it.
        if let Some(cause) = stop_cause(&activity) {
            return reconcile_stop(ctx, activity, cause);
        }
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let Some(owner) = activity.meta.owner.clone() else {
            return states::terminate_inconsistent(
                ctx,
                activity,
                "the activity names no fiber".to_string(),
            );
        };
        if owner.kind != ObjectKind::Fiber {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!(
                    "the activity is owned by a {}, but an activity belongs to a fiber",
                    owner.kind
                ),
            );
        }
        let fiber_key = ObjectKey::new(ObjectKind::Fiber, owner.name);
        let Some(fiber) = ctx.txn().get_fiber(&fiber_key).await? else {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!("the fiber {fiber_key} no longer exists"),
            );
        };
        if fiber.meta.uid != owner.uid {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!("the fiber {fiber_key} was recreated after this activity was activated"),
            );
        }
        if fiber.meta.deletion_timestamp.is_some() {
            // Running the step would write an outcome for a frame that is on its way out — and the frame's
            // mark is about to reach this Activity as well.
            debug!(activity = %self.key, fiber = %fiber_key, "the occupying fiber is being deleted");
            return Ok(());
        }
        let execution_key =
            ObjectKey::new(fiber.spec.execution.kind, fiber.spec.execution.name.clone());
        let Some(execution) = ctx.txn().get_execution(&execution_key).await? else {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!("the execution {execution_key} no longer exists"),
            );
        };
        if execution.meta.uid != fiber.spec.execution.uid {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!(
                    "the execution {execution_key} was recreated after this activity was activated"
                ),
            );
        }
        if execution.meta.deletion_timestamp.is_some() {
            // The run is being deleted, so running the step would write an outcome nobody will read — and
            // the run's own mark is about to reach this Activity as well.
            debug!(activity = %self.key, execution = %execution_key, "the owning execution is being deleted");
            return Ok(());
        }
        let version_key = ObjectKey::new(
            execution.spec.flow_version.kind,
            execution.spec.flow_version.name.clone(),
        );
        let Some(version) = ctx.txn().get_flow_version(&version_key).await? else {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!("the pinned version {version_key} no longer exists"),
            );
        };
        if version.meta.uid != execution.spec.flow_version.uid {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!(
                    "the pinned version {version_key} was recreated after this run was pinned to it"
                ),
            );
        }
        let machine: StateMachine = match serde_json::from_str(&version.spec.definition) {
            Ok(machine) => machine,
            Err(error) => {
                return states::terminate_inconsistent(
                    ctx,
                    activity,
                    format!("the definition of {version_key} is not a state machine: {error}"),
                );
            }
        };
        let Some(state) = machine.states.get(&activity.spec.state) else {
            let reason = format!("the state {:?} is not defined", activity.spec.state);
            return states::terminate_inconsistent(ctx, activity, reason);
        };
        states::reconcile_state(ctx, activity, state, &machine)
    }
}

/// The stop this step is under: the owner's request wins over the termination the step is ending by,
/// because the owner is the one that settles the subtree's outcome.
fn stop_cause(activity: &Activity) -> Option<StopCause> {
    activity
        .spec
        .stop
        .clone()
        .or_else(|| match &activity.status.state {
            ActivityState::Terminating { termination } => {
                Some(StopCause::Terminate(termination.clone()))
            }
            _ => None,
        })
}

/// Carry out a stop on a step: end whatever work it has in flight, then record the end it settled on.
///
/// The first look accepts the cause and moves the step to `Cancelling` or `Terminating`; the next one
/// settles it. The two are separate entries so a crash between them replays the half that is missing, and
/// so a step with work of its own has somewhere to wait for that work to stop.
// TODO(activity): `Task`, `Map` and `Parallel` will end their work here — including the frames a
// `Map`/`Parallel` owns — and settle only once it reports back. A `Pass` has nothing in flight.
fn reconcile_stop(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    cause: StopCause,
) -> Result<(), ExecutionError> {
    // A terminal step keeps the outcome it recorded: a stop arriving afterwards has nothing left to end.
    if activity.status.state.is_terminal() {
        return Ok(());
    }
    let now = ctx.now();
    match (&cause, &activity.status.state) {
        (StopCause::Cancel, ActivityState::Cancelling) => {
            info!(activity = %activity.meta.key(), "an activity was cancelled");
            activity.enter_cancelled(now);
        }
        (StopCause::Cancel, _) => {
            info!(activity = %activity.meta.key(), "an activity is cancelling");
            activity.enter_cancelling(now);
        }
        (StopCause::Terminate(termination), ActivityState::Terminating { .. }) => {
            info!(activity = %activity.meta.key(), reason = %termination.reason, "an activity was terminated");
            activity.enter_terminated(termination.clone(), now);
        }
        (StopCause::Terminate(termination), _) => {
            info!(activity = %activity.meta.key(), "an activity is terminating");
            activity.enter_terminating(termination.clone(), now);
        }
    }
    ctx.txn().update_activity(activity);
    Ok(())
}

/// Decide the step cannot go on and record its end.
///
/// A `Pass` ends where it starts, so the verdict and the end it implies land in one entry. Once a step owns
/// work (`Map`, `Parallel`) this will instead record the termination, enter `Terminating`, stop what it owns
/// and settle once that work reports back — the shape `reconcile_stop` already gives an owner's cause.
pub(super) fn terminate_activity(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    termination: Termination,
) -> Result<(), ExecutionError> {
    info!(activity = %activity.meta.key(), code = ?termination.code, reason = %termination.reason, "an activity terminated itself");
    activity.enter_terminated(termination, ctx.now());
    ctx.txn().update_activity(activity);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::time::Duration;

    use serde_json::{Map, Value, json};
    use tokio::sync::{mpsc, watch};

    use super::*;

    use crate::request::Request;
    use crate::runtime::SideEffects;
    use crate::runtime::deps::{Clock, Deps};
    use crate::runtime::job::Job;
    use crate::runtime::scheduler::Scheduler;
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{
        Activity, ActivitySpec, ActivityState, ActivityStatus, Batch, ChangeKind, Continuation,
        Ending, Execution, ExecutionSpec, ExecutionState, ExecutionStatus, Fiber, FiberSpec,
        FiberStatus, FlowVersion, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
        Termination,
    };
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;
    use spica_timer::Timer;

    /// A Pass with a literal output, the only definition shape this stage can run.
    const PASS_OUTPUT: &str =
        r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Output":{"total":3},"End":true}}}"#;

    /// A Pass that passes its input through.
    const PASS_THROUGH: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

    async fn stage(task: &dyn Task, deps: &Deps) -> Batch {
        stage_with_effects(task, deps).await.0
    }

    async fn stage_with_effects(task: &dyn Task, deps: &Deps) -> (Batch, SideEffects) {
        let mut ctx = ReconcileCtx::new(deps);
        task.reconcile(&mut ctx)
            .await
            .expect("the reconcile succeeds");
        let side_effects = ctx.take_side_effects();
        (ctx.into_batch(), side_effects)
    }

    struct FixedClock(AtomicI64);

    impl Clock for FixedClock {
        fn now(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn name(value: &str) -> ObjectName {
        ObjectName::new(value).expect("the fixture name is valid")
    }

    /// A version of `flow` owned by it, the shape a publish leaves behind.
    fn version(flow: &str, definition: &str) -> FlowVersion {
        let flow = name(flow);
        FlowVersion::new(
            ObjectMeta::new(
                FlowVersion::key(&flow, 1),
                ObjectUid::new(format!("uid-{flow}.v1")),
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Flow,
                name: flow.clone(),
                uid: ObjectUid::new(format!("uid-{flow}")),
            }),
            1,
            definition,
        )
    }

    fn execution(version: &FlowVersion, input: Value) -> Execution {
        Execution {
            meta: ObjectMeta::new(
                ObjectKey::new(ObjectKind::Execution, name("run-1")),
                ObjectUid::new("uid-run-1"),
                100,
            ),
            spec: ExecutionSpec {
                flow_version: ObjectRef {
                    kind: ObjectKind::FlowVersion,
                    name: version.meta.name.clone(),
                    uid: version.meta.uid.clone(),
                },
                input,
                stop: None,
            },
            status: ExecutionStatus {
                state: ExecutionState::Running,
            },
        }
    }

    /// The root frame of `run`, the shape the run's own reconcile opens.
    fn fiber(execution: &Execution) -> Fiber {
        let owner = ObjectRef {
            kind: ObjectKind::Execution,
            name: execution.meta.name.clone(),
            uid: execution.meta.uid.clone(),
        };
        Fiber {
            meta: ObjectMeta::new(
                Fiber::key(&execution.meta.name),
                ObjectUid::new("uid-fiber-run-1"),
                100,
            )
            .with_owner(owner.clone()),
            spec: FiberSpec::root(owner),
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        }
    }

    fn activity(execution: &Execution, frame: &Fiber, state: &str) -> Activity {
        Activity {
            meta: ObjectMeta::new(
                Activity::key(&execution.meta.name, state),
                ObjectUid::new(format!("uid-run-1-{state}")),
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Fiber,
                name: Fiber::key(&execution.meta.name).name,
                uid: frame.meta.uid.clone(),
            }),
            spec: ActivitySpec {
                state: state.to_string(),
                input: execution.spec.input.clone(),
                variables: frame.status.variables.clone(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                wait_until: None,
            },
        }
    }

    /// A run and the frame and step a test starts from, in the shape the engine leaves behind once the run
    /// has opened its frame and the frame has activated a state.
    fn started(version: &FlowVersion, input: Value, state: &str) -> (Execution, Fiber, Activity) {
        let run = execution(version, input);
        let frame = fiber(&run);
        let activity = activity(&run, &frame, state);
        (run, frame, activity)
    }

    /// A projection holding the version, the run, its frame and the Activity to advance.
    async fn seeded(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
    ) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(execution.clone());
        txn.create_fiber(frame.clone());
        txn.create_activity(activity.clone());
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        Deps::new(storage)
    }

    async fn seeded_at(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        now: i64,
    ) -> (Deps, Arc<FixedClock>) {
        let mut deps = seeded(version, execution, frame, activity).await;
        let fixed = Arc::new(FixedClock(AtomicI64::new(now)));
        let clock: Arc<dyn Clock> = fixed.clone();
        deps.clock = Arc::clone(&clock);
        deps.timer = Arc::new(Timer::new(clock));
        (deps, fixed)
    }

    fn reconcile(key: ObjectKey) -> ActivityReconciler {
        ActivityReconciler { key }
    }

    /// An enqueuer over seams nothing here reaches through, plus the queue the work it raises lands in.
    fn queue() -> (Enqueuer, async_channel::Receiver<Job>) {
        let (scheduler, jobs) = Scheduler::new(
            Deps::new(Arc::new(InMemoryStorage::default())),
            Arc::new(InMemoryLogStream::default()),
        );
        (Enqueuer::new(scheduler), jobs)
    }

    fn queued(jobs: &async_channel::Receiver<Job>) -> Option<ObjectKey> {
        jobs.try_recv().ok().map(|job| job.key().clone())
    }

    /// What a completed Activity produced, panicking if it never completed.
    fn completed(activity: &Activity) -> (&Value, &Continuation, &Option<Map<String, Value>>) {
        let ActivityState::Completed {
            output,
            continuation,
            assigned,
        } = &activity.status.state
        else {
            panic!("the activity completed: {:?}", activity.status.state);
        };
        (output, continuation, assigned)
    }

    /// How an Activity ended as a failure, panicking if it is not a failing completion.
    fn failing_end(activity: &Activity) -> (&Option<String>, &Option<String>) {
        match &activity.status.state {
            ActivityState::Completed {
                continuation: Continuation::End(Ending::Fail { error, cause }),
                ..
            } => (error, cause),
            state => panic!("the activity ended as a failure: {state:?}"),
        }
    }

    /// The termination an Activity was ended by, panicking if it was not terminated.
    fn terminated(activity: &Activity) -> &Termination {
        let ActivityState::Terminated { termination } = &activity.status.state else {
            panic!("the activity was terminated: {:?}", activity.status.state);
        };
        termination
    }

    /// A Pass's literal `Output` is the state's output; the input it was started with is not consulted.
    #[tokio::test]
    async fn a_literal_output_completes_the_activity_with_it() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "an activity's step is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"total": 3}));
        assert_eq!(completed(activity).1, &Continuation::End(Ending::Succeed));
        assert!(completed(activity).2.is_none());
        assert_eq!(activity.meta.generation, 2, "the completion moved it once");
    }

    /// A Pass without an `Output` hands its input on unchanged, which is what makes a run end with the
    /// input it started from.
    #[tokio::test]
    async fn a_pass_without_an_output_passes_the_input_through() {
        let version = version("orders", PASS_THROUGH);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"order": "a"}));
    }

    /// A state the engine cannot run terminates the Activity with a reason naming it, so the failure reaches
    /// the caller through the run rather than through a hung activity.
    #[tokio::test]
    async fn a_state_that_is_not_a_pass_terminates_the_activity() {
        let definition =
            r#"{"StartAt":"Work","States":{"Work":{"Type":"Task","Resource":"arn","End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let reason = &terminated(activity).reason;
        assert!(
            reason.contains("Task"),
            "the reason names the type: {reason}"
        );
    }

    /// A Wait whose deadline is still ahead records when it can continue, and writes nothing else until
    /// that instant arrives.
    #[tokio::test]
    async fn a_wait_with_seconds_records_when_it_can_continue() {
        let definition =
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":10,"End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering the wait is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Running);
        assert_eq!(activity.status.wait_until, Some(110));
        assert_eq!(activity.meta.generation, 2, "the wait moved it once");
        assert_eq!(activity.meta.updated_at, 100);
    }

    /// A Wait whose deadline is now or already passed completes on its first look, with the input it
    /// entered with because it declared no Output.
    #[tokio::test]
    async fn a_wait_whose_deadline_has_arrived_completes_without_waiting() {
        let definitions = [
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":0,"End":true}}}"#,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Timestamp":"1970-01-01T00:01:40Z","End":true}}}"#,
        ];
        for definition in definitions {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let Object::Activity(activity) = &batch.events()[0].object else {
                panic!("the entry carries the Activity");
            };
            assert_eq!(
                completed(activity).0,
                &json!({"order": "a"}),
                "{definition}"
            );
            assert_eq!(
                completed(activity).1,
                &Continuation::End(Ending::Succeed),
                "{definition}"
            );
            assert_eq!(activity.meta.updated_at, 100);
        }
    }

    /// A waiting Activity writes nothing while its deadline is ahead: it hands the deadline to the timer as
    /// a side effect, and the timer's due request is what brings it back for the completing look.
    #[tokio::test]
    async fn a_waiting_activity_registers_its_wakeup_without_writing() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Wait","Seconds":10,"Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.wait_until = Some(110);
        let (mut deps, clock) = seeded_at(&version, &run, &frame, &activity, 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let (stop, stopping) = watch::channel(false);
        let timer = Arc::clone(&deps.timer);
        let running = tokio::spawn(timer.run(stopping));

        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity.meta.key()), &deps).await;
        assert!(batch.events().is_empty(), "the waiting step writes nothing");
        side_effects.flush();

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            requests.try_recv().is_err(),
            "a wake before its deadline asks for nothing"
        );

        let key = activity.meta.key();
        clock.0.store(110, Ordering::SeqCst);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::WakeActivity { activity } if activity == key),
            "the due wake names the waiting activity"
        );

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }

    /// A Wait that reached its deadline runs the state's data boundary and records where the run goes.
    #[tokio::test]
    async fn a_wait_that_reached_its_deadline_completes_with_output_and_assigned() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Wait","Seconds":10,"Next":"After",
                "Output":{"order":"{% $states.input.order %}"},
                "Assign":{"memo":"{% $states.input.order & \"-memo\" %}"}},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({"order": "a"}), "Init");
        activity.status.wait_until = Some(110);
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 110).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"order": "a"}));
        assert_eq!(
            completed(activity).1,
            &Continuation::Next("After".to_string())
        );
        let assigned = completed(activity).2.as_ref().expect("the state assigned");
        assert_eq!(assigned.get("memo"), Some(&json!("a-memo")));
        assert_eq!(activity.status.wait_until, None);
        assert_eq!(activity.meta.updated_at, 110);
    }

    /// An expression Seconds is evaluated at entry, and an integral result is accepted as the integer the
    /// state asks for.
    #[tokio::test]
    async fn a_wait_seconds_expression_uses_its_integral_result() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Seconds":"{% $states.input.delay %}",
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"delay": 5}), "Init");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Running);
        assert_eq!(activity.status.wait_until, Some(105));
    }

    /// A Seconds expression that yields something other than an integer in range ends the step as ASL's
    /// query evaluation error.
    #[tokio::test]
    async fn a_wait_seconds_expression_that_is_not_an_integer_fails_the_step() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Seconds":"{% $states.input.delay %}",
            "End":true
        }}}"#;
        for delay in [json!(1.5), json!(-1), json!("5"), json!(100_000_000)] {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"delay": delay}), "Init");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let Object::Activity(activity) = &batch.events()[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_end(activity);
            assert_eq!(
                error.as_deref(),
                Some("States.QueryEvaluationError"),
                "{delay}"
            );
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains("Seconds"),
                "the cause names the field: {cause}"
            );
        }
    }

    /// A literal Timestamp is the absolute instant the state waits for.
    #[tokio::test]
    async fn a_wait_with_a_timestamp_waits_until_that_instant() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Timestamp":"1970-01-01T00:03:20Z",
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Running);
        assert_eq!(activity.status.wait_until, Some(200));
    }

    /// A Timestamp expression is evaluated against the input, and its string result is parsed as the
    /// deadline.
    #[tokio::test]
    async fn a_wait_timestamp_expression_reads_the_instant_from_input() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Timestamp":"{% $states.input.until %}",
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) =
            started(&version, json!({"until": "1970-01-01T00:03:20Z"}), "Init");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Running);
        assert_eq!(activity.status.wait_until, Some(200));
    }

    /// A Timestamp expression whose result is not an RFC3339 string ends the step as ASL's query
    /// evaluation error.
    #[tokio::test]
    async fn a_wait_timestamp_expression_with_an_invalid_result_fails_the_step() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Timestamp":"{% $states.input.until %}",
            "End":true
        }}}"#;
        for until in [json!(5), json!("tomorrow")] {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"until": until}), "Init");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let Object::Activity(activity) = &batch.events()[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_end(activity);
            assert_eq!(
                error.as_deref(),
                Some("States.QueryEvaluationError"),
                "{until}"
            );
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains("Timestamp"),
                "the cause names the field: {cause}"
            );
        }
    }

    /// A Wait definition that states its deadline or transition wrongly cannot run, so the Activity
    /// terminates with a reason naming what is wrong.
    #[tokio::test]
    async fn a_wait_definition_the_engine_cannot_run_terminates_the_activity() {
        let definitions = [
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Next":"After"},"After":{"Type":"Pass","End":true}}}"#,
                "exactly one of Seconds or Timestamp",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":1,"Timestamp":"1970-01-01T00:03:20Z","End":true}}}"#,
                "exactly one of Seconds or Timestamp",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":-1,"End":true}}}"#,
                "not an integer from 0 to 99999999",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":100000000,"End":true}}}"#,
                "not an integer from 0 to 99999999",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Timestamp":"tomorrow","End":true}}}"#,
                "not an RFC3339 timestamp",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":0}}}"#,
                "exactly one of Next or End",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":0,"End":false}}}"#,
                "exactly one of Next or End",
            ),
            (
                r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":0,"Next":"Ghost"}}}"#,
                "Ghost",
            ),
        ];
        for (definition, expected) in definitions {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({}), "Init");
            let deps = seeded(&version, &run, &frame, &activity).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let Object::Activity(activity) = &batch.events()[0].object else {
                panic!("the entry carries the Activity");
            };
            let reason = &terminated(activity).reason;
            assert!(
                reason.contains(expected),
                "the reason names what is wrong with {definition}: {reason}"
            );
        }
    }

    /// A Wait's data fields are evaluated only when the wait completes, and a failure there ends the step
    /// under ASL's query evaluation error.
    #[tokio::test]
    async fn a_wait_output_that_does_not_evaluate_fails_the_step_on_completion() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Seconds":10,
            "Output":"{% $missingFunction() %}",
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.wait_until = Some(110);
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 110).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("Output") && cause.contains("Init"),
            "the cause names the state and the field: {cause}"
        );
    }

    /// A Pass that names `Next` records it: the run reads that field to know which state follows, and the
    /// evaluated output is what the next state receives.
    #[tokio::test]
    async fn a_pass_with_a_next_state_completes_with_the_next_state_named() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Output":{"order":"{% $states.input.order %}"},"Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"order": "a"}));
        assert_eq!(
            completed(activity).1,
            &Continuation::Next("After".to_string()),
            "the run is told where to go next"
        );
    }

    /// A state moves on through exactly one of `Next` or `End: true`; any other combination cannot be run.
    #[tokio::test]
    async fn a_pass_must_name_exactly_one_of_next_and_end() {
        let definitions = [
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass"}}}"#,
            r#"{"StartAt":"Init","States":{
                "Init":{"Type":"Pass","Next":"After","End":true},
                "After":{"Type":"Pass","End":true}
            }}"#,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":false}}}"#,
        ];
        for definition in definitions {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({}), "Init");
            let deps = seeded(&version, &run, &frame, &activity).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let Object::Activity(activity) = &batch.events()[0].object else {
                panic!("the entry carries the Activity");
            };
            assert!(
                matches!(activity.status.state, ActivityState::Terminated { .. }),
                "{definition}"
            );
            let reason = &terminated(activity).reason;
            assert!(
                reason.contains("exactly one of Next or End"),
                "the reason states the rule: {reason}"
            );
        }
    }

    /// `Next` has to name a state the definition contains; a dangling transition is a definition the engine
    /// cannot run, so the Activity is terminated instead of activating a state that does not exist.
    #[tokio::test]
    async fn a_next_that_names_an_undefined_state_terminates_the_activity() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"Ghost"}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let reason = &terminated(activity).reason;
        assert!(
            reason.contains("Ghost"),
            "the reason names the missing state: {reason}"
        );
    }

    /// An `Assign` records what the state produces for the run to merge, and leaves the state's own output
    /// alone.
    #[tokio::test]
    async fn an_assign_is_recorded_for_the_run_to_merge() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Assign":{"memo":"{% $states.input.order & \"-memo\" %}","count":2},
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            completed(activity).0,
            &json!({"order": "a"}),
            "an Assign does not change the output"
        );
        let assigned = completed(activity).2.as_ref().expect("the state assigned");
        assert_eq!(assigned.get("memo"), Some(&json!("a-memo")));
        assert_eq!(assigned.get("count"), Some(&json!(2)));
    }

    /// `Output` and `Assign` both read the variables the state entered with, and neither sees what the other
    /// produces: ASL evaluates them in parallel.
    #[tokio::test]
    async fn output_and_assign_read_the_variables_from_entry() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Output":{"memo":"{% $memo %}","order":"{% $states.input.order %}"},
            "Assign":{"doubled":"{% $memo & $memo %}"},
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({"order": "a"}));
        let mut frame = fiber(&run);
        frame
            .status
            .variables
            .insert("memo".to_string(), json!("memo-a"));
        let activity = activity(&run, &frame, "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            completed(activity).0,
            &json!({"memo": "memo-a", "order": "a"})
        );
        let assigned = completed(activity).2.as_ref().expect("the state assigned");
        assert_eq!(assigned.get("doubled"), Some(&json!("memo-amemo-a")));
    }

    /// An `Assign` that cannot be evaluated ends the step as a failure under ASL's evaluation error, and the
    /// cause names the state and the variable so the offending field can be found.
    #[tokio::test]
    async fn an_assign_that_does_not_evaluate_ends_the_step_as_a_failure() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Assign":{"memo":"{% $missingFunction() %}"},
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("Init") && cause.contains("memo"),
            "the cause names the state and the variable: {cause}"
        );
    }

    /// A JSONata `Output` is evaluated against the state's input, at any depth inside the value.
    #[tokio::test]
    async fn a_jsonata_output_is_evaluated_against_the_input() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Output":{"nested":["{% $states.input.order %}"], "count": "{% $states.input.count %}"},
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a", "count": 2}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            completed(activity).0,
            &json!({"nested": ["a"], "count": 2.0})
        );
    }

    /// An `Output` that is exactly an expression hands on that expression's result, not a string holding it.
    #[tokio::test]
    async fn a_top_level_output_expression_yields_its_result() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Output":"{% $states.input.order %}",
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!("a"));
    }

    /// An expression that cannot be parsed ends the step as a failure under ASL's evaluation error, so a bad
    /// definition reaches the run rather than being retried as if it were a transient fault.
    #[tokio::test]
    async fn an_output_that_does_not_evaluate_ends_the_step_as_a_failure() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Output":"{% 1 + %}",
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("1 +"),
            "the cause names the expression: {cause}"
        );
    }

    /// A `Fail` state runs to its end and records the error and cause it declared: the step completed, and
    /// the definition's failure travels in the ending the frame reads.
    #[tokio::test]
    async fn a_fail_state_completes_with_the_error_and_cause_it_declares() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Fail",
            "Error":"ErrorA",
            "Cause":"{% $states.input.reason %}"
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(
            &version,
            json!({"reason": "the answer was invalid"}),
            "Init",
        );
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            activity.status.state,
            ActivityState::Completed {
                output: Value::Null,
                continuation: Continuation::End(Ending::Fail {
                    error: Some("ErrorA".to_string()),
                    cause: Some("the answer was invalid".to_string()),
                }),
                assigned: None,
            },
            "the declared error and the evaluated cause reach the frame"
        );
    }

    /// A `Fail` whose `Error` or `Cause` cannot be evaluated ends under ASL's evaluation error, so a bad
    /// expression is reported rather than recorded as an error the caller never wrote.
    #[tokio::test]
    async fn a_fail_state_whose_cause_does_not_evaluate_ends_as_a_query_evaluation_error() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Fail",
            "Cause":"{% 1 + %}"
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("1 +"),
            "the cause names the expression: {cause}"
        );
    }

    /// The Activity names its state, but the definition does not have to contain it: activation and
    /// execution read the definition separately, and the mismatch terminates the Activity.
    #[tokio::test]
    async fn an_undefined_state_terminates_the_activity() {
        let version = version("orders", PASS_THROUGH);
        let (run, frame, activity) = started(&version, json!({}), "Ghost");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let reason = &terminated(activity).reason;
        assert!(
            reason.contains("Ghost"),
            "the reason names the state: {reason}"
        );
    }

    /// A definition that does not parse cannot be run, and the reason carries the parser's message.
    #[tokio::test]
    async fn a_definition_that_does_not_parse_terminates_the_activity() {
        let version = version("orders", "{}");
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let reason = &terminated(activity).reason;
        assert!(
            reason.contains("not a state machine"),
            "the reason says what was read: {reason}"
        );
    }

    /// A terminal Activity is never advanced again: re-running a step would overwrite its recorded outcome.
    #[tokio::test]
    async fn a_terminal_activity_stages_nothing() {
        let version = version("orders", PASS_THROUGH);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status = ActivityStatus {
            state: ActivityState::Completed {
                output: json!({"done": true}),
                continuation: Continuation::End(Ending::Succeed),
                assigned: None,
            },
            wait_until: None,
        };
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a completed Activity must not append another entry"
        );
    }

    /// A marked Activity removes itself, even after it finished and even without reading its owner: removal
    /// is the object's own finalization, and the owner's mark does not have to still name a row.
    #[tokio::test]
    async fn a_marked_activity_removes_itself() {
        let version = version("orders", PASS_THROUGH);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.state = ActivityState::Completed {
            output: json!({}),
            continuation: Continuation::End(Ending::Succeed),
            assigned: None,
        };
        activity.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
        let Object::Activity(removed) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(removed.meta.deletion_timestamp, Some(200));
    }

    /// A frame being deleted stops its step: running it would only write an outcome nobody will read, and
    /// the frame's mark is about to reach this Activity anyway.
    #[tokio::test]
    async fn an_activity_whose_fiber_is_being_deleted_stages_nothing() {
        let version = version("orders", PASS_OUTPUT);
        let (run, mut frame, activity) = started(&version, json!({}), "Init");
        frame.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a step of a deleted frame must not append an entry"
        );
    }

    /// A run being deleted stops its step too, even before the mark reaches the frame: the step reaches the
    /// run through the frame it belongs to.
    #[tokio::test]
    async fn an_activity_whose_run_is_being_deleted_stages_nothing() {
        let version = version("orders", PASS_OUTPUT);
        let (mut run, frame, activity) = started(&version, json!({}), "Init");
        run.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a step of a deleted run must not append an entry"
        );
    }

    /// A marked Activity raises its reconciler even after it finished: it still has itself to remove.
    #[test]
    fn a_marked_terminal_activity_raises_its_reconciler() {
        let (queue, jobs) = queue();
        let version = version("orders", PASS_THROUGH);
        let (_run, _frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.state = ActivityState::Completed {
            output: json!({}),
            continuation: Continuation::End(Ending::Succeed),
            assigned: None,
        };
        activity.meta.deletion_timestamp = Some(200);

        ActivityTaskDispatcher.changed(&Event::modified(activity.clone()), &queue);

        assert_eq!(queued(&jobs), Some(activity.meta.key()));
    }

    /// A cancelling Activity raises its reconciler: someone has to record the end it is heading for.
    #[test]
    fn a_cancelling_activity_raises_its_reconciler() {
        let (queue, jobs) = queue();
        let version = version("orders", PASS_THROUGH);
        let (_run, _frame, mut activity) = started(&version, json!({}), "Init");
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Cancelling;

        ActivityTaskDispatcher.changed(&Event::modified(activity.clone()), &queue);

        assert_eq!(queued(&jobs), Some(activity.meta.key()));
    }

    /// An Activity's own removal raises nothing: the row is gone, so there is nothing to reconcile.
    #[test]
    fn a_removed_activity_raises_nothing() {
        let (queue, jobs) = queue();
        let version = version("orders", PASS_THROUGH);
        let (_run, _frame, activity) = started(&version, json!({}), "Init");

        ActivityTaskDispatcher.changed(&Event::deleted(activity), &queue);

        assert!(queued(&jobs).is_none());
    }

    /// The owning run asked this Activity to stop: accepting is the Activity's own write, and the run reads
    /// that entry to know the stop is under way.
    #[tokio::test]
    async fn a_marked_activity_enters_cancelling() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "accepting the stop is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelling);
        assert_eq!(activity.meta.generation, 2, "the stop moved it once");
    }

    /// With nothing outside the reconcile to wait for, the next look records the end — the step a longer
    /// running Activity will spend waiting for its work to acknowledge the stop.
    #[tokio::test]
    async fn a_cancelling_activity_records_the_cancelled_state() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Cancelling;
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "recording the end is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelled);
        assert_eq!(activity.meta.generation, 2, "the end moved it once");
    }

    /// A stop the engine decided enters `Terminating` carrying its cause and then settles `Terminated` with
    /// that cause: the verdict travels in the state rather than beside it.
    #[tokio::test]
    async fn a_terminated_activity_terminates_then_records_terminated_with_the_termination() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "a sibling failed",
        )));
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "accepting the stop is one entry");
        let Object::Activity(accepted) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            accepted.status.state,
            ActivityState::Terminating {
                termination: Termination::inconsistent("a sibling failed")
            },
            "accepting the stop records the cause it must carry out"
        );

        let deps = seeded(&version, &run, &frame, accepted).await;
        let batch = stage(&reconcile(accepted.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "recording the end is one entry");
        let Object::Activity(settled) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            settled.status.state,
            ActivityState::Terminated {
                termination: Termination::inconsistent("a sibling failed")
            }
        );
    }

    /// A termination the step decided for itself outlives the look that decided it, and settles into
    /// `Terminated` carrying it.
    #[tokio::test]
    async fn a_terminating_activity_settles_a_recorded_verdict() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.state = ActivityState::Terminating {
            termination: Termination::inconsistent("the state is a Task"),
        };
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "recording the end is one entry");
        let Object::Activity(settled) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            settled.status.state,
            ActivityState::Terminated {
                termination: Termination::inconsistent("the state is a Task")
            }
        );
    }

    /// A caller's cancel wins over a termination in progress: accepting it turns the step onto the cancel
    /// path, and its end drops the pending verdict, so a user cancel never turns into a failure.
    #[tokio::test]
    async fn a_cancel_wins_over_a_pending_termination() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Terminating {
            termination: Termination::inconsistent("the state is a Task"),
        };
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(accepted) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(accepted.status.state, ActivityState::Cancelling);

        let deps = seeded(&version, &run, &frame, accepted).await;
        let batch = stage(&reconcile(accepted.meta.key()), &deps).await;

        let Object::Activity(settled) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(settled.status.state, ActivityState::Cancelled);
    }

    /// A cancel mark does not revive a finished Activity: its recorded outcome is the truth.
    #[tokio::test]
    async fn a_cancelled_terminal_activity_stages_nothing() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status = ActivityStatus {
            state: ActivityState::Completed {
                output: json!({"total": 3}),
                continuation: Continuation::End(Ending::Succeed),
                assigned: None,
            },
            wait_until: None,
        };
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a finished Activity must not be cancelled afterwards"
        );
    }
}
