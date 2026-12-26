use async_trait::async_trait;
use tracing::error;

use spica_protocol::{ActivityState, ChangeKind, Event, FiberOwner, Object, ObjectKey};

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
            Object::Activity(activity) if event.kind != ChangeKind::Deleted => {
                // Whether the step still has work — a stop to settle, a deletion in flight — is the
                // reconciler's to read from the row, so the dispatch does not repeat its state checks.
                queue.enqueue(Box::new(ActivityReconciler {
                    key: activity.meta.key(),
                }));
            }
            // A removed step cannot be read.
            Object::Activity(_) => {}
            // A step owns no frame's progress, but the frames it opened — one per Map item — are what it
            // aggregates, and their removal is what tells a marked step its last child is gone.
            Object::Fiber(fiber) => {
                if let FiberOwner::Activity(owner) = &fiber.meta.owner {
                    queue.enqueue(Box::new(ActivityReconciler {
                        key: ObjectKey::from(owner),
                    }));
                }
            }
            Object::Flow(_) | Object::FlowVersion(_) | Object::Execution(_) => {}
            // A step that handed work to a worker reads the Job's outcome from there, so the Job's changes
            // are what wake it — a settlement, a release, and its removal alike.
            Object::Job(job) => {
                queue.enqueue(Box::new(ActivityReconciler {
                    key: ObjectKey::from(&job.meta.owner),
                }));
            }
        }
    }

    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool {
        match request {
            Request::InternalWakeActivity { activity } => {
                queue.enqueue(Box::new(ActivityReconciler {
                    key: activity.clone(),
                }));
                true
            }
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::CreateExecution { .. }
            | Request::DeleteExecution { .. }
            | Request::CancelExecution { .. }
            | Request::ClaimJob { .. }
            | Request::CompleteJob { .. }
            | Request::FailJob { .. }
            | Request::InternalWakeJob { .. } => false,
        }
    }
}

/// Reconciles an Activity: hands the compiled state the Activity carries to the reconciler for its type.
///
/// The owning fiber tells this step when to stop or leave through the Activity's own row; a running step
/// only follows what that row records. What a state means, its transitions and data, belongs to the state's
/// own reconciler, so nothing outside it has to know a state's type.
struct ActivityReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for ActivityReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(activity) = ctx.txn().get_activity(&self.key).await? else {
            return Ok(());
        };
        // A marked Activity's job is to leave: it does not need its owner to still be readable, and a
        // terminal one is removed just the same.
        if activity.meta.deletion_timestamp.is_some() {
            return states::StateMachine::for_activity(&activity)
                .reconcile_deletion(ctx, activity)
                .await;
        }
        // A stop recorded on the step — by its frame or by a look of the step itself — ends its work and
        // settles on the outcome that stop implies.
        if let Some(cause) = activity.spec.stop.clone() {
            return states::StateMachine::for_activity(&activity)
                .reconcile_stop(ctx, activity, cause)
                .await;
        }
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        // The frame supplies the execution context child frames and jobs are named under. Its stop and
        // deletion reach this step as writes to this row, so they are not read from the frame here.
        let fiber_key = ObjectKey::from(&activity.meta.owner);
        let Some(fiber) = ctx.txn().get_fiber(&fiber_key).await? else {
            error!(
                activity = %self.key,
                fiber = %fiber_key,
                "the fiber owning an activity no longer exists"
            );
            return Ok(());
        };
        states::StateMachine::for_activity(&activity)
            .reconcile(ctx, activity, &fiber)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::{Map, Value, json};
    use tokio::sync::{mpsc, watch};

    use super::*;

    use crate::request::Request;
    use crate::testing::{FixedClock, TestSeams, handed_out, queue, stage, stage_with_effects};
    use spica_protocol::{
        Activity, ActivityKind, ActivitySpec, ActivityState, ActivityStatus, ChangeKind,
        Completion, Continuation, Ending, Execution, ExecutionKind, ExecutionSpec, ExecutionState,
        ExecutionStatus, Fiber, FiberKind, FiberOwner, FiberSpec, FiberStatus, FlowKind,
        FlowVersion, FlowVersionKind, GeneratedSuffix, Job, JobKind, JobSpec, JobState, JobStatus,
        NoOwner, ObjectMeta, ObjectName, ObjectRef, ObjectUid, StopCause, Termination,
        TerminationCode,
    };

    /// A Pass with a literal output, the only definition shape this stage can run.
    const PASS_OUTPUT: &str =
        r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Output":{"total":3},"End":true}}}"#;

    /// A Pass that passes its input through.
    const PASS_THROUGH: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

    /// A Map that runs a Pass item processor over the two items it declares.
    const MAP_ITEMS: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":[{"n":0},{"n":1}],
            "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
            "End":true}
    }}"#;

    /// A Map over three items: enough for one to fail while a sibling is still running.
    const MAP_THREE_ITEMS: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":["a","b","c"],
            "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
            "End":true}
    }}"#;

    /// A Parallel whose two branches each pass their input through: each branch's result keeps its
    /// position.
    const PARALLEL_BRANCHES: &str = r#"{"StartAt":"Fan","States":{
        "Fan":{"Type":"Parallel","Branches":[
            {"StartAt":"A","States":{"A":{"Type":"Pass","Output":{"branch":"a"},"End":true}}},
            {"StartAt":"B","States":{"B":{"Type":"Pass","Output":{"branch":"b"},"End":true}}}
        ],"End":true}
    }}"#;

    /// A Parallel whose `Arguments` transform the branch input with JSONata.
    const PARALLEL_ARGUMENTS: &str = r#"{"StartAt":"Fan","States":{
        "Fan":{"Type":"Parallel",
            "Arguments":{"order":"{% $states.input.order & \"-arg\" %}"},
            "Branches":[
                {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}}
            ],
            "End":true}
    }}"#;

    /// A Parallel that reads the branches' results in its `Output` and `Assign`.
    const PARALLEL_OUTPUT_ASSIGN: &str = r#"{"StartAt":"Fan","States":{
        "Fan":{"Type":"Parallel",
            "Output":{"saw":"{% $states.input.order %}"},
            "Assign":{"memo":"{% $states.input.order & \"-memo\" %}"},
            "Branches":[
                {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
            ],
            "End":true}
    }}"#;

    /// A Task that hands its request to the worker pool and ends the run once the job settles.
    const TASK_END: &str = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task","Resource":"take-orders","End":true}}}"#;

    /// A Task that must settle within 30 seconds of being activated.
    const TASK_TIMEOUT: &str = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task","Resource":"take-orders","TimeoutSeconds":30,"End":true}}}"#;

    fn name(value: &str) -> ObjectName {
        ObjectName::new(value).expect("the fixture name is valid")
    }

    /// A version of `flow` owned by it, the shape a publish leaves behind.
    fn version(flow: &str, definition: &str) -> FlowVersion {
        let flow = name(flow);
        FlowVersion::new(
            ObjectMeta::<FlowVersionKind>::new(
                ObjectName::generated_version(flow.base(), 1),
                ObjectUid::from(1u128),
                100,
                ObjectRef::<FlowKind>::new(flow.clone(), ObjectUid::from(2u128)),
            ),
            1,
            definition,
        )
        .expect("the fixture definition compiles")
    }

    fn execution(version: &FlowVersion, input: Value) -> Execution {
        Execution {
            meta: ObjectMeta::<ExecutionKind>::new(
                name("run-1"),
                ObjectUid::from(3u128),
                100,
                NoOwner::new(),
            ),
            spec: ExecutionSpec {
                flow_version: version.meta.reference(),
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
        let owner =
            ObjectRef::<ExecutionKind>::new(execution.meta.name.clone(), execution.meta.uid);
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                execution.meta.name.clone(),
                ObjectUid::from(4u128),
                100,
                FiberOwner::Execution(owner.clone()),
            ),
            spec: FiberSpec::root(owner),
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        }
    }

    fn activity(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        state: &str,
    ) -> Activity {
        let uid = ObjectUid::from(5u128);
        let path = spica_asl::StatePath::root().state(state);
        let definition = version
            .spec
            .compiled
            .states
            .get(&path)
            .cloned()
            .expect("the fixture state is compiled");
        Activity {
            meta: ObjectMeta::<ActivityKind>::new(
                ObjectName::generated_sequence(execution.meta.name.base(), 5),
                uid,
                100,
                frame.meta.reference(),
            ),
            spec: ActivitySpec {
                state: path,
                definition: Box::new(definition),
                input: execution.spec.input.clone(),
                variables: frame.variables(),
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
        let activity = activity(version, &run, &frame, state);
        (run, frame, activity)
    }

    fn child_start_at(activity: &Activity, index: u64) -> Option<spica_asl::StatePath> {
        match activity.spec.definition.as_ref() {
            spica_asl::CompiledState::Map(map) => Some(map.item_processor.clone()),
            spica_asl::CompiledState::Parallel(parallel) => {
                parallel.branches.get(index as usize).cloned()
            }
            _ => None,
        }
    }

    /// An item frame the step opened: owned by the step, carrying its index and its item as input.
    fn item(
        execution: &Execution,
        activity: &Activity,
        index: u64,
        state: ExecutionState,
    ) -> Fiber {
        let uid = ObjectUid::from(u128::from(100 + index));
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                ObjectName::generated_sequence(execution.meta.name.base(), 100 + index),
                uid,
                100,
                FiberOwner::Activity(activity.meta.reference()),
            ),
            spec: FiberSpec {
                execution: execution.meta.reference(),
                input: Some(json!({ "n": index })),
                variables: Map::new(),
                index: Some(index),
                start_at: child_start_at(activity, index),
                stop: None,
            },
            status: FiberStatus {
                state,
                current_activity: None,
                variables: Map::new(),
            },
        }
    }

    /// A branch frame the step opened: owned by the step, carrying its branch index and the branches'
    /// shared input.
    fn branch(
        execution: &Execution,
        activity: &Activity,
        index: u64,
        input: Value,
        state: ExecutionState,
    ) -> Fiber {
        let uid = ObjectUid::from(u128::from(200 + index));
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                ObjectName::generated_sequence(execution.meta.name.base(), 200 + index),
                uid,
                100,
                FiberOwner::Activity(activity.meta.reference()),
            ),
            spec: FiberSpec {
                execution: execution.meta.reference(),
                input: Some(input),
                variables: Map::new(),
                index: Some(index),
                start_at: child_start_at(activity, index),
                stop: None,
            },
            status: FiberStatus {
                state,
                current_activity: None,
                variables: Map::new(),
            },
        }
    }

    /// The end a Map item reaches when its processor completed successfully.
    fn succeeded(output: Value) -> ExecutionState {
        ExecutionState::Completed(Completion::Succeeded { output })
    }

    /// A projection holding the version, the run, its frame, the Activity to advance and the item frames the
    /// Activity already opened.
    async fn seeded_with_fibers(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        children: Vec<Fiber>,
    ) -> TestSeams {
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_execution(execution.clone());
        txn.create_fiber(frame.clone());
        txn.create_activity(activity.clone());
        for child in children {
            txn.create_fiber(child);
        }
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;
        deps
    }

    /// A projection holding the version, the run, its frame and the Activity to advance.
    async fn seeded(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
    ) -> TestSeams {
        seeded_with_fibers(version, execution, frame, activity, Vec::new()).await
    }

    async fn seeded_at(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        now: i64,
    ) -> (TestSeams, Arc<FixedClock>) {
        let mut deps = seeded(version, execution, frame, activity).await;
        let fixed = deps.use_fixed_clock(now);
        (deps, fixed)
    }

    /// A job the step created, owned by it and offering a worker pool.
    fn job(activity: &Activity, uid: u64, state: JobState) -> Job {
        Job {
            meta: ObjectMeta::<JobKind>::new(
                ObjectName::generated_sequence(name("run-1").base(), uid),
                ObjectUid::from(u128::from(uid)),
                100,
                activity.meta.reference(),
            ),
            spec: JobSpec {
                resource: "take-orders".to_string(),
                arguments: json!({"order": "a"}),
                stop: None,
            },
            status: JobStatus { state },
        }
    }

    /// A projection holding the version, the run, its frame, the Activity to advance and the jobs it owns.
    async fn seeded_with_jobs(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        jobs: Vec<Job>,
    ) -> TestSeams {
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_execution(execution.clone());
        txn.create_fiber(frame.clone());
        txn.create_activity(activity.clone());
        for job in jobs {
            txn.create_job(job);
        }
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;
        deps
    }

    async fn seeded_with_jobs_at(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        jobs: Vec<Job>,
        now: i64,
    ) -> (TestSeams, Arc<FixedClock>) {
        let mut deps = seeded_with_jobs(version, execution, frame, activity, jobs).await;
        let fixed = deps.use_fixed_clock(now);
        (deps, fixed)
    }

    fn reconcile(key: ObjectKey) -> ActivityReconciler {
        ActivityReconciler { key }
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
        assert_eq!(activity.meta.updated_at, 100);
    }

    /// A deadline that is now or already passed is still recorded first; the next look sees it and
    /// completes with the input the step entered with because the state declared no Output.
    #[tokio::test]
    async fn a_wait_whose_deadline_has_arrived_records_it_before_completing() {
        let definitions = [
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":0,"End":true}}}"#,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Timestamp":"1970-01-01T00:01:40Z","End":true}}}"#,
        ];
        for definition in definitions {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"order": "a"}), "Init");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let first = stage(&reconcile(activity.meta.key()), &deps).await;
            let events = first.events();
            assert_eq!(events.len(), 1, "entering the wait is one entry");
            let Object::Activity(activity) = &events[0].object else {
                panic!("the entry carries the Activity");
            };
            assert_eq!(activity.status.state, ActivityState::Running);
            assert_eq!(activity.status.wait_until, Some(100), "{definition}");
            assert_eq!(activity.meta.updated_at, 100);

            crate::testing::apply_events(&deps.storage(), events).await;

            let second = stage(&reconcile(activity.meta.key()), &deps).await;
            let events = second.events();
            assert_eq!(events.len(), 1, "completing the wait is one entry");
            let Object::Activity(activity) = &events[0].object else {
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
        clock.set(110);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::InternalWakeActivity { activity } if activity == key),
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
            &Continuation::Next(spica_asl::StatePath::root().state("After"))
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

    /// A Seconds delay that lands beyond the clock's range ends the step as a runtime error.
    #[tokio::test]
    async fn a_wait_seconds_beyond_the_clock_range_fails_the_step() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Wait",
            "Seconds":1,
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Init");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, i64::MAX).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("Seconds") && cause.contains("beyond the supported range"),
            "the cause names the field and the range: {cause}"
        );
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
            &Continuation::Next(spica_asl::StatePath::root().state("After")),
            "the run is told where to go next"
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
            .spec
            .variables
            .insert("memo".to_string(), json!("memo-a"));
        let activity = activity(&version, &run, &frame, "Init");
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

    /// A marked Choice removes itself without checking for children: it never opens item or branch frames,
    /// so whatever rows name it as owner do not hold it back.
    #[tokio::test]
    async fn a_marked_choice_removes_itself_without_reading_children() {
        let definition = r#"{"StartAt":"Choose","States":{
            "Choose":{"Type":"Choice","Choices":[{"Condition":true,"Next":"Done"}]},
            "Done":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Choose");
        activity.meta.deletion_timestamp = Some(150);
        let stray = item(&run, &activity, 0, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![stray]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
        let Object::Activity(removed) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(removed.meta.key(), activity.meta.key());
    }

    /// A marked Activity raises its reconciler even after it finished: it still has itself to remove.
    #[test]
    fn a_marked_terminal_activity_raises_its_reconciler() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", PASS_THROUGH);
        let (_run, _frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.state = ActivityState::Completed {
            output: json!({}),
            continuation: Continuation::End(Ending::Succeed),
            assigned: None,
        };
        activity.meta.deletion_timestamp = Some(200);

        ActivityTaskDispatcher.changed(&Event::modified(activity.clone(), 100), &queue);

        assert_eq!(handed_out(&runnable_tasks), Some(activity.meta.key()));
    }

    /// A cancelling Activity raises its reconciler: someone has to record the end it is heading for.
    #[test]
    fn a_cancelling_activity_raises_its_reconciler() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", PASS_THROUGH);
        let (_run, _frame, mut activity) = started(&version, json!({}), "Init");
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Cancelling;

        ActivityTaskDispatcher.changed(&Event::modified(activity.clone(), 100), &queue);

        assert_eq!(handed_out(&runnable_tasks), Some(activity.meta.key()));
    }

    /// An Activity's own removal raises nothing: the row is gone, so there is nothing to reconcile.
    #[test]
    fn a_removed_activity_raises_nothing() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", PASS_THROUGH);
        let (_run, _frame, activity) = started(&version, json!({}), "Init");

        ActivityTaskDispatcher.changed(&Event::deleted(activity, 100), &queue);

        assert!(handed_out(&runnable_tasks).is_none());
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
        activity.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the state is a Task",
        )));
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

    /// A terminating status without a stop on the spec drives nothing: the spec is the decision, the
    /// status is only what a look recorded.
    #[tokio::test]
    async fn an_activity_ignores_a_stopping_status_without_a_recorded_stop() {
        let version = version("orders", PASS_OUTPUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Init");
        activity.status.state = ActivityState::Terminating {
            termination: Termination::inconsistent("the state is a Task"),
        };
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a stopping status alone must not append an entry"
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

    /// A Map opens one frame per item, each owned by the step and carrying its item and its index: the step
    /// itself does no work.
    #[tokio::test]
    async fn a_map_opens_one_frame_per_item() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "one frame per item");
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event.kind, ChangeKind::Created);
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries an item frame");
            };
            assert_eq!(child.spec.index, Some(index as u64));
            assert_eq!(child.spec.input, Some(json!({ "n": index })));
            assert_eq!(
                child.meta.owner,
                FiberOwner::Activity(activity.meta.reference()),
                "the step owns the frame it opened"
            );
            assert_eq!(child.meta.name.base(), run.meta.name.base());
            assert!(
                matches!(child.meta.name.suffix(), Some(GeneratedSuffix::Sequence(_))),
                "the item frame is named from the generated-name sequence"
            );
        }
        let mut names: Vec<_> = events
            .iter()
            .filter_map(|event| match &event.object {
                Object::Fiber(child) => Some(child.meta.name.to_string()),
                _ => None,
            })
            .collect();
        names.sort();
        names.dedup();
        assert_eq!(
            names.len(),
            events.len(),
            "every item frame has its own name"
        );
    }

    /// Once every item settled, the step completes with their results in index order — the index, not the
    /// order the rows are read back in, is what keeps them in place.
    #[tokio::test]
    async fn a_map_completes_with_its_item_results_in_index_order() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let second = item(&run, &activity, 1, succeeded(json!({ "n": 1 })));
        let first = item(&run, &activity, 0, succeeded(json!({ "n": 0 })));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![second, first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!([{ "n": 0 }, { "n": 1 }]));
        assert_eq!(completed(activity).1, &Continuation::End(Ending::Succeed));
    }

    /// A Map over no items completes with the empty array, not with the input a Pass would hand on.
    #[tokio::test]
    async fn a_map_with_no_items_completes_with_the_empty_array() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map","Items":[],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!([]));
    }

    /// An item's failure fails the state with that item's verdict, and the siblings still running are asked
    /// to stop: the work they would do can no longer be read.
    #[tokio::test]
    async fn a_failed_item_fails_the_map_and_stops_its_siblings() {
        let version = version("orders", MAP_THREE_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let first = item(&run, &activity, 0, succeeded(json!("a")));
        let second = item(
            &run,
            &activity,
            1,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("b was rejected".to_string()),
            }),
        );
        let mut third = item(&run, &activity, 2, ExecutionState::Running);
        third.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the item decided to terminate",
        )));
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &activity,
            vec![first, second, third],
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the sibling's stop and the state's end");
        let Object::Fiber(sibling) = &events[0].object else {
            panic!("the running sibling comes first");
        };
        assert_eq!(sibling.spec.stop, Some(StopCause::Cancel));
        let Object::Activity(activity) = &events[1].object else {
            panic!("the state's end follows");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("b was rejected"));
    }

    /// An item frame terminated without the map being stopped is an ownership violation, so the map leaves
    /// the step alone instead of inventing an outcome.
    #[tokio::test]
    async fn a_terminated_item_under_a_running_map_writes_nothing() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let first = item(
            &run,
            &activity,
            0,
            ExecutionState::Terminated {
                termination: Termination::inconsistent("the item could not run"),
            },
        );
        let second = item(&run, &activity, 1, succeeded(json!({ "n": 1 })));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "an item terminated outside the map's stop leaves the activity alone"
        );
    }

    /// An item frame cancelled without the map being stopped is likewise left alone.
    #[tokio::test]
    async fn a_cancelled_item_under_a_running_map_writes_nothing() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let first = item(&run, &activity, 0, ExecutionState::Cancelled);
        let second = item(&run, &activity, 1, succeeded(json!({ "n": 1 })));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "an item cancelled outside the map's stop leaves the activity alone"
        );
    }

    /// With no Items, the state reads its input as the items; a non-array input ends the step as ASL's query
    /// evaluation error.
    #[tokio::test]
    async fn a_map_over_a_non_array_input_fails_the_step() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("not an array"),
            "the cause names the input: {cause}"
        );
    }

    /// A stop on a Map enters the step's stopping state first and asks its item frames to stop in the same
    /// batch, holding the step in `Cancelling` until they settle. The step's cause wins over one an item
    /// frame chose itself.
    #[tokio::test]
    async fn cancelling_a_map_asks_its_item_frames_to_stop_first() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        let mut first = item(&run, &activity, 0, ExecutionState::Running);
        first.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the item decided to terminate",
        )));
        let second = item(&run, &activity, 1, ExecutionState::Running);
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the step's stopping state and both marks, one batch"
        );
        let Object::Activity(cancelling) = &events[0].object else {
            panic!("the step enters its stopping state first");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
        for event in &events[1..] {
            let Object::Fiber(child) = &event.object else {
                panic!("the marks come after the step's state");
            };
            assert_eq!(child.spec.stop, Some(StopCause::Cancel));
        }
    }

    /// An item frame that already carries the cause holds the step back: its own settle is the wake-up.
    #[tokio::test]
    async fn a_cancelling_map_waits_for_a_marked_item() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        let mut first = item(&run, &activity, 0, ExecutionState::Running);
        first.spec.stop = Some(StopCause::Cancel);
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Cancelling;
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the item is already on its way out"
        );
    }

    /// With no item frame still moving, a cancelling Map settles `Cancelled`.
    #[tokio::test]
    async fn a_cancelling_map_whose_items_settled_ends_cancelled() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Cancelling;
        let first = item(&run, &activity, 0, ExecutionState::Cancelled);
        let second = item(&run, &activity, 1, ExecutionState::Cancelled);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelled);
    }

    /// A marked Map marks the item frames it owns; their removal is what brings it back to remove itself.
    #[tokio::test]
    async fn a_marked_map_marks_its_item_frames() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.meta.deletion_timestamp = Some(150);
        let first = item(&run, &activity, 0, succeeded(json!({ "n": 0 })));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "marking the frame is one entry");
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert!(marked.meta.deletion_timestamp.is_some());
    }

    /// A marked Map with no item frames left removes itself.
    #[tokio::test]
    async fn a_marked_map_with_no_item_frames_removes_itself() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.meta.deletion_timestamp = Some(150);
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
    }

    /// An item frame's change — its removal included — wakes the step that opened it: that event is how a
    /// Map learns an item settled or is gone.
    #[test]
    fn an_item_frame_event_wakes_its_map() {
        let (enqueuer, runnable_tasks, _seams) = queue();
        let version = version("orders", MAP_ITEMS);
        let (run, _frame, activity) = started(&version, json!({}), "Each");
        let child = item(&run, &activity, 0, ExecutionState::Running);

        ActivityTaskDispatcher.changed(&Event::modified(child.clone(), 100), &enqueuer);
        assert_eq!(handed_out(&runnable_tasks), Some(activity.meta.key()));

        let (second, second_jobs, _seams) = queue();
        ActivityTaskDispatcher.changed(&Event::deleted(child, 100), &second);
        assert_eq!(handed_out(&second_jobs), Some(activity.meta.key()));
    }

    /// A Parallel opens one frame per branch, each owned by the step and carrying its branch index and the
    /// state's input — not the run's, which earlier states may have transformed.
    #[tokio::test]
    async fn a_parallel_opens_one_frame_per_branch() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({"order": "run"}), "Fan");
        activity.spec.input = json!({"order": "state"});
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "one frame per branch");
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event.kind, ChangeKind::Created);
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a branch frame");
            };
            assert_eq!(child.spec.index, Some(index as u64));
            assert_eq!(
                child.spec.input,
                Some(json!({"order": "state"})),
                "every branch starts from the state's input"
            );
            assert_eq!(
                child.meta.owner,
                FiberOwner::Activity(activity.meta.reference()),
                "the step owns the frame it opened"
            );
        }
    }

    /// A Parallel's `Arguments` are evaluated once and handed to every branch as its input.
    #[tokio::test]
    async fn a_parallel_arguments_are_evaluated_into_every_branch_input() {
        let version = version("orders", PARALLEL_ARGUMENTS);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Fan");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "one frame per branch");
        for event in events {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a branch frame");
            };
            assert_eq!(child.spec.input, Some(json!({"order": "a-arg"})));
        }
    }

    /// An `Arguments` that cannot be evaluated ends the step as ASL's query evaluation error before any
    /// branch frame is opened.
    #[tokio::test]
    async fn a_parallel_arguments_that_do_not_evaluate_fail_the_step() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Arguments":"{% $missingFunction() %}",
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert_eq!(batch.events().len(), 1, "a failed step opens nothing");
        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("Arguments"),
            "the cause names the field: {cause}"
        );
    }

    /// Once every branch settled, the step completes with their results in branch order — the index, not
    /// the order the rows are read back in, is what keeps them in place.
    #[tokio::test]
    async fn a_parallel_completes_with_its_branch_results_in_index_order() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Fan");
        let input = json!({"order": "a"});
        let second = branch(&run, &activity, 1, input.clone(), succeeded(json!("b")));
        let first = branch(&run, &activity, 0, input, succeeded(json!("a")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![second, first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!(["a", "b"]));
        assert_eq!(completed(activity).1, &Continuation::End(Ending::Succeed));
    }

    /// A Parallel's `Output` and `Assign` are evaluated once its branches settled, and the output
    /// replaces the result array.
    #[tokio::test]
    async fn a_parallel_output_and_assign_are_evaluated_after_its_branches() {
        let version = version("orders", PARALLEL_OUTPUT_ASSIGN);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Fan");
        let child = branch(
            &run,
            &activity,
            0,
            json!({"order": "a"}),
            succeeded(json!({"x": 1})),
        );
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![child]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"saw": "a"}));
        let assigned = completed(activity).2.as_ref().expect("the state assigned");
        assert_eq!(assigned.get("memo"), Some(&json!("a-memo")));
    }

    /// A branch's failure fails the state with that branch's verdict, and the branches still running are
    /// asked to stop: the work they would do can no longer be read.
    #[tokio::test]
    async fn a_failed_branch_fails_the_parallel_and_stops_its_siblings() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel","Branches":[
                {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}},
                {"StartAt":"C","States":{"C":{"Type":"Pass","End":true}}}
            ],"End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let input = json!({});
        let first = branch(&run, &activity, 0, input.clone(), succeeded(json!("a")));
        let second = branch(
            &run,
            &activity,
            1,
            input.clone(),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("b was rejected".to_string()),
            }),
        );
        let mut third = branch(&run, &activity, 2, input, ExecutionState::Running);
        third.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the branch decided to terminate",
        )));
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &activity,
            vec![first, second, third],
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the sibling's stop and the state's end");
        let Object::Fiber(sibling) = &events[0].object else {
            panic!("the running sibling comes first");
        };
        assert_eq!(sibling.spec.stop, Some(StopCause::Cancel));
        let Object::Activity(activity) = &events[1].object else {
            panic!("the state's end follows");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("b was rejected"));
    }

    /// A branch frame terminated without the parallel being stopped is an ownership violation, so the
    /// parallel leaves the step alone instead of inventing an outcome.
    #[tokio::test]
    async fn a_terminated_branch_under_a_running_parallel_writes_nothing() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let input = json!({});
        let first = branch(
            &run,
            &activity,
            0,
            input.clone(),
            ExecutionState::Terminated {
                termination: Termination::inconsistent("the branch could not run"),
            },
        );
        let second = branch(&run, &activity, 1, input, succeeded(json!("b")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a branch terminated outside the parallel's stop leaves the activity alone"
        );
    }

    /// A branch frame cancelled without the parallel being stopped is likewise left alone.
    #[tokio::test]
    async fn a_cancelled_branch_under_a_running_parallel_writes_nothing() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let input = json!({});
        let first = branch(&run, &activity, 0, input.clone(), ExecutionState::Cancelled);
        let second = branch(&run, &activity, 1, input, succeeded(json!("b")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a branch cancelled outside the parallel's stop leaves the activity alone"
        );
    }

    /// A stop on a Parallel enters the step's stopping state first and asks its branch frames to stop in the
    /// same batch, holding the step in `Cancelling` until they settle. The step's cause wins over one a
    /// branch frame chose itself.
    #[tokio::test]
    async fn cancelling_a_parallel_asks_its_branch_frames_to_stop_first() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        let input = json!({});
        let mut first = branch(&run, &activity, 0, input.clone(), ExecutionState::Running);
        first.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the branch decided to terminate",
        )));
        let second = branch(&run, &activity, 1, input, ExecutionState::Running);
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the step's stopping state and both marks, one batch"
        );
        let Object::Activity(cancelling) = &events[0].object else {
            panic!("the step enters its stopping state first");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
        for event in &events[1..] {
            let Object::Fiber(child) = &event.object else {
                panic!("the marks come after the step's state");
            };
            assert_eq!(child.spec.stop, Some(StopCause::Cancel));
        }
    }

    /// A Task state freezes its request into a Job, owned by the step, that a worker can find.
    #[tokio::test]
    async fn a_task_state_hands_its_work_to_a_job() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "creating the job is one entry");
        assert_eq!(events[0].kind, ChangeKind::Created);
        let Object::Job(job) = &events[0].object else {
            panic!("the entry carries the Job");
        };
        assert_eq!(job.status.state, JobState::Pending);
        assert_eq!(job.spec.resource, "take-orders");
        assert_eq!(job.spec.arguments, json!({"order": "a"}));
        assert_eq!(job.meta.owner, activity.meta.reference());
    }

    /// `Arguments` are evaluated when the job is created, so a worker receives the request already shaped.
    #[tokio::test]
    async fn task_arguments_shape_the_job() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "Arguments":{"order":"{% $states.input.order & \"-arg\" %}"},
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Work");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Job(job) = &batch.events()[0].object else {
            panic!("the entry carries the Job");
        };
        assert_eq!(job.spec.arguments, json!({"order": "a-arg"}));
    }

    /// A `TimeoutSeconds` records when the step must settle, so a job no worker claims still ends it.
    #[tokio::test]
    async fn a_task_with_a_timeout_records_when_it_must_settle() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the job and the step's deadline, one batch"
        );
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[1].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.wait_until, Some(130));
        assert_eq!(activity.status.state, ActivityState::Running);
    }

    /// A TimeoutSeconds expression that yields something other than a positive integer in range ends the
    /// step as ASL's query evaluation error.
    #[tokio::test]
    async fn a_task_timeout_expression_that_is_not_a_positive_integer_fails_the_step() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "TimeoutSeconds":"{% $states.input.timeout %}",
            "End":true}}}"#;
        for timeout in [
            json!(0),
            json!(-1),
            json!(1.5),
            json!("5"),
            json!(100_000_000),
        ] {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"timeout": timeout}), "Work");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let Object::Activity(activity) = &batch.events()[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_end(activity);
            assert_eq!(
                error.as_deref(),
                Some("States.QueryEvaluationError"),
                "{timeout}"
            );
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains("TimeoutSeconds"),
                "the cause names the field: {cause}"
            );
        }
    }

    /// A TimeoutSeconds that lands beyond the clock's range ends the step as a runtime error.
    #[tokio::test]
    async fn a_task_timeout_beyond_the_clock_range_fails_the_step() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, i64::MAX).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the step fails without creating a job");
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("TimeoutSeconds") && cause.contains("beyond the supported range"),
            "the cause names the field and the range: {cause}"
        );
    }

    /// A Task whose job is still with a worker writes nothing and hands its deadline to the timer.
    #[tokio::test]
    async fn a_task_waits_for_its_job() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.wait_until = Some(130);
        let job = job(&activity, 6, JobState::Pending);
        let (mut deps, clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let (stop, stopping) = watch::channel(false);
        let timer = Arc::clone(&deps.timer);
        let running = tokio::spawn(timer.run(stopping));

        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity.meta.key()), &deps).await;
        assert!(batch.events().is_empty(), "a waiting step writes nothing");
        side_effects.flush();

        let key = activity.meta.key();
        clock.set(130);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::InternalWakeActivity { activity } if activity == key),
            "the due wake names the waiting step"
        );

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }

    /// A completed job's result is the step's output when the state declares no `Output`.
    #[tokio::test]
    async fn a_completed_job_ends_the_step_with_its_result() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let job = job(
            &activity,
            6,
            JobState::Completed {
                output: json!({"total": 3}),
            },
        );
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "settling the step is one entry");
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"total": 3}));
        assert_eq!(completed(activity).1, &Continuation::End(Ending::Succeed));
    }

    /// A task owning more than one job waits rather than guessing or terminating.
    #[tokio::test]
    async fn a_task_owning_more_than_one_job_writes_nothing() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let older = job(
            &activity,
            5,
            JobState::Completed {
                output: json!({"total": 2}),
            },
        );
        let newest = job(
            &activity,
            6,
            JobState::Completed {
                output: json!({"total": 3}),
            },
        );
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![newest, older]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "an ambiguous task neither advances nor terminates"
        );
    }

    /// A Task's `Output` and `Assign` read the job's result as `$states.result`.
    #[tokio::test]
    async fn task_output_and_assign_read_the_result() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "Output":{"total":"{% $states.result.total %}"},
            "Assign":{"receipt":"{% $states.result.total & \"-receipt\" %}"},
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Work");
        let job = job(
            &activity,
            6,
            JobState::Completed {
                output: json!({"total": 3}),
            },
        );
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"total": 3.0}));
        let assigned = completed(activity).2.as_ref().expect("the assign recorded");
        assert_eq!(assigned["receipt"], json!("3-receipt"));
    }

    /// A failed job ends the step as a failure carrying the worker's verdict.
    #[tokio::test]
    async fn a_failed_job_ends_the_step_as_a_failure() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let job = job(
            &activity,
            6,
            JobState::Failed {
                error: "States.TaskFailed".to_string(),
                cause: Some("the order was rejected".to_string()),
            },
        );
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.TaskFailed"));
        assert_eq!(cause.as_deref(), Some("the order was rejected"));
    }

    /// A task that ran past its deadline ends as `States.Timeout` and asks the job to stop through its
    /// spec in the same batch: a worker may still be running it.
    #[tokio::test]
    async fn a_task_that_ran_past_its_deadline_times_out() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.wait_until = Some(100);
        let job = job(&activity, 6, JobState::Pending);
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the step's end and the job's stop request, one batch"
        );
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.Timeout"));
        assert!(
            cause.as_deref().is_some_and(|cause| cause.contains("100")),
            "the cause names the deadline"
        );
        let Object::Job(stopped) = &events[1].object else {
            panic!("the entry carries the Job");
        };
        assert_eq!(stopped.meta.key(), job.meta.key());
        assert_eq!(stopped.status.state, JobState::Pending);
        let Some(StopCause::Terminate(termination)) = &stopped.spec.stop else {
            panic!("the stop is recorded on the job's spec");
        };
        assert_eq!(termination.code, TerminationCode::Timeout);
    }

    /// A job cancelled without the step being stopped is an ownership violation, so the task leaves the
    /// step alone instead of inventing an outcome.
    #[tokio::test]
    async fn a_job_cancelled_under_a_running_task_writes_nothing() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let job = job(&activity, 6, JobState::Cancelled);
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a job stopped outside the step's stop leaves the activity alone"
        );
    }

    /// A terminated job under a running task is likewise left alone, since only the step's stop may end it.
    #[tokio::test]
    async fn a_terminated_job_under_a_running_task_writes_nothing() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let termination = Termination::inconsistent("the job could not run");
        let job = job(&activity, 6, JobState::Terminated { termination });
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a job terminated outside the step's stop leaves the activity alone"
        );
    }

    /// A stop on a Task enters `Cancelling` first, then asks the Job it handed work to stop through its
    /// spec, and holds the step there until the job is terminal.
    #[tokio::test]
    async fn cancelling_a_task_marks_its_job_to_stop_and_keeps_the_step_cancelling() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.spec.stop = Some(StopCause::Cancel);
        let job = job(&activity, 6, JobState::Pending);
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the step's stopping state and the job's stop request, one batch"
        );
        let Object::Activity(activity) = &events[0].object else {
            panic!("the step enters its stopping state first");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelling);
        let Object::Job(stopped) = &events[1].object else {
            panic!("the job's stop request follows");
        };
        assert_eq!(events[1].kind, ChangeKind::Modified);
        assert_eq!(stopped.meta.key(), job.meta.key());
        assert_eq!(stopped.status.state, JobState::Pending);
        assert_eq!(stopped.spec.stop, Some(StopCause::Cancel));
    }

    /// A stop on a Task with no job to wait for records `Cancelling` and then settles `Cancelled` directly.
    #[tokio::test]
    async fn cancelling_a_task_without_a_job_enters_cancelling_then_cancels() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded_at(&version, &run, &frame, &activity, 100).await.0;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the step enters cancelling and then cancels"
        );
        let Object::Activity(cancelling) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
        let Object::Activity(cancelled) = &events[1].object else {
            panic!("the second entry carries the Activity");
        };
        assert_eq!(cancelled.status.state, ActivityState::Cancelled);
    }

    /// Once the job of a cancelling Task is terminal, the next look records the step as cancelled.
    #[tokio::test]
    async fn a_task_stop_settles_once_its_job_is_terminal() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.spec.stop = Some(StopCause::Cancel);
        activity.status.state = ActivityState::Cancelling;
        let mut job = job(&activity, 6, JobState::Cancelled);
        job.spec.stop = Some(StopCause::Cancel);
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "settling the step is one entry");
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelled);
    }

    /// A marked Task marks the Job it created for deletion and stays until the Job is removed.
    #[tokio::test]
    async fn a_marked_task_marks_its_job_for_deletion() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.meta.deletion_timestamp = Some(100);
        let job = job(&activity, 6, JobState::Pending);
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the step stays until its job is gone");
        let Object::Job(marked) = &events[0].object else {
            panic!("the entry carries the Job");
        };
        assert_eq!(events[0].kind, ChangeKind::Modified);
        assert_eq!(marked.meta.key(), job.meta.key());
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
    }
}
