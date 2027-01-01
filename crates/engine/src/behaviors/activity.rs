use async_trait::async_trait;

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
            | Request::RenewJobClaim { .. }
            | Request::CompleteJob { .. }
            | Request::FailJob { .. }
            | Request::InternalWakeExecution { .. }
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
            return states::StateReconcilerFactory::build(&activity)
                .reconcile_deletion(ctx, activity)
                .await;
        }
        // A stop recorded on the step — by its frame or by a look of the step itself — ends its work and
        // settles on the outcome that stop implies.
        if let Some(cause) = activity.spec.stop.clone() {
            return states::StateReconcilerFactory::build(&activity)
                .reconcile_stop(ctx, activity, cause)
                .await;
        }
        match activity.status.state {
            ActivityState::Running => {
                states::StateReconcilerFactory::build(&activity)
                    .reconcile(ctx, activity)
                    .await
            }
            ActivityState::Completing { .. } => {
                states::StateReconcilerFactory::build(&activity)
                    .reconcile_completing(ctx, activity)
                    .await
            }
            ActivityState::Cancelling
            | ActivityState::Terminating { .. }
            | ActivityState::Completed { .. }
            | ActivityState::Cancelled
            | ActivityState::Terminated { .. } => Ok(()),
        }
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
        Activity, ActivityKind, ActivityRuntime, ActivitySpec, ActivityState, ActivityStatus,
        Batch, ChangeKind, Completion, Continuation, Ending, Execution, ExecutionKind,
        ExecutionSpec, ExecutionState, ExecutionStatus, Fiber, FiberKind, FiberOwner, FiberSpec,
        FiberStatus, FlowKind, FlowVersion, FlowVersionKind, GeneratedSuffix, Job, JobClaim,
        JobKind, JobSpec, JobState, JobStatus, MapActivityPlan, MapActivityProgress,
        MapActivityRuntime, NoOwner, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
        ParallelActivityProgress, ParallelActivityRuntime, StopCause, TaskActivityRuntime,
        Termination, TerminationCode, WaitActivityRuntime,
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

    /// A Map whose ItemSelector combines the Map input, the item's context and a variable.
    const MAP_ITEM_SELECTOR: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":[{"sku":"A","price":10},{"sku":"B","price":20}],
            "ItemSelector":{
                "order":"{% $states.input.orderId %}",
                "index":"{% $states.context.Map.Item.Index %}",
                "sku":"{% $states.context.Map.Item.Value.sku %}",
                "tax":"{% $taxRate %}"
            },
            "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
            "End":true}
    }}"#;

    /// A Map over three items with a literal concurrency limit of two.
    const MAP_BOUNDED_ITEMS: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":["a","b","c"],
            "MaxConcurrency":2,
            "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
            "End":true}
    }}"#;

    /// A Map over three items that may run just one item at a time.
    const MAP_SERIAL_ITEMS: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":["a","b","c"],
            "MaxConcurrency":1,
            "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
            "End":true}
    }}"#;

    /// A Map over three items with an explicit zero, which ASL defines as unlimited.
    const MAP_ZERO_MAX_CONCURRENCY: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":["a","b","c"],
            "MaxConcurrency":0,
            "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
            "End":true}
    }}"#;

    /// A Map whose concurrency limit is read from its input when the Map is planned.
    const MAP_EXPRESSION_MAX_CONCURRENCY: &str = r#"{"StartAt":"Each","States":{
        "Each":{"Type":"Map",
            "Items":["a","b","c"],
            "MaxConcurrency":"{% $states.input.limit %}",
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
                timeout_seconds: None,
                stop: None,
            },
            status: ExecutionStatus {
                state: ExecutionState::Running,
                deadline: None,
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
            spec: FiberSpec::root(
                owner,
                execution.spec.input.clone(),
                spica_asl::StatePath::root().state("Init"),
            ),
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
                execution: execution.meta.reference(),
                variables: frame.variables(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                runtime: None,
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

    /// The state a child frame of `activity` starts at. Fixture frames that are only cleaned up never
    /// activate a state, so the root path stands in where the step opens no matching child.
    fn child_start_at(activity: &Activity, index: u64) -> spica_asl::StatePath {
        match activity.spec.definition.as_ref() {
            spica_asl::CompiledState::Map(map) => map.item_processor.clone(),
            spica_asl::CompiledState::Parallel(parallel) => parallel
                .branches
                .get(index as usize)
                .cloned()
                .unwrap_or_else(spica_asl::StatePath::root),
            _ => spica_asl::StatePath::root(),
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
                input: json!({ "n": index }),
                variables: Map::new(),
                index: Some(index),
                start_at: child_start_at(activity, index),
                attempt: 1,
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
                input,
                variables: Map::new(),
                index: Some(index),
                start_at: child_start_at(activity, index),
                attempt: 1,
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

    /// Put a Map Activity past its planning look: the plan holds `selected_items` with no concurrency
    /// limit, and attempt 1 is the one whose item frames a test seeds. Callers that need other plan
    /// fields overwrite them on the runtime afterwards.
    fn map_attempt_started(activity: &mut Activity, selected_items: Vec<Value>) {
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: Some(MapActivityPlan {
                selected_items,
                max_concurrency: None,
                tolerated_failures: 0,
            }),
            progress: MapActivityProgress {
                attempt: 1,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
    }

    /// Put a Parallel Activity past its setup looks: attempt 1 is the one whose branch frames a test
    /// seeds. Callers that need other runtime fields overwrite them afterwards.
    fn parallel_attempt_started(activity: &mut Activity) {
        activity.status.runtime = Some(ActivityRuntime::Parallel(ParallelActivityRuntime {
            progress: ParallelActivityProgress {
                attempt: 1,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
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
    async fn seeded_with_fibers_at(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        children: Vec<Fiber>,
        now: i64,
    ) -> (TestSeams, Arc<FixedClock>) {
        let mut deps = seeded_with_fibers(version, execution, frame, activity, children).await;
        let fixed = deps.use_fixed_clock(now);
        (deps, fixed)
    }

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
                execution: activity.spec.execution.clone(),
                stop: None,
                attempt: 1,
                heartbeat_seconds: None,
            },
            status: JobStatus { attempt: 1, state },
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

    /// Run the two setup looks a Map Activity needs before its first attempt: one writes the initial
    /// runtime and one records the attempt as started, leaving the returned look to plan and launch.
    async fn start_map_attempt(deps: &TestSeams, key: &ObjectKey) -> Batch {
        let initialized = stage(&reconcile(key.clone()), deps).await;
        crate::testing::apply_events(&deps.storage(), initialized.events()).await;
        let started = stage(&reconcile(key.clone()), deps).await;
        crate::testing::apply_events(&deps.storage(), started.events()).await;
        stage(&reconcile(key.clone()), deps).await
    }

    /// Run the two setup looks a Parallel Activity needs before its first attempt: one writes the
    /// initial runtime and one records the attempt as started, leaving the returned look to launch.
    async fn start_parallel_attempt(deps: &TestSeams, key: &ObjectKey) -> Batch {
        let initialized = stage(&reconcile(key.clone()), deps).await;
        crate::testing::apply_events(&deps.storage(), initialized.events()).await;
        let started = stage(&reconcile(key.clone()), deps).await;
        crate::testing::apply_events(&deps.storage(), started.events()).await;
        stage(&reconcile(key.clone()), deps).await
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

    /// How an Activity entered `Completing` to fail, panicking if it is not a failing completion
    /// waiting for its item frames to settle.
    fn failing_completing(activity: &Activity) -> (&Option<String>, &Option<String>) {
        match &activity.status.state {
            ActivityState::Completing {
                continuation: Continuation::End(Ending::Fail { error, cause }),
                ..
            } => (error, cause),
            state => panic!("the activity is completing as a failure: {state:?}"),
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
        assert_eq!(
            activity.status.runtime,
            Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 110 }))
        );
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
            assert_eq!(
                activity.status.runtime,
                Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 100 })),
                "{definition}"
            );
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
        activity.status.runtime = Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 110 }));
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
        activity.status.runtime = Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 110 }));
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
        assert_eq!(activity.status.runtime, None);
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
        assert_eq!(
            activity.status.runtime,
            Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 105 }))
        );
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
        assert_eq!(
            activity.status.runtime,
            Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 200 }))
        );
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
        assert_eq!(
            activity.status.runtime,
            Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 200 }))
        );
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
        activity.status.runtime = Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 110 }));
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
            runtime: None,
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
            runtime: None,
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

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 3, "the plan and one frame per item");
        let Object::Activity(planned) = &events[0].object else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
            panic!("the plan is the state's runtime");
        };
        let plan = runtime
            .plan
            .as_ref()
            .expect("the recorded Map runtime has a plan");
        assert_eq!(
            plan.selected_items,
            vec![json!({ "n": 0 }), json!({ "n": 1 })]
        );
        assert_eq!(plan.max_concurrency, None);
        assert_eq!(plan.tolerated_failures, 0);
        assert_eq!(
            runtime.progress,
            MapActivityProgress {
                attempt: 1,
                started: 2,
                succeeded: 0,
                failed: 0
            }
        );
        let frames = &events[1..];
        for (index, event) in frames.iter().enumerate() {
            assert_eq!(event.kind, ChangeKind::Created);
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries an item frame");
            };
            assert_eq!(child.spec.index, Some(index as u64));
            assert_eq!(child.spec.input, json!({ "n": index }));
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
        let mut names: Vec<_> = frames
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
            frames.len(),
            "every item frame has its own name"
        );
    }

    /// ItemSelector runs once per item before any frame exists: the resulting value becomes the child's
    /// input, while the original index is retained and `$states.input` remains the Map state's input.
    #[tokio::test]
    async fn a_map_item_selector_shapes_each_item_before_opening_its_frame() {
        let version = version("orders", MAP_ITEM_SELECTOR);
        let (run, frame, mut activity) = started(&version, json!({"orderId": "O-100"}), "Each");
        activity
            .spec
            .variables
            .insert("taxRate".to_string(), json!(0.1));
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 3, "the plan and one frame per item");
        let Object::Activity(planned) = &events[0].object else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
            panic!("the plan is the state's runtime");
        };
        let plan = runtime
            .plan
            .as_ref()
            .expect("the recorded Map runtime has a plan");
        assert_eq!(plan.selected_items.len(), 2);
        assert_eq!(plan.selected_items[0]["sku"], json!("A"));
        assert_eq!(plan.selected_items[1]["sku"], json!("B"));
        for (index, event) in events[1..].iter().enumerate() {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries an item frame");
            };
            let sku = if index == 0 { "A" } else { "B" };
            assert_eq!(
                child.spec.input,
                json!({
                    "order": "O-100",
                    "index": index as f64,
                    "sku": sku,
                    "tax": 0.1,
                })
            );
            assert_eq!(child.spec.index, Some(index as u64));
        }
    }

    /// A failing ItemSelector ends the step as a query evaluation error without opening any frame.
    #[tokio::test]
    async fn a_map_item_selector_failure_fails_the_step_without_opening_frames() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "ItemSelector":{"value":"{% $missingFunction() %}"},
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the failure is the only change");
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_completing(activity);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("ItemSelector") && cause.contains("$missingFunction"),
            "the cause names the selector expression: {cause}"
        );
    }

    /// Once every item settled, the step completes with their results in index order — the index, not the
    /// order the rows are read back in, is what keeps them in place.
    #[tokio::test]
    async fn a_map_completes_with_its_item_results_in_index_order() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!({ "n": 0 }), json!({ "n": 1 })]);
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

    /// A Map's `Output` reads the item results, in index order, as `$states.result`.
    #[tokio::test]
    async fn a_map_output_reads_the_item_results_as_states_result() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Output":{"items":"{% $states.result %}"},
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!("a"), json!("b")]);
        let second = item(&run, &activity, 1, succeeded(json!("B")));
        let first = item(&run, &activity, 0, succeeded(json!("A")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![second, first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"items": ["A", "B"]}));
        assert_eq!(completed(activity).2, &None);
    }

    /// A Map's `Assign` reads the original item results as `$states.result`, independent of `Output`.
    #[tokio::test]
    async fn a_map_assign_reads_the_item_results_before_output() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Output":{"wrapped":"{% $states.result %}"},
                "Assign":{"seen":"{% $states.result %}"},
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!("a"), json!("b")]);
        let second = item(&run, &activity, 1, succeeded(json!("B")));
        let first = item(&run, &activity, 0, succeeded(json!("A")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![second, first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"wrapped": ["A", "B"]}));
        let assigned = completed(activity).2.as_ref().expect("the Assign recorded");
        assert_eq!(assigned.get("seen"), Some(&json!(["A", "B"])));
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

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!([]));
    }

    /// A bounded Map opens only as many frames as its limit allows, then refills a free slot when an item
    /// settles. The persisted progress records what the child frames have already done, and results keep
    /// their original item order.
    #[tokio::test]
    async fn a_bounded_map_launches_to_its_limit_and_refills_a_slot() {
        let version = version("orders", MAP_BOUNDED_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 3, "the plan and two item frames");
        let Object::Activity(planned) = &events[0].object else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
            panic!("the plan is the state's runtime");
        };
        let plan = runtime
            .plan
            .as_ref()
            .expect("the recorded Map runtime has a plan");
        assert_eq!(
            plan.selected_items,
            vec![json!("a"), json!("b"), json!("c")]
        );
        assert_eq!(plan.max_concurrency, Some(2));
        assert_eq!(
            runtime.progress,
            MapActivityProgress {
                attempt: 1,
                started: 2,
                succeeded: 0,
                failed: 0
            }
        );
        for (offset, event) in events[1..].iter().enumerate() {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries an item frame");
            };
            assert_eq!(child.spec.index, Some(offset as u64));
            assert_eq!(child.spec.input, json!(["a", "b"][offset]));
        }

        let first = item(&run, planned, 0, succeeded(json!("A")));
        let second = item(&run, planned, 1, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, planned, vec![first, second]).await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the progress and the next item frame");
        let Object::Activity(advanced) = &events[0].object else {
            panic!("the progress is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &advanced.status.runtime else {
            panic!("the plan survives the next look");
        };
        assert_eq!(
            runtime.progress,
            MapActivityProgress {
                attempt: 1,
                started: 3,
                succeeded: 1,
                failed: 0
            }
        );
        let Object::Fiber(third) = &events[1].object else {
            panic!("the entry carries the next item frame");
        };
        assert_eq!(third.spec.index, Some(2));
        assert_eq!(third.spec.input, json!("c"));

        let first = item(&run, advanced, 0, succeeded(json!("A")));
        let third = item(&run, advanced, 2, succeeded(json!("C")));
        let second = item(&run, advanced, 1, succeeded(json!("B")));
        let deps =
            seeded_with_fibers(&version, &run, &frame, advanced, vec![third, first, second]).await;

        let batch = stage(&reconcile(advanced.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "completion is one entry");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(done.status.runtime, None);
        assert_eq!(completed(done).0, &json!(["A", "B", "C"]));
    }

    /// The limit expression is evaluated once while planning. Changing the state's input afterwards does
    /// not change the plan the running Map is filling.
    #[tokio::test]
    async fn a_map_max_concurrency_expression_is_evaluated_once_when_planning() {
        let version = version("orders", MAP_EXPRESSION_MAX_CONCURRENCY);
        let (run, frame, activity) = started(&version, json!({"limit": 2}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 3, "the plan and two item frames");
        let Object::Activity(planned) = &events[0].object else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
            panic!("the plan is the state's runtime");
        };
        assert_eq!(
            runtime
                .plan
                .as_ref()
                .expect("the recorded Map runtime has a plan")
                .max_concurrency,
            Some(2)
        );

        let mut changed = planned.clone();
        changed.spec.input = json!({"limit": 1});
        let first = item(&run, &changed, 0, succeeded(json!("A")));
        let second = item(&run, &changed, 1, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, &changed, vec![first, second]).await;

        let batch = stage(&reconcile(changed.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the persisted limit of two leaves a slot open for the third item"
        );
        let Object::Activity(advanced) = &events[0].object else {
            panic!("the progress is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &advanced.status.runtime else {
            panic!("the plan survives the next look");
        };
        assert_eq!(
            runtime
                .plan
                .as_ref()
                .expect("the running Map has a plan")
                .max_concurrency,
            Some(2)
        );
        let Object::Fiber(third) = &events[1].object else {
            panic!("the entry carries the next item frame");
        };
        assert_eq!(third.spec.index, Some(2));
    }

    /// A limit that cannot be evaluated, or does not evaluate to a non-negative integer, fails the Map
    /// before any item frame exists.
    #[tokio::test]
    async fn a_map_with_an_invalid_max_concurrency_fails_before_opening_frames() {
        let cases = [
            (
                r#"{"StartAt":"Each","States":{
                    "Each":{"Type":"Map",
                        "Items":["a","b"],
                        "MaxConcurrency":"{% $missingFunction() %}",
                        "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                        "End":true}
                }}"#,
                "$missingFunction",
            ),
            (
                r#"{"StartAt":"Each","States":{
                    "Each":{"Type":"Map",
                        "Items":["a","b"],
                        "MaxConcurrency":"{% 'many' %}",
                        "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                        "End":true}
                }}"#,
                "not a non-negative integer",
            ),
        ];
        for (definition, expected) in cases {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({}), "Each");
            let deps = seeded(&version, &run, &frame, &activity).await;

            let batch = start_map_attempt(&deps, &activity.meta.key()).await;

            let events = batch.events();
            assert_eq!(events.len(), 1, "a failed plan opens no frames");
            let Object::Activity(activity) = &events[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_completing(activity);
            assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains("MaxConcurrency") && cause.contains(expected),
                "the cause names the field and the problem: {cause}"
            );
        }
    }

    /// An explicit zero means unlimited: every item frame opens in the first look.
    #[tokio::test]
    async fn a_map_with_zero_max_concurrency_is_unlimited() {
        let version = version("orders", MAP_ZERO_MAX_CONCURRENCY);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 4, "the plan and all three item frames");
        let Object::Activity(planned) = &events[0].object else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
            panic!("the plan is the state's runtime");
        };
        assert_eq!(
            runtime
                .plan
                .as_ref()
                .expect("the recorded Map runtime has a plan")
                .max_concurrency,
            None
        );
        assert_eq!(runtime.progress.started, 3);
        for (offset, event) in events[1..].iter().enumerate() {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries an item frame");
            };
            assert_eq!(child.spec.index, Some(offset as u64));
        }
    }

    /// A limit of one runs the items serially: while the single slot is occupied a look writes nothing,
    /// and the next item opens only once the running item settles.
    #[tokio::test]
    async fn a_serial_map_waits_for_its_slot_before_opening_the_next_item() {
        let version = version("orders", MAP_SERIAL_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the plan and the first item frame");
        let Object::Activity(planned) = &events[0].object else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
            panic!("the plan is the state's runtime");
        };
        assert_eq!(
            runtime
                .plan
                .as_ref()
                .expect("the recorded Map runtime has a plan")
                .max_concurrency,
            Some(1)
        );
        assert_eq!(runtime.progress.started, 1);
        let Object::Fiber(first) = &events[1].object else {
            panic!("the entry carries the first item frame");
        };
        assert_eq!(first.spec.index, Some(0));

        let running = item(&run, planned, 0, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, planned, vec![running]).await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a full slot writes no progress and opens no frame"
        );

        let settled = item(&run, planned, 0, succeeded(json!("A")));
        let deps = seeded_with_fibers(&version, &run, &frame, planned, vec![settled]).await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the progress and the second item frame");
        let Object::Activity(advanced) = &events[0].object else {
            panic!("the progress is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &advanced.status.runtime else {
            panic!("the plan survives the next look");
        };
        assert_eq!(
            runtime.progress,
            MapActivityProgress {
                attempt: 1,
                started: 2,
                succeeded: 1,
                failed: 0
            }
        );
        let Object::Fiber(second) = &events[1].object else {
            panic!("the entry carries the second item frame");
        };
        assert_eq!(second.spec.index, Some(1));
        assert_eq!(second.spec.input, json!("b"));
    }

    /// A failure beyond the tolerated count moves a bounded Map into `Completing` without launching
    /// pending items. The next look marks open siblings to terminate because their ancestor failed, the
    /// look after that waits on the marked sibling, and the Map completes once every child is terminal.
    #[tokio::test]
    async fn a_failed_item_enters_completing_without_launching_pending_items() {
        let version = version("orders", MAP_BOUNDED_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded first");
        };
        let planned = planned.clone();

        let first = item(
            &run,
            &planned,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("a was rejected".to_string()),
            }),
        );
        let second = item(&run, &planned, 1, ExecutionState::Running);
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &planned,
            vec![first.clone(), second.clone()],
        )
        .await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering Completing is one entry");
        assert!(
            events.iter().all(|event| event.kind != ChangeKind::Created),
            "the pending third item is never launched"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let completing = completing.clone();
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!("the state is completing: {:?}", completing.status.state);
        };
        assert_eq!(*output, Value::Null);
        assert_eq!(*assigned, None);
        let Continuation::End(Ending::Fail { error, cause }) = continuation else {
            panic!("completing carries the failure continuation");
        };
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("a was rejected"));

        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &completing,
            vec![first.clone(), second],
        )
        .await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the open sibling is marked to terminate");
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the sibling Fiber");
        };
        let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
            panic!("the sibling is terminated: {:?}", marked.spec.stop);
        };
        assert_eq!(termination.code, TerminationCode::Cleanup);
        assert!(termination.reason.contains("Boom"), "{termination:?}");
        assert!(
            termination.reason.contains("a was rejected"),
            "{termination:?}"
        );
        let mut marked = marked.clone();

        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &completing,
            vec![first.clone(), marked.clone()],
        )
        .await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;
        assert!(
            batch.events().is_empty(),
            "the Map waits for the marked sibling to settle"
        );

        marked.status.state = ExecutionState::Terminated {
            termination: Termination::cleanup("the map failed"),
        };
        let deps =
            seeded_with_fibers(&version, &run, &frame, &completing, vec![first, marked]).await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "completion is one entry");
        let Object::Activity(completed) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed.status.runtime, None);
        let (error, cause) = failing_end(completed);
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("a was rejected"));
    }

    /// Stopping a bounded Map stops its running items and leaves the pending plan unopened.
    #[tokio::test]
    async fn stopping_a_bounded_map_does_not_launch_pending_items() {
        let version = version("orders", MAP_SERIAL_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded first");
        };
        let mut planned = planned.clone();
        planned.spec.stop = Some(StopCause::Cancel);
        let first = item(&run, &planned, 0, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, &planned, vec![first]).await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the stopping state and the item's mark");
        assert!(
            events.iter().all(|event| event.kind != ChangeKind::Created),
            "the pending items are never launched"
        );
        let Object::Activity(cancelling) = &events[0].object else {
            panic!("the step enters its stopping state first");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
        assert_eq!(cancelling.status.runtime, None);
        let Object::Fiber(child) = &events[1].object else {
            panic!("the mark comes after the step's state");
        };
        assert_eq!(child.spec.stop, Some(StopCause::Cancel));
    }

    /// Deleting a bounded Map marks its open item frames and opens none of the pending items.
    #[tokio::test]
    async fn deleting_a_bounded_map_does_not_launch_pending_items() {
        let version = version("orders", MAP_SERIAL_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded first");
        };
        let mut planned = planned.clone();
        planned.meta.deletion_timestamp = Some(150);
        let first = item(&run, &planned, 0, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, &planned, vec![first]).await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "only the open item frame is marked");
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert!(marked.meta.deletion_timestamp.is_some());
    }

    /// A Map without a runtime initializes attempt 1 on its first look and writes nothing else yet.
    #[tokio::test]
    async fn a_running_map_without_runtime_initializes_its_first_attempt() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "initializing the runtime is one entry");
        let Object::Activity(initialized) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            initialized.status.runtime,
            Some(ActivityRuntime::Map(MapActivityRuntime {
                plan: None,
                progress: MapActivityProgress {
                    attempt: 0,
                    started: 0,
                    succeeded: 0,
                    failed: 0,
                },
                attempt: 1,
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            }))
        );
    }

    /// A Map whose runtime belongs to another state writes nothing and leaves the runtime in place.
    #[tokio::test]
    async fn a_running_map_with_another_states_runtime_writes_nothing() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.status.runtime = Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 110 }));
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a runtime belonging to another state is left alone"
        );
    }

    /// A Map that fails does not replace a stop its child already recorded; it waits for that child to
    /// settle under its own cause before completing as a failure.
    #[tokio::test]
    async fn a_failed_map_waits_for_a_child_that_was_already_stopping() {
        let version = version("orders", MAP_THREE_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!("a"), json!("b"), json!("c")]);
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
            vec![first.clone(), second.clone(), third.clone()],
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering Completing is one entry");
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let completing = completing.clone();

        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &completing,
            vec![first.clone(), second.clone(), third.clone()],
        )
        .await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;
        assert!(
            batch.events().is_empty(),
            "the child already has a stop, so the Map waits instead of overwriting it"
        );

        let mut third = third;
        third.status.state = ExecutionState::Terminated {
            termination: Termination::inconsistent("the item decided to terminate"),
        };
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &completing,
            vec![first, second, third],
        )
        .await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "completion is one entry");
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("b was rejected"));
    }

    /// An item frame terminated without the Map being stopped cannot deliver a result, so it counts as
    /// a failed item and the attempt ends through the regular failure path.
    #[tokio::test]
    async fn a_terminated_item_under_a_running_map_fails_the_attempt() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!({ "n": 0 }), json!({ "n": 1 })]);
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

        let events = batch.events();
        assert_eq!(events.len(), 1, "the failure is one Activity write");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_completing(done);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("terminated") && cause.contains("the item could not run"),
            "the cause names the termination: {cause}"
        );
    }

    /// An item frame cancelled without the Map being stopped likewise counts as a failed item.
    #[tokio::test]
    async fn a_cancelled_item_under_a_running_map_fails_the_attempt() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!({ "n": 0 }), json!({ "n": 1 })]);
        let first = item(&run, &activity, 0, ExecutionState::Cancelled);
        let second = item(&run, &activity, 1, succeeded(json!({ "n": 1 })));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the failure is one Activity write");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_completing(done);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("cancelled"),
            "the cause names the cancellation: {cause}"
        );
    }

    /// An item frame stopped by anything but the Map feeds the same retry path as an ordinary failure:
    /// a matching retrier schedules the next attempt instead of ending the step.
    #[tokio::test]
    async fn a_terminated_item_retries_the_map_when_a_retrier_matches() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        map_attempt_started(&mut activity, vec![json!("a"), json!("b")]);
        let first = item(
            &run,
            &activity,
            0,
            ExecutionState::Terminated {
                termination: Termination::inconsistent("the item could not run"),
            },
        );
        let second = item(&run, &activity, 1, succeeded(json!("b")));
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, vec![first, second], 100)
                .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Map(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.failed, 1);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
    }

    /// A retried attempt keeps the plan evaluated for the Activity instead of evaluating the state's
    /// items again, so frames open the planned items even when they differ from the current input.
    #[tokio::test]
    async fn a_retried_map_keeps_its_stored_plan() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: Some(MapActivityPlan {
                selected_items: vec![json!("stored")],
                max_concurrency: None,
                tolerated_failures: 0,
            }),
            progress: MapActivityProgress {
                attempt: 2,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 2,
            retrier_attempts: vec![1],
            next_attempt_at: None,
        }));
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the stored plan's item only");
        let Object::Activity(retrying) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &retrying.status.runtime else {
            panic!("the attempt keeps its Map runtime");
        };
        assert_eq!(
            runtime
                .plan
                .as_ref()
                .expect("the stored plan survives")
                .selected_items,
            vec![json!("stored")]
        );
        let Object::Fiber(child) = &events[1].object else {
            panic!("the entry carries the item frame");
        };
        assert_eq!(child.spec.input, json!("stored"));
        assert_eq!(child.spec.attempt, 2);
    }

    /// Preparing an attempt stops earlier item frames in bounded batches, so a large fan-out never writes
    /// an unbounded batch on one look and the ordered marks resume on the next.
    #[tokio::test]
    async fn a_map_attempt_stops_earlier_item_frames_in_bounded_batches() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: None,
            progress: MapActivityProgress {
                attempt: 0,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let children: Vec<Fiber> = (0..101)
            .map(|index| {
                let mut child = item(&run, &activity, index, ExecutionState::Running);
                child.spec.attempt = 0;
                child
            })
            .collect();
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 100, "one look marks a bounded batch");
        for event in events {
            let Object::Fiber(marked) = &event.object else {
                panic!("the entry carries a Fiber");
            };
            let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
                panic!("the earlier frame is stopped: {:?}", marked.spec.stop);
            };
            assert_eq!(termination.code, TerminationCode::Cleanup);
        }
        crate::testing::apply_events(&deps.storage(), batch.events()).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the next look marks the rest");
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the last Fiber");
        };
        assert!(
            marked.spec.stop.is_some(),
            "the last earlier frame is marked"
        );

        crate::testing::apply_events(&deps.storage(), batch.events()).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        assert!(
            batch.events().is_empty(),
            "the attempt waits for every marked frame to settle"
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

        let batch = start_map_attempt(&deps, &activity.meta.key()).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_completing(activity);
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

    /// Literal and expression thresholds are normalized once against the planned item count; when both are
    /// configured the stricter threshold wins, and the count is clamped to the number of planned items.
    #[tokio::test]
    async fn a_map_normalizes_tolerated_failure_thresholds_when_planning() {
        let cases = [
            ("\"ToleratedFailureCount\":2,", "", json!({}), 2),
            ("", "\"ToleratedFailurePercentage\":50,", json!({}), 1),
            (
                "\"ToleratedFailureCount\":2,",
                "\"ToleratedFailurePercentage\":50,",
                json!({}),
                1,
            ),
            ("\"ToleratedFailureCount\":10,", "", json!({}), 3),
            ("", "\"ToleratedFailurePercentage\":100,", json!({}), 3),
            (
                "\"ToleratedFailureCount\":\"{% $states.input.count %}\",",
                "",
                json!({"count": 1}),
                1,
            ),
            (
                "",
                "\"ToleratedFailurePercentage\":\"{% $states.input.percent %}\",",
                json!({"percent": 60}),
                1,
            ),
            (
                "\"ToleratedFailureCount\":\"{% $states.input.count %}\",",
                "\"ToleratedFailurePercentage\":\"{% $states.input.percent %}\",",
                json!({"count": 2, "percent": 60}),
                1,
            ),
        ];
        for (count, percentage, input, expected) in cases {
            let definition = format!(
                r#"{{"StartAt":"Each","States":{{
                    "Each":{{"Type":"Map",
                        "Items":["a","b","c"],
                        {count}
                        {percentage}
                        "ItemProcessor":{{"StartAt":"Work","States":{{"Work":{{"Type":"Pass","End":true}}}}}},
                        "End":true}}
                }}}}"#
            );
            let version = version("orders", &definition);
            let (run, frame, activity) = started(&version, input, "Each");
            let deps = seeded(&version, &run, &frame, &activity).await;

            let batch = start_map_attempt(&deps, &activity.meta.key()).await;

            let Object::Activity(planned) = &batch.events()[0].object else {
                panic!("the plan is recorded before the item frames");
            };
            let Some(ActivityRuntime::Map(runtime)) = &planned.status.runtime else {
                panic!("the plan is the state's runtime");
            };
            assert_eq!(
                runtime
                    .plan
                    .as_ref()
                    .expect("the recorded Map runtime has a plan")
                    .tolerated_failures,
                expected,
                "count={count:?} percentage={percentage:?}"
            );
        }
    }

    /// A threshold expression that cannot be evaluated, or evaluates outside its field's domain, fails the
    /// Map before any item frame exists.
    #[tokio::test]
    async fn a_map_with_an_invalid_tolerated_failure_threshold_fails_before_opening_frames() {
        let cases = [
            (
                "\"ToleratedFailureCount\":\"{% $missingFunction() %}\",",
                "ToleratedFailureCount",
                "$missingFunction",
            ),
            (
                "\"ToleratedFailureCount\":\"{% 'many' %}\",",
                "ToleratedFailureCount",
                "not a non-negative integer",
            ),
            (
                "\"ToleratedFailureCount\":\"{% -1 %}\",",
                "ToleratedFailureCount",
                "not a non-negative integer",
            ),
            (
                "\"ToleratedFailurePercentage\":\"{% $missingFunction() %}\",",
                "ToleratedFailurePercentage",
                "$missingFunction",
            ),
            (
                "\"ToleratedFailurePercentage\":\"{% 101 %}\",",
                "ToleratedFailurePercentage",
                "not a number between 0 and 100",
            ),
            (
                "\"ToleratedFailurePercentage\":\"{% 'half' %}\",",
                "ToleratedFailurePercentage",
                "not a number between 0 and 100",
            ),
        ];
        for (threshold, field, expected) in cases {
            let definition = format!(
                r#"{{"StartAt":"Each","States":{{
                    "Each":{{"Type":"Map",
                        "Items":["a","b"],
                        {threshold}
                        "ItemProcessor":{{"StartAt":"Work","States":{{"Work":{{"Type":"Pass","End":true}}}}}},
                        "End":true}}
                }}}}"#
            );
            let version = version("orders", &definition);
            let (run, frame, activity) = started(&version, json!({}), "Each");
            let deps = seeded(&version, &run, &frame, &activity).await;

            let batch = start_map_attempt(&deps, &activity.meta.key()).await;

            let events = batch.events();
            assert_eq!(events.len(), 1, "a failed plan opens no frames");
            let Object::Activity(activity) = &events[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_completing(activity);
            assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains(field) && cause.contains(expected),
                "the cause names the field and the problem: {cause}"
            );
        }
    }

    /// A failed item within the tolerated count leaves the Map running, refills its bounded slot, and the
    /// final result drops failed items while keeping the successful ones in index order.
    #[tokio::test]
    async fn a_map_tolerates_failures_up_to_its_threshold_and_refills() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b","c"],
                "MaxConcurrency":1,
                "ToleratedFailureCount":1,
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded before the item frames");
        };
        let planned = planned.clone();
        assert_eq!(
            planned
                .status
                .runtime
                .as_ref()
                .map(|runtime| match runtime {
                    ActivityRuntime::Map(map) =>
                        map.plan
                            .as_ref()
                            .expect("the planned Map has a plan")
                            .tolerated_failures,
                    runtime => panic!("the planned Map has a Map runtime: {runtime:?}"),
                }),
            Some(1)
        );

        let first = item(
            &run,
            &planned,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("a was rejected".to_string()),
            }),
        );
        let deps = seeded_with_fibers(&version, &run, &frame, &planned, vec![first.clone()]).await;
        let batch = stage(&reconcile(planned.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 2, "progress and the next item frame");
        let Object::Activity(advanced) = &events[0].object else {
            panic!("the progress is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &advanced.status.runtime else {
            panic!("the plan survives a tolerated failure");
        };
        assert_eq!(
            runtime.progress,
            MapActivityProgress {
                attempt: 1,
                started: 2,
                succeeded: 0,
                failed: 1
            }
        );
        let Object::Fiber(second) = &events[1].object else {
            panic!("the entry carries the next item frame");
        };
        assert_eq!(second.spec.index, Some(1));
        let advanced = advanced.clone();

        let second_settled = item(&run, &advanced, 1, succeeded(json!("B")));
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &advanced,
            vec![first.clone(), second_settled.clone()],
        )
        .await;
        let batch = stage(&reconcile(advanced.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 2, "progress and the last item frame");
        let Object::Fiber(third) = &events[1].object else {
            panic!("the entry carries the last item frame");
        };
        assert_eq!(third.spec.index, Some(2));

        let third_settled = item(&run, &advanced, 2, succeeded(json!("C")));
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &advanced,
            vec![first.clone(), second_settled.clone(), third_settled],
        )
        .await;
        let batch = stage(&reconcile(advanced.meta.key()), &deps).await;

        let Object::Activity(done) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(done).0, &json!(["B", "C"]));
    }

    /// Once failures exceed the tolerated count, no pending item is launched and the Map enters
    /// `Completing` with the first failure's verdict.
    #[tokio::test]
    async fn a_map_fails_once_failures_exceed_its_tolerated_threshold() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b","c"],
                "ToleratedFailureCount":1,
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let planned = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(activity) = &planned.events()[0].object else {
            panic!("the plan is recorded before the item frames");
        };
        let activity = activity.clone();
        let first = item(
            &run,
            &activity,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("ErrorA".to_string()),
                cause: Some("a failed".to_string()),
            }),
        );
        let second = item(
            &run,
            &activity,
            1,
            ExecutionState::Completed(Completion::Failed {
                error: Some("ErrorB".to_string()),
                cause: Some("b failed".to_string()),
            }),
        );
        let third = item(&run, &activity, 2, succeeded(json!("c")));
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &activity,
            vec![third, second, first],
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the failure is one entry");
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let (error, cause) = failing_completing(completing);
        assert_eq!(error.as_deref(), Some("ErrorA"));
        assert_eq!(cause.as_deref(), Some("a failed"));
    }

    /// A completing Activity marks at most one bounded batch of open children per look, then completes once
    /// every child is terminal, preserving its output, continuation and assignment.
    #[tokio::test]
    async fn a_completing_activity_stops_its_children_in_bounded_batches_then_completes() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        let assigned: Map<String, Value> = Map::from_iter([("memo".to_string(), json!("kept"))]);
        activity.status = ActivityStatus {
            state: ActivityState::Completing {
                output: json!({"kept": true}),
                continuation: Continuation::End(Ending::Fail {
                    error: Some("Boom".to_string()),
                    cause: Some("items failed".to_string()),
                }),
                assigned: Some(assigned.clone()),
            },
            runtime: None,
        };
        let mut children: Vec<Fiber> = (0..101)
            .map(|index| item(&run, &activity, index, ExecutionState::Running))
            .collect();
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children.clone()).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 100, "one look marks a bounded batch");
        for event in events {
            let Object::Fiber(marked) = &event.object else {
                panic!("the entry carries a Fiber");
            };
            let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
                panic!("the child is terminated: {:?}", marked.spec.stop);
            };
            assert_eq!(termination.code, TerminationCode::Cleanup);
            assert!(termination.reason.contains("Boom"), "{termination:?}");
            assert!(
                termination.reason.contains("items failed"),
                "{termination:?}"
            );
            let index = marked.spec.index.expect("a child carries its index") as usize;
            children[index].spec.stop = marked.spec.stop.clone();
        }

        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children.clone()).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the next look marks the rest");
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the last Fiber");
        };
        assert_eq!(marked.spec.index, Some(100));
        children[100].spec.stop = marked.spec.stop.clone();

        for child in &mut children {
            child.status.state = ExecutionState::Terminated {
                termination: Termination::cleanup("the map failed"),
            };
        }
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "completion is one entry");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(done.status.runtime, None);
        let (output, continuation, assigned_done) = completed(done);
        assert_eq!(*output, json!({"kept": true}));
        assert_eq!(
            *continuation,
            Continuation::End(Ending::Fail {
                error: Some("Boom".to_string()),
                cause: Some("items failed".to_string()),
            })
        );
        assert_eq!(*assigned_done, Some(assigned));
    }

    /// A stop recorded while an Activity is completing wins over the failure cleanup: the Activity enters
    /// its stopping state instead of marking any children.
    #[tokio::test]
    async fn a_stop_overrides_a_completing_activity() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.status.state = ActivityState::Completing {
            output: Value::Null,
            continuation: Continuation::End(Ending::Fail {
                error: Some("Boom".to_string()),
                cause: Some("items failed".to_string()),
            }),
            assigned: None,
        };
        activity.spec.stop = Some(StopCause::Cancel);
        let child = item(&run, &activity, 0, ExecutionState::Running);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![child]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the stopping state and its child's mark");
        let Object::Activity(cancelling) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
        assert_eq!(cancelling.status.runtime, None);
        let Object::Fiber(child) = &events[1].object else {
            panic!("the entry carries the child Fiber");
        };
        assert_eq!(child.spec.stop, Some(StopCause::Cancel));
    }

    /// A retry reruns the whole Map after its backoff: only frames of the new attempt count toward its
    /// result, while the previous attempt's terminal frames are marked for deletion during preparation.
    #[tokio::test]
    async fn a_map_retry_relaunches_every_item_and_ignores_the_previous_attempt_results() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1,
                    "BackoffRate":2
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded first");
        };
        let planned = planned.clone();
        let old_first = item(&run, &planned, 0, succeeded(json!("old-0")));
        let old_second = item(
            &run,
            &planned,
            1,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("old attempt failed".to_string()),
            }),
        );

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &planned,
            vec![old_first.clone(), old_second.clone()],
            100,
        )
        .await;
        let batch = stage(&reconcile(planned.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Map(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.failed, 1);
        let waiting = waiting.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![old_first.clone(), old_second.clone()],
            104,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "preparing the attempt marks both settled frames and starts it"
        );
        let mut marked_old = Vec::with_capacity(2);
        for (event, index) in events[..2].iter().zip([0u64, 1]) {
            let Object::Fiber(marked) = &event.object else {
                panic!("the entry carries an old item frame");
            };
            assert_eq!(marked.spec.index, Some(index));
            assert!(
                marked.meta.deletion_timestamp.is_some(),
                "a settled frame of the earlier attempt is marked for deletion"
            );
            marked_old.push(marked.clone());
        }
        let Object::Activity(ready) = &events[2].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &ready.status.runtime else {
            panic!("the next attempt keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, marked_old.clone(), 105).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the next attempt and both fresh item frames"
        );
        let Object::Activity(retrying) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(retrying.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Map(runtime)) = &retrying.status.runtime else {
            panic!("the next attempt keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, None);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.progress.started, 2);
        assert_eq!(runtime.progress.succeeded, 0);
        assert_eq!(runtime.progress.failed, 0);
        for (index, event) in events[1..].iter().enumerate() {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a fresh item frame");
            };
            assert_eq!(child.spec.attempt, 2);
            assert_eq!(child.spec.index, Some(index as u64));
        }
        let retrying = retrying.clone();

        let mut new_first = item(&run, &retrying, 0, succeeded(json!("new-0")));
        new_first.spec.attempt = 2;
        let mut new_second = item(&run, &retrying, 1, succeeded(json!("new-1")));
        new_second.spec.attempt = 2;
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &retrying,
            vec![old_first, old_second, new_first, new_second],
        )
        .await;
        let batch = stage(&reconcile(retrying.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the successful attempt completes the Map");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(done).0, &json!(["new-0", "new-1"]));
        assert_eq!(done.status.runtime, None);
    }

    /// While preparing a retry, unfinished old item frames are marked for cleanup without overwriting a
    /// stop they already carry, and the next attempt waits until all of them are terminal.
    #[tokio::test]
    async fn a_map_retry_cleans_up_old_attempt_frames_before_relaunching() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b","c"],
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded first");
        };
        let planned = planned.clone();
        let failed = item(
            &run,
            &planned,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("a failed".to_string()),
            }),
        );
        let running = item(&run, &planned, 1, ExecutionState::Running);

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &planned,
            vec![failed.clone(), running.clone()],
            100,
        )
        .await;
        let batch = stage(&reconcile(planned.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Map(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let waiting = waiting.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![failed.clone(), running.clone()],
            100,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "preparing the next attempt marks the settled and the running sibling"
        );
        let Object::Fiber(marked_failed) = &events[0].object else {
            panic!("the settled sibling comes first");
        };
        assert_eq!(marked_failed.spec.index, Some(0));
        assert!(marked_failed.meta.deletion_timestamp.is_some());
        let marked_failed = marked_failed.clone();
        let Object::Fiber(marked) = &events[1].object else {
            panic!("the entry carries the running sibling");
        };
        let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
            panic!("the sibling is terminated: {:?}", marked.spec.stop);
        };
        assert_eq!(termination.code, TerminationCode::Cleanup);
        assert_eq!(marked.spec.index, Some(1));
        let marked = marked.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![marked_failed.clone(), marked.clone()],
            105,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        assert!(
            batch.events().is_empty(),
            "the next attempt waits for the marked sibling to become terminal"
        );

        let mut settled = marked.clone();
        settled.status.state = ExecutionState::Terminated {
            termination: Termination::cleanup("the map attempt failed"),
        };
        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![marked_failed, settled.clone()],
            105,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the settled sibling is marked before the next attempt starts"
        );
        let Object::Fiber(marked_settled) = &events[0].object else {
            panic!("the settled sibling comes first");
        };
        assert_eq!(marked_settled.spec.index, Some(1));
        assert!(marked_settled.meta.deletion_timestamp.is_some());
        let Object::Activity(ready) = &events[1].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &ready.status.runtime else {
            panic!("the next attempt keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, Vec::new(), 105).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            4,
            "the next attempt and all three fresh item frames"
        );
        let Object::Activity(retrying) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &retrying.status.runtime else {
            panic!("the next attempt keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.progress.started, 3);
        for event in &events[1..] {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a fresh item frame");
            };
            assert_eq!(child.spec.attempt, 2);
        }
    }

    /// A Map Retry wait writes nothing while its backoff is pending and registers the wakeup with the timer,
    /// so the next attempt is looked at once the deadline arrives.
    #[tokio::test]
    async fn a_map_retry_wait_registers_its_backoff_wakeup_without_writing() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a"],
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(mut planned) = batch.events()[0].object.clone() else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &mut planned.status.runtime else {
            panic!("the plan is the Map runtime");
        };
        runtime.retrier_attempts = vec![1];
        runtime.attempt = 2;
        runtime.progress.attempt = 2;
        runtime.next_attempt_at = Some(105);
        let child = item(
            &run,
            &planned,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("a failed".to_string()),
            }),
        );
        let (mut deps, clock) =
            seeded_with_fibers_at(&version, &run, &frame, &planned, vec![child], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let (stop, stopping) = watch::channel(false);
        let timer = Arc::clone(&deps.timer);
        let running = tokio::spawn(timer.run(stopping));

        let (batch, side_effects) = stage_with_effects(&reconcile(planned.meta.key()), &deps).await;
        assert!(batch.events().is_empty(), "a waiting retry writes nothing");
        side_effects.flush();

        clock.set(105);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::InternalWakeActivity { activity } if activity == planned.meta.key()),
            "the due wake names the retrying activity"
        );

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }

    /// A catcher receives the failure as `$states.errorOutput`, replaces the state's data boundary with the
    /// catcher's Output and Assign, and routes to the catcher's `Next` once cleanup settles.
    #[tokio::test]
    async fn a_map_catch_uses_error_output_and_routes_to_its_next_state() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Catch":[{
                    "ErrorEquals":["Boom"],
                    "Next":"Recovered",
                    "Output":{
                        "error":"{% $states.errorOutput.Error %}",
                        "cause":"{% $states.errorOutput.Cause %}",
                        "order":"{% $states.input.order %}"
                    },
                    "Assign":{"caught":"{% $states.errorOutput.Error %}"}
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"order":"O-1"}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(planned) = &batch.events()[0].object else {
            panic!("the plan is recorded first");
        };
        let planned = planned.clone();
        let failed = item(
            &run,
            &planned,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("rejected".to_string()),
            }),
        );
        let succeeded = item(&run, &planned, 1, succeeded(json!("b")));
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &planned,
            vec![failed.clone(), succeeded.clone()],
        )
        .await;
        let batch = stage(&reconcile(planned.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "entering Completing for the catcher is one entry"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(
            *output,
            json!({"error":"Boom","cause":"rejected","order":"O-1"})
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(
            *assigned,
            Some(Map::from_iter([("caught".to_string(), json!("Boom"))]))
        );
        let completing = completing.clone();

        let deps =
            seeded_with_fibers(&version, &run, &frame, &completing, vec![failed, succeeded]).await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the caught state completes");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            completed(done).0,
            &json!({"error":"Boom","cause":"rejected","order":"O-1"})
        );
        assert_eq!(
            completed(done).1,
            &Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(
            completed(done).2,
            &Some(Map::from_iter([("caught".to_string(), json!("Boom"))]))
        );
    }

    /// A matching retrier that has used all its attempts does not fall through to a later retrier; the
    /// failure goes to the first matching catcher, whose absent Output defaults to the error object.
    #[tokio::test]
    async fn an_exhausted_map_retrier_does_not_fall_through_to_a_later_retrier() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a"],
                "Retry":[
                    {"ErrorEquals":["Boom"],"MaxAttempts":1},
                    {"ErrorEquals":["States.ALL"],"MaxAttempts":3}
                ],
                "Catch":[{"ErrorEquals":["States.ALL"],"Next":"Recovered"}],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let Object::Activity(mut planned) = batch.events()[0].object.clone() else {
            panic!("the plan is recorded first");
        };
        let Some(ActivityRuntime::Map(runtime)) = &mut planned.status.runtime else {
            panic!("the plan is the Map runtime");
        };
        runtime.retrier_attempts = vec![1, 0];
        let failed = item(
            &run,
            &planned,
            0,
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("bad".to_string()),
            }),
        );
        let deps = seeded_with_fibers(&version, &run, &frame, &planned, vec![failed]).await;

        let batch = stage(&reconcile(planned.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the exhausted retrier goes straight to the catcher"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(*output, json!({"Error":"Boom","Cause":"bad"}));
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A Map whose plan query fails retries without a plan, advances its attempt when each retry is
    /// scheduled, and hands the exhausted failure to its catcher.
    #[tokio::test]
    async fn a_map_plan_failure_retries_without_a_plan_and_then_reaches_its_catcher() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":"{% $missingFunction() %}",
                "Retry":[{
                    "ErrorEquals":["States.QueryEvaluationError"],
                    "IntervalSeconds":5,
                    "MaxAttempts":2,
                    "BackoffRate":2
                }],
                "Catch":[{"ErrorEquals":["States.QueryEvaluationError"],"Next":"Recovered"}],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "scheduling a plan retry is one Activity write"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Map(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.plan, None);
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
        assert_eq!(runtime.progress.started, 0);
        let waiting = waiting.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &waiting, Vec::new(), 105).await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the next attempt records itself as started"
        );
        let Object::Activity(ready) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &ready.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.plan, None);
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, Vec::new(), 105).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the next failed plan schedules another retry"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.plan, None);
        assert_eq!(runtime.attempt, 3);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![2]);
        assert_eq!(runtime.next_attempt_at, Some(115));
        let waiting = waiting.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &waiting, Vec::new(), 115).await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the last attempt records itself as started"
        );
        let Object::Activity(ready) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &ready.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 3);
        assert_eq!(runtime.progress.attempt, 3);
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, Vec::new(), 115).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the exhausted plan retry enters Completing for the catcher"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(output["Error"], json!("States.QueryEvaluationError"));
        let cause = output["Cause"]
            .as_str()
            .expect("the caught error explains itself");
        assert!(
            cause.contains("$missingFunction"),
            "the cause keeps the plan failure: {cause}"
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A retried Map attempt whose plan was never produced evaluates the plan again before opening frames,
    /// preserves retry history, and launches the new attempt's item frames.
    #[tokio::test]
    async fn a_map_retry_rebuilds_a_missing_plan_when_the_next_attempt_starts() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":["a","b"],
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: None,
            progress: MapActivityProgress {
                attempt: 1,
                started: 0,
                succeeded: 0,
                failed: 0,
            },
            attempt: 2,
            retrier_attempts: vec![1],
            next_attempt_at: Some(100),
        }));
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the next attempt records itself as started"
        );
        let Object::Activity(ready) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &ready.status.runtime else {
            panic!("the next attempt keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.plan, None);
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, Vec::new(), 100).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 3, "the rebuilt plan and one frame per item");
        let Object::Activity(retrying) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Map(runtime)) = &retrying.status.runtime else {
            panic!("the next attempt keeps its Map runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, None);
        let plan = runtime
            .plan
            .as_ref()
            .expect("the retried plan was evaluated");
        assert_eq!(plan.selected_items, vec![json!("a"), json!("b")]);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.progress.started, 2);
        for (index, event) in events[1..].iter().enumerate() {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a fresh item frame");
            };
            assert_eq!(child.spec.index, Some(index as u64));
            assert_eq!(child.spec.attempt, 2);
        }
    }

    /// An empty Map whose Output cannot be evaluated retries with its empty plan rather than failing with
    /// nowhere to record the retry.
    #[tokio::test]
    async fn an_empty_map_output_failure_retries_with_its_plan() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":[],
                "Output":"{% $missingFunction() %}",
                "Retry":[{
                    "ErrorEquals":["States.QueryEvaluationError"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = start_map_attempt(&deps, &activity.meta.key()).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "scheduling the retry is one Activity write"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Map(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Map runtime");
        };
        let plan = runtime
            .plan
            .as_ref()
            .expect("the empty plan is kept for the retry");
        assert!(plan.selected_items.is_empty());
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
    }

    /// A Parallel records its runtime on the first look and starts attempt 1 on the second before opening
    /// any branch frame on the third, so each step resumes from the durable cursor after a crash.
    #[tokio::test]
    async fn a_parallel_initializes_its_runtime_before_opening_branches() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Fan");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let initialized_batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = initialized_batch.events();
        assert_eq!(events.len(), 1, "initializing the runtime is one entry");
        let Object::Activity(initialized) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &initialized.status.runtime else {
            panic!("the Activity holds its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 1);
        assert_eq!(runtime.progress.attempt, 0);
        assert!(runtime.retrier_attempts.is_empty());
        assert_eq!(runtime.next_attempt_at, None);
        crate::testing::apply_events(&deps.storage(), initialized_batch.events()).await;

        let started_batch = stage(&reconcile(initialized.meta.key()), &deps).await;
        let events = started_batch.events();
        assert_eq!(events.len(), 1, "starting the attempt is one entry");
        let Object::Activity(started) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &started.status.runtime else {
            panic!("the Activity holds its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 1);
        assert_eq!(runtime.progress.attempt, 1);
    }

    /// A Parallel opens one frame per branch on the look after its attempt starts, each owned by the step
    /// and carrying its branch index, attempt and input — not the run's input, which earlier states may
    /// have transformed.
    #[tokio::test]
    async fn a_parallel_opens_one_frame_per_branch() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({"order": "run"}), "Fan");
        activity.spec.input = json!({"order": "state"});
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = start_parallel_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the attempt runtime and one frame per branch"
        );
        let Object::Activity(launched) = &events[0].object else {
            panic!("the runtime is recorded first");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &launched.status.runtime else {
            panic!("the Activity holds its Parallel runtime");
        };
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.started, 2);
        for (index, event) in events[1..].iter().enumerate() {
            assert_eq!(event.kind, ChangeKind::Created);
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a branch frame");
            };
            assert_eq!(child.spec.index, Some(index as u64));
            assert_eq!(child.spec.attempt, 1);
            assert_eq!(
                child.spec.input,
                json!({"order": "state"}),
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

        let batch = start_parallel_attempt(&deps, &activity.meta.key()).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the attempt runtime and one frame per branch"
        );
        for event in &events[1..] {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a branch frame");
            };
            assert_eq!(child.spec.input, json!({"order": "a-arg"}));
        }
    }

    /// An `Arguments` that cannot be evaluated enters `Completing` as ASL's query evaluation error before
    /// any branch frame is opened.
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

        let batch = start_parallel_attempt(&deps, &activity.meta.key()).await;

        assert_eq!(batch.events().len(), 1, "a failed step opens nothing");
        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.runtime, None);
        let (error, cause) = failing_completing(activity);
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
        let (run, frame, mut activity) = started(&version, json!({"order": "a"}), "Fan");
        parallel_attempt_started(&mut activity);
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
        let (run, frame, mut activity) = started(&version, json!({"order": "a"}), "Fan");
        parallel_attempt_started(&mut activity);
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

    /// A Parallel's `Output` reads the branch results, in index order, as `$states.result`.
    #[tokio::test]
    async fn a_parallel_output_reads_the_branch_results_as_states_result() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Output":{"items":"{% $states.result %}"},
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","Output":"a","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","Output":"b","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let input = json!({});
        let second = branch(&run, &activity, 1, input.clone(), succeeded(json!("B")));
        let first = branch(&run, &activity, 0, input, succeeded(json!("A")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![second, first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"items": ["A", "B"]}));
        assert_eq!(completed(activity).2, &None);
    }

    /// A Parallel's `Assign` reads the original branch results as `$states.result`, independent of
    /// `Output`.
    #[tokio::test]
    async fn a_parallel_assign_reads_the_branch_results_before_output() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Output":{"wrapped":"{% $states.result %}"},
                "Assign":{"seen":"{% $states.result %}"},
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","Output":"a","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","Output":"b","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let input = json!({});
        let second = branch(&run, &activity, 1, input.clone(), succeeded(json!("B")));
        let first = branch(&run, &activity, 0, input, succeeded(json!("A")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![second, first]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"wrapped": ["A", "B"]}));
        let assigned = completed(activity).2.as_ref().expect("the Assign recorded");
        assert_eq!(assigned.get("seen"), Some(&json!(["A", "B"])));
    }

    /// A branch's failure fails the state with that branch's verdict: the first look enters `Completing`,
    /// the next marks the running sibling for cleanup, and the step ends once every branch is terminal.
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
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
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
        let third = branch(&run, &activity, 2, input, ExecutionState::Running);
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &activity,
            vec![first.clone(), second.clone(), third.clone()],
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering Completing is one entry");
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let (error, cause) = failing_completing(completing);
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("b was rejected"));
        let completing = completing.clone();

        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &completing,
            vec![first.clone(), second.clone(), third],
        )
        .await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the running sibling is marked to terminate"
        );
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the sibling Fiber");
        };
        let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
            panic!("the sibling is terminated: {:?}", marked.spec.stop);
        };
        assert_eq!(termination.code, TerminationCode::Cleanup);
        assert!(termination.reason.contains("Boom"), "{termination:?}");
        assert!(
            termination.reason.contains("b was rejected"),
            "{termination:?}"
        );
        let mut marked = marked.clone();

        marked.status.state = ExecutionState::Terminated {
            termination: Termination::cleanup("the parallel failed"),
        };
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &completing,
            vec![first, second, marked],
        )
        .await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "completion is one entry");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(done.status.runtime, None);
        let (error, cause) = failing_end(done);
        assert_eq!(error.as_deref(), Some("Boom"));
        assert_eq!(cause.as_deref(), Some("b was rejected"));
    }

    /// A branch frame terminated without the parallel being stopped feeds the failed-attempt path as a
    /// runtime error instead of stalling or inventing a successful result.
    #[tokio::test]
    async fn a_terminated_branch_fails_the_parallel_with_a_runtime_error() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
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

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering Completing is one entry");
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let (error, cause) = failing_completing(completing);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(cause.contains("was terminated"), "{cause}");
    }

    /// A branch frame cancelled without the parallel being stopped fails the attempt the same way.
    #[tokio::test]
    async fn a_cancelled_branch_fails_the_parallel_with_a_runtime_error() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let input = json!({});
        let first = branch(&run, &activity, 0, input.clone(), ExecutionState::Cancelled);
        let second = branch(&run, &activity, 1, input, succeeded(json!("b")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering Completing is one entry");
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let (error, cause) = failing_completing(completing);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(cause.contains("was cancelled"), "{cause}");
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

    /// A retry reruns the whole Parallel after its backoff: only frames of the new attempt count toward
    /// its result, while the previous attempt's terminal frames are marked for deletion during preparation.
    #[tokio::test]
    async fn a_parallel_retry_relaunches_every_branch_and_ignores_the_previous_attempt_results() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1,
                    "BackoffRate":2
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let old_first = branch(&run, &activity, 0, json!({}), succeeded(json!("old-0")));
        let old_second = branch(
            &run,
            &activity,
            1,
            json!({}),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("old attempt failed".to_string()),
            }),
        );
        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &activity,
            vec![old_first.clone(), old_second.clone()],
            100,
        )
        .await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Parallel(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.failed, 1);
        let waiting = waiting.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![old_first.clone(), old_second.clone()],
            104,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "preparing the attempt marks both settled frames and starts it"
        );
        let mut marked_old = Vec::with_capacity(2);
        for (event, index) in events[..2].iter().zip([0u64, 1]) {
            let Object::Fiber(marked) = &event.object else {
                panic!("the entry carries an old branch frame");
            };
            assert_eq!(marked.spec.index, Some(index));
            assert!(
                marked.meta.deletion_timestamp.is_some(),
                "a settled frame of the earlier attempt is marked for deletion"
            );
            marked_old.push(marked.clone());
        }
        let Object::Activity(ready) = &events[2].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &ready.status.runtime else {
            panic!("the next attempt keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, marked_old.clone(), 105).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the next attempt and both fresh branch frames"
        );
        let Object::Activity(retrying) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(retrying.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Parallel(runtime)) = &retrying.status.runtime else {
            panic!("the next attempt keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, None);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.progress.started, 2);
        assert_eq!(runtime.progress.succeeded, 0);
        assert_eq!(runtime.progress.failed, 0);
        for (index, event) in events[1..].iter().enumerate() {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a fresh branch frame");
            };
            assert_eq!(child.spec.attempt, 2);
            assert_eq!(child.spec.index, Some(index as u64));
        }
        let retrying = retrying.clone();

        let mut new_first = branch(&run, &retrying, 0, json!({}), succeeded(json!("new-0")));
        new_first.spec.attempt = 2;
        let mut new_second = branch(&run, &retrying, 1, json!({}), succeeded(json!("new-1")));
        new_second.spec.attempt = 2;
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &retrying,
            vec![old_first, old_second, new_first, new_second],
        )
        .await;
        let batch = stage(&reconcile(retrying.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the successful attempt completes the Parallel"
        );
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completed(done).0, &json!(["new-0", "new-1"]));
        assert_eq!(done.status.runtime, None);
    }

    /// While preparing a retry, unfinished old branch frames are marked for cleanup without overwriting
    /// a stop they already carry, and the next attempt waits until all of them are terminal.
    #[tokio::test]
    async fn a_parallel_retry_cleans_up_old_attempt_frames_before_relaunching() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}},
                    {"StartAt":"C","States":{"C":{"Type":"Pass","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let failed = branch(
            &run,
            &activity,
            0,
            json!({}),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("a failed".to_string()),
            }),
        );
        let running = branch(&run, &activity, 1, json!({}), ExecutionState::Running);
        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &activity,
            vec![failed.clone(), running.clone()],
            100,
        )
        .await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Parallel(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let waiting = waiting.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![failed.clone(), running.clone()],
            100,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "preparing the next attempt marks the settled and the running sibling"
        );
        let Object::Fiber(marked_failed) = &events[0].object else {
            panic!("the settled sibling comes first");
        };
        assert_eq!(marked_failed.spec.index, Some(0));
        assert!(marked_failed.meta.deletion_timestamp.is_some());
        let marked_failed = marked_failed.clone();
        let Object::Fiber(marked) = &events[1].object else {
            panic!("the entry carries the running sibling");
        };
        let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
            panic!("the sibling is terminated: {:?}", marked.spec.stop);
        };
        assert_eq!(termination.code, TerminationCode::Cleanup);
        assert_eq!(marked.spec.index, Some(1));
        assert!(termination.reason.contains("Parallel"), "{termination:?}");
        let marked = marked.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![marked_failed.clone(), marked.clone()],
            105,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        assert!(
            batch.events().is_empty(),
            "the next attempt waits for the marked sibling to become terminal"
        );

        let mut settled = marked.clone();
        settled.status.state = ExecutionState::Terminated {
            termination: Termination::cleanup("the parallel attempt failed"),
        };
        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![marked_failed.clone(), settled.clone()],
            105,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the settled sibling is marked before the next attempt starts"
        );
        let Object::Fiber(marked_settled) = &events[0].object else {
            panic!("the settled sibling comes first");
        };
        assert_eq!(marked_settled.spec.index, Some(1));
        assert!(marked_settled.meta.deletion_timestamp.is_some());
        let Object::Activity(ready) = &events[1].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &ready.status.runtime else {
            panic!("the next attempt keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        let ready = ready.clone();

        let (deps, _clock) = seeded_with_fibers_at(
            &version,
            &run,
            &frame,
            &ready,
            vec![marked_failed, settled],
            105,
        )
        .await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            4,
            "the next attempt and all three fresh branch frames"
        );
        let Object::Activity(retrying) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &retrying.status.runtime else {
            panic!("the next attempt keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.progress.started, 3);
        for event in &events[1..] {
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a fresh branch frame");
            };
            assert_eq!(child.spec.attempt, 2);
        }
    }

    /// Preparing an attempt stops earlier branch frames and marks settled ones for deletion in bounded
    /// batches, so a large fan-out never writes an unbounded batch on one look and the marks resume on the
    /// next.
    #[tokio::test]
    async fn a_parallel_retry_cleans_up_old_attempt_frames_in_bounded_batches() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        activity.status.runtime = Some(ActivityRuntime::Parallel(ParallelActivityRuntime {
            progress: ParallelActivityProgress {
                attempt: 1,
                started: 101,
                succeeded: 0,
                failed: 1,
            },
            attempt: 2,
            retrier_attempts: vec![1],
            next_attempt_at: None,
        }));
        let mut children: Vec<Fiber> = (0..101)
            .map(|index| branch(&run, &activity, index, json!({}), ExecutionState::Running))
            .collect();
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children.clone()).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 100, "one look marks a bounded batch");
        for event in events {
            let Object::Fiber(marked) = &event.object else {
                panic!("the entry carries a Fiber");
            };
            let Some(StopCause::Terminate(termination)) = &marked.spec.stop else {
                panic!("the child is terminated: {:?}", marked.spec.stop);
            };
            assert_eq!(termination.code, TerminationCode::Cleanup);
            let index = marked.spec.index.expect("a child carries its index") as usize;
            children[index].spec.stop = marked.spec.stop.clone();
        }

        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children.clone()).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the next look marks the rest");
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the last Fiber");
        };
        assert_eq!(marked.spec.index, Some(100));
        children[100].spec.stop = marked.spec.stop.clone();

        for child in &mut children {
            child.status.state = ExecutionState::Terminated {
                termination: Termination::cleanup("the parallel attempt failed"),
            };
        }
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children.clone()).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            100,
            "one look marks a bounded batch of settled frames for deletion"
        );
        for event in events {
            let Object::Fiber(marked) = &event.object else {
                panic!("the entry carries a Fiber");
            };
            assert!(marked.meta.deletion_timestamp.is_some());
            let index = marked.spec.index.expect("a child carries its index") as usize;
            children[index].meta.deletion_timestamp = marked.meta.deletion_timestamp;
        }

        let deps = seeded_with_fibers(&version, &run, &frame, &activity, children.clone()).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the next look marks the last settled frame and starts the attempt"
        );
        let Object::Fiber(marked) = &events[0].object else {
            panic!("the entry carries the last Fiber");
        };
        assert_eq!(marked.spec.index, Some(100));
        assert!(marked.meta.deletion_timestamp.is_some());
        let Object::Activity(ready) = &events[1].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &ready.status.runtime else {
            panic!("the next attempt keeps its Parallel runtime");
        };
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.progress.started, 0);
    }

    /// A Parallel Retry wait writes nothing while its backoff is pending and registers the wakeup with
    /// the timer, so the next attempt is looked at once the deadline arrives.
    #[tokio::test]
    async fn a_parallel_retry_wait_registers_its_backoff_wakeup_without_writing() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        activity.status.runtime = Some(ActivityRuntime::Parallel(ParallelActivityRuntime {
            progress: ParallelActivityProgress {
                attempt: 2,
                started: 1,
                succeeded: 0,
                failed: 1,
            },
            attempt: 2,
            retrier_attempts: vec![1],
            next_attempt_at: Some(105),
        }));
        let mut child = branch(
            &run,
            &activity,
            0,
            json!({}),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("a failed".to_string()),
            }),
        );
        child.spec.attempt = 2;
        let (mut deps, clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, vec![child], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let (stop, stopping) = watch::channel(false);
        let timer = Arc::clone(&deps.timer);
        let running = tokio::spawn(timer.run(stopping));

        let activity_key = activity.meta.key();
        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity_key.clone()), &deps).await;
        assert!(batch.events().is_empty(), "a waiting retry writes nothing");
        side_effects.flush();

        clock.set(105);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::InternalWakeActivity { activity } if activity == activity_key),
            "the due wake names the retrying activity"
        );

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }

    /// A branch frame terminated outside the Parallel's own stop retries through the same path as an
    /// ordinary failure when a retrier matches.
    #[tokio::test]
    async fn a_terminated_branch_retries_the_parallel_when_a_retrier_matches() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Retry":[{
                    "ErrorEquals":["States.ALL"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let first = branch(
            &run,
            &activity,
            0,
            json!({}),
            ExecutionState::Terminated {
                termination: Termination::inconsistent("the branch could not run"),
            },
        );
        let second = branch(&run, &activity, 1, json!({}), succeeded(json!("b")));
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, vec![first, second], 100)
                .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Parallel(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.failed, 1);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
    }

    /// A catcher receives the failure as `$states.errorOutput`, replaces the state's data boundary with
    /// the catcher's Output and Assign, and routes to the catcher's `Next` once cleanup settles.
    #[tokio::test]
    async fn a_parallel_catch_uses_error_output_and_routes_to_its_next_state() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Catch":[{
                    "ErrorEquals":["Boom"],
                    "Next":"Recovered",
                    "Output":{
                        "error":"{% $states.errorOutput.Error %}",
                        "cause":"{% $states.errorOutput.Cause %}",
                        "order":"{% $states.input.order %}"
                    },
                    "Assign":{"caught":"{% $states.errorOutput.Error %}"}
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}}
                ],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({"order":"O-1"}), "Fan");
        parallel_attempt_started(&mut activity);
        let failed = branch(
            &run,
            &activity,
            0,
            json!({"order":"O-1"}),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("rejected".to_string()),
            }),
        );
        let succeeded = branch(
            &run,
            &activity,
            1,
            json!({"order":"O-1"}),
            succeeded(json!("b")),
        );
        let deps = seeded_with_fibers(
            &version,
            &run,
            &frame,
            &activity,
            vec![failed.clone(), succeeded.clone()],
        )
        .await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "entering Completing for the catcher is one entry"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(
            *output,
            json!({"error":"Boom","cause":"rejected","order":"O-1"})
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(
            *assigned,
            Some(Map::from_iter([("caught".to_string(), json!("Boom"))]))
        );
        let completing = completing.clone();

        let deps =
            seeded_with_fibers(&version, &run, &frame, &completing, vec![failed, succeeded]).await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the caught state completes");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            completed(done).0,
            &json!({"error":"Boom","cause":"rejected","order":"O-1"})
        );
        assert_eq!(
            completed(done).1,
            &Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(
            completed(done).2,
            &Some(Map::from_iter([("caught".to_string(), json!("Boom"))]))
        );
    }

    /// A matching retrier that has used all its attempts does not fall through to a later retrier; the
    /// failure goes to the first matching catcher, whose absent Output defaults to the error object.
    #[tokio::test]
    async fn an_exhausted_parallel_retrier_does_not_fall_through_to_a_later_retrier() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Retry":[
                    {"ErrorEquals":["Boom"],"MaxAttempts":1},
                    {"ErrorEquals":["States.ALL"],"MaxAttempts":3}
                ],
                "Catch":[{"ErrorEquals":["States.ALL"],"Next":"Recovered"}],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
                ],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        activity.status.runtime = Some(ActivityRuntime::Parallel(ParallelActivityRuntime {
            progress: ParallelActivityProgress {
                attempt: 1,
                started: 1,
                succeeded: 0,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: vec![1, 0],
            next_attempt_at: None,
        }));
        let failed = branch(
            &run,
            &activity,
            0,
            json!({}),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("bad".to_string()),
            }),
        );
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![failed]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the exhausted retrier goes straight to the catcher"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(*output, json!({"Error":"Boom","Cause":"bad"}));
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A Parallel whose Arguments query fails retries without launching any branch, advances its attempt
    /// when each retry is scheduled, and hands the exhausted failure to its catcher.
    #[tokio::test]
    async fn a_parallel_arguments_failure_retries_and_then_reaches_its_catcher() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Arguments":"{% $missingFunction() %}",
                "Retry":[{
                    "ErrorEquals":["States.QueryEvaluationError"],
                    "IntervalSeconds":5,
                    "MaxAttempts":2,
                    "BackoffRate":2
                }],
                "Catch":[{"ErrorEquals":["States.QueryEvaluationError"],"Next":"Recovered"}],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
                ],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, Vec::new(), 100).await;
        let batch = start_parallel_attempt(&deps, &activity.meta.key()).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "scheduling an Arguments retry is one Activity write"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Parallel(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.started, 0);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let waiting = waiting.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &waiting, Vec::new(), 105).await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the next attempt records itself as started"
        );
        let Object::Activity(ready) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &ready.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, Vec::new(), 105).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the next failed Arguments schedules another retry"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 3);
        assert_eq!(runtime.progress.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![2]);
        assert_eq!(runtime.next_attempt_at, Some(115));
        let waiting = waiting.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &waiting, Vec::new(), 115).await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the last attempt records itself as started"
        );
        let Object::Activity(ready) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Parallel(runtime)) = &ready.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 3);
        assert_eq!(runtime.progress.attempt, 3);
        let ready = ready.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &ready, Vec::new(), 115).await;
        let batch = stage(&reconcile(ready.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the exhausted Arguments retry enters Completing for the catcher"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(output["Error"], json!("States.QueryEvaluationError"));
        let cause = output["Cause"]
            .as_str()
            .expect("the caught error explains itself");
        assert!(
            cause.contains("$missingFunction"),
            "the cause keeps the Arguments failure: {cause}"
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// An Output query failure retries the whole Parallel: the attempt is recorded as failed and the
    /// next attempt must clean up and rerun the branches instead of ending the step.
    #[tokio::test]
    async fn a_parallel_output_failure_retries_the_whole_parallel() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Output":"{% $missingFunction() %}",
                "Retry":[{
                    "ErrorEquals":["States.QueryEvaluationError"],
                    "IntervalSeconds":5,
                    "MaxAttempts":1
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                    {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}}
                ],
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let first = branch(&run, &activity, 0, json!({}), succeeded(json!("a")));
        let second = branch(&run, &activity, 1, json!({}), succeeded(json!("b")));
        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &activity, vec![first, second], 100)
                .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Parallel(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Parallel runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.progress.attempt, 1);
        assert_eq!(runtime.progress.succeeded, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
    }

    /// An Assign query failure goes through the same Catch path, with the catcher replacing the state's
    /// data boundary and routing to its Next.
    #[tokio::test]
    async fn a_parallel_assign_failure_catches_as_query_evaluation_error() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Output":{"ok":true},
                "Assign":{"broken":"{% $missingFunction() %}"},
                "Catch":[{"ErrorEquals":["States.QueryEvaluationError"],"Next":"Recovered"}],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
                ],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let child = branch(&run, &activity, 0, json!({}), succeeded(json!("a")));
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![child]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "entering Completing for the catcher is one entry"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(output["Error"], json!("States.QueryEvaluationError"));
        let cause = output["Cause"]
            .as_str()
            .expect("the caught error explains itself");
        assert!(
            cause.contains("Assign"),
            "the cause names the field: {cause}"
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A catch expression that cannot be evaluated enters `Completing` as ASL's query evaluation error
    /// instead of leaving the failed step running or writing a partial catcher result.
    #[tokio::test]
    async fn a_parallel_catch_output_failure_enters_completing_as_query_evaluation_error() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel",
                "Catch":[{
                    "ErrorEquals":["Boom"],
                    "Next":"Recovered",
                    "Output":"{% $missingFunction() %}"
                }],
                "Branches":[
                    {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
                ],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        parallel_attempt_started(&mut activity);
        let failed = branch(
            &run,
            &activity,
            0,
            json!({}),
            ExecutionState::Completed(Completion::Failed {
                error: Some("Boom".to_string()),
                cause: Some("bad".to_string()),
            }),
        );
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![failed]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "entering Completing is one entry");
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let (error, cause) = failing_completing(completing);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("Output of the Catch"),
            "the cause names the catch expression: {cause}"
        );
    }

    /// A Task state freezes its request into a Job, owned by the step, that a worker can find.
    #[tokio::test]
    async fn a_task_state_hands_its_work_to_a_job() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({"order": "a"}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the job and the task runtime, one batch");
        assert_eq!(events[0].kind, ChangeKind::Created);
        let Object::Job(job) = &events[0].object else {
            panic!("the entry carries the Job");
        };
        assert_eq!(job.status.state, JobState::Pending);
        assert_eq!(job.spec.resource, "take-orders");
        assert_eq!(job.spec.arguments, json!({"order": "a"}));
        assert_eq!(job.spec.attempt, 1);
        assert_eq!(job.status.attempt, 1);
        assert_eq!(job.meta.owner, activity.meta.reference());
        let Object::Activity(stored) = &events[1].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            stored.status.runtime,
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: None,
                attempt: 1,
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            }))
        );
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
        let Object::Job(job) = &events[0].object else {
            panic!("the first entry carries the Job");
        };
        assert_eq!(
            job.spec.heartbeat_seconds, None,
            "without HeartbeatSeconds the claim has no lease"
        );
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[1].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            activity.status.runtime,
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: Some(130),
                attempt: 1,
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            }))
        );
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
            let (error, cause) = failing_completing(activity);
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
        let (error, cause) = failing_completing(activity);
        assert_eq!(error.as_deref(), Some("States.Runtime"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("TimeoutSeconds") && cause.contains("beyond the supported range"),
            "the cause names the field and the range: {cause}"
        );
    }

    /// A Task's HeartbeatSeconds travels to its Job as the claim's lease, while TimeoutSeconds stays the
    /// step's own deadline.
    #[tokio::test]
    async fn a_task_with_a_heartbeat_records_its_lease_on_the_job() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "TimeoutSeconds":30,
            "HeartbeatSeconds":10,
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the job and the step, one batch");
        let Object::Job(job) = &events[0].object else {
            panic!("the first entry carries the Job");
        };
        assert_eq!(job.spec.heartbeat_seconds, Some(10));
        let Object::Activity(activity) = &events[1].object else {
            panic!("the second entry carries the Activity");
        };
        assert_eq!(
            activity.status.runtime,
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: Some(130),
                attempt: 1,
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            }))
        );
    }

    /// A HeartbeatSeconds expression that yields something other than a positive integer in range ends the
    /// step as ASL's query evaluation error.
    #[tokio::test]
    async fn a_task_heartbeat_expression_that_is_not_a_positive_integer_fails_the_step() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "TimeoutSeconds":30,
            "HeartbeatSeconds":"{% $states.input.heartbeat %}",
            "End":true}}}"#;
        for heartbeat in [
            json!(0),
            json!(-1),
            json!(1.5),
            json!("5"),
            json!(100_000_000),
        ] {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"heartbeat": heartbeat}), "Work");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let events = batch.events();
            assert_eq!(events.len(), 1, "the step fails without creating a job");
            let Object::Activity(activity) = &events[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_completing(activity);
            assert_eq!(
                error.as_deref(),
                Some("States.QueryEvaluationError"),
                "{heartbeat}"
            );
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains("HeartbeatSeconds"),
                "the cause names the field: {cause}"
            );
        }
    }

    /// A HeartbeatSeconds expression that is not shorter than TimeoutSeconds ends the step as a runtime
    /// error: the lease could outlast the deadline that is meant to end the work.
    #[tokio::test]
    async fn a_task_heartbeat_not_shorter_than_its_timeout_fails_the_step() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "TimeoutSeconds":30,
            "HeartbeatSeconds":"{% $states.input.heartbeat %}",
            "End":true}}}"#;
        for heartbeat in [json!(30), json!(60)] {
            let version = version("orders", definition);
            let (run, frame, activity) = started(&version, json!({"heartbeat": heartbeat}), "Work");
            let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

            let batch = stage(&reconcile(activity.meta.key()), &deps).await;

            let events = batch.events();
            assert_eq!(events.len(), 1, "the step fails without creating a job");
            let Object::Activity(activity) = &events[0].object else {
                panic!("the entry carries the Activity");
            };
            let (error, cause) = failing_completing(activity);
            assert_eq!(error.as_deref(), Some("States.Runtime"), "{heartbeat}");
            let cause = cause.as_deref().expect("the failure explains itself");
            assert!(
                cause.contains("HeartbeatSeconds") && cause.contains("TimeoutSeconds"),
                "the cause names both limits: {cause}"
            );
        }
    }

    /// A Task whose job is still with a worker writes nothing and hands its deadline to the timer.
    #[tokio::test]
    async fn a_task_waits_for_its_job() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: Some(130),
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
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
        assert_eq!(
            events.len(),
            2,
            "settling the step and marking its consumed job for deletion are two entries"
        );
        let Object::Activity(activity) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"total": 3}));
        assert_eq!(completed(activity).1, &Continuation::End(Ending::Succeed));
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert!(
            marked.meta.deletion_timestamp.is_some(),
            "the job is marked for its own reconciler to remove"
        );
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
        let (error, cause) = failing_completing(activity);
        assert_eq!(error.as_deref(), Some("States.TaskFailed"));
        assert_eq!(cause.as_deref(), Some("the order was rejected"));
    }

    /// A task that ran past its deadline ends as `States.Timeout` and asks the job to stop through its
    /// spec in the same batch: a worker may still be running it.
    #[tokio::test]
    async fn a_task_that_ran_past_its_deadline_times_out() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: Some(100),
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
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
        let (error, cause) = failing_completing(activity);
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
        assert_eq!(
            events.len(),
            2,
            "settling the step and marking its consumed job for deletion are two entries"
        );
        let Object::Activity(activity) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelled);
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
    }

    /// A completing Task whose job is still running marks it to stop and waits for its terminal event.
    #[tokio::test]
    async fn a_completing_task_stops_and_waits_for_its_running_job() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.enter_completing(Value::Null, Continuation::End(Ending::Succeed), None);
        let job = job(&activity, 6, JobState::Pending);
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "asking the job to stop is one entry");
        let Object::Job(stopping) = &events[0].object else {
            panic!("the entry carries the Job");
        };
        assert_eq!(stopping.meta.key(), job.meta.key());
        assert!(matches!(
            stopping.spec.stop,
            Some(StopCause::Terminate(ref termination))
                if termination.code == TerminationCode::Cleanup
        ));
    }

    /// A completing Task settles and marks its terminal job for deletion in one batch once the job has ended.
    #[tokio::test]
    async fn a_completing_task_marks_its_terminal_job_for_deletion_as_it_settles() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.enter_completing(
            json!({"total": 3}),
            Continuation::End(Ending::Succeed),
            None,
        );
        let job = job(&activity, 6, JobState::Cancelled);
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "settling the step and marking its consumed job for deletion are two entries"
        );
        let Object::Activity(activity) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(completed(activity).0, &json!({"total": 3}));
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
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

    /// A failed job's first retry advances the Task's attempt and, once the backoff is due, re-arms the
    /// same job row for the next attempt while re-evaluating its Arguments.
    #[tokio::test]
    async fn a_task_retry_rearms_the_same_job_for_its_next_attempt() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "Arguments":{"order":"{% $states.input.order & \"-attempt\" %}"},
            "Retry":[{
                "ErrorEquals":["States.ALL"],
                "IntervalSeconds":5,
                "MaxAttempts":1,
                "BackoffRate":2
            }],
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({"order":"a"}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let failed_job = job(
            &activity,
            6,
            JobState::Failed {
                error: "States.TaskFailed".to_string(),
                cause: Some("rejected".to_string()),
            },
        );
        let (deps, _clock) = seeded_with_jobs_at(
            &version,
            &run,
            &frame,
            &activity,
            vec![failed_job.clone()],
            100,
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Task(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Task runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let waiting = waiting.clone();

        let (deps, _clock) = seeded_with_jobs_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![failed_job.clone()],
            105,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the re-armed job and the cleared backoff, one batch"
        );
        let Object::Job(rearmed) = &events[0].object else {
            panic!("the first entry carries the Job");
        };
        assert_eq!(rearmed.meta.key(), failed_job.meta.key());
        assert_eq!(rearmed.meta.name, failed_job.meta.name);
        assert_eq!(rearmed.meta.uid, failed_job.meta.uid);
        assert_eq!(rearmed.spec.attempt, 2);
        assert_eq!(rearmed.spec.arguments, json!({"order":"a-attempt"}));
        assert_eq!(rearmed.spec.stop, None);
        assert_eq!(
            rearmed.status,
            JobStatus {
                attempt: 1,
                state: JobState::Failed {
                    error: "States.TaskFailed".to_string(),
                    cause: Some("rejected".to_string()),
                },
            },
            "the old status stays for the job to reset"
        );
        let Object::Activity(ready) = &events[1].object else {
            panic!("the second entry carries the Activity");
        };
        assert_eq!(
            ready.status.runtime,
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: None,
                attempt: 2,
                retrier_attempts: vec![1],
                next_attempt_at: None,
            }))
        );
    }

    /// While a Task retry waits out its backoff it writes nothing and registers the due instant with the
    /// timer, so a restarted timer still wakes it.
    #[tokio::test]
    async fn a_task_retry_wait_registers_its_backoff_wakeup_without_writing() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "Retry":[{
                "ErrorEquals":["States.ALL"],
                "IntervalSeconds":5,
                "MaxAttempts":1
            }],
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 2,
            retrier_attempts: vec![1],
            next_attempt_at: Some(105),
        }));
        let failed_job = job(
            &activity,
            6,
            JobState::Failed {
                error: "States.TaskFailed".to_string(),
                cause: Some("rejected".to_string()),
            },
        );
        let (mut deps, clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![failed_job], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let (stop, stopping) = watch::channel(false);
        let timer = Arc::clone(&deps.timer);
        let running = tokio::spawn(timer.run(stopping));

        let activity_key = activity.meta.key();
        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity_key.clone()), &deps).await;
        assert!(batch.events().is_empty(), "a waiting retry writes nothing");
        side_effects.flush();

        clock.set(105);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::InternalWakeActivity { activity } if activity == activity_key),
            "the due wake names the retrying activity"
        );

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }

    /// A task that times out schedules a retry and stops the old job in the same batch. When the backoff
    /// is due the same job is re-armed for the next attempt with its stop cleared.
    #[tokio::test]
    async fn a_task_timeout_retries_and_stops_its_old_job() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "TimeoutSeconds":30,
            "HeartbeatSeconds":10,
            "Retry":[{
                "ErrorEquals":["States.Timeout"],
                "IntervalSeconds":5,
                "MaxAttempts":1
            }],
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: Some(100),
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let mut running_job = job(
            &activity,
            6,
            JobState::Running {
                claim: JobClaim {
                    worker: "workers-a".to_string(),
                    lease_until: Some(200),
                },
            },
        );
        let (deps, _clock) = seeded_with_jobs_at(
            &version,
            &run,
            &frame,
            &activity,
            vec![running_job.clone()],
            100,
        )
        .await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the retry schedule and the job's stop request, one batch"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        assert_eq!(
            waiting.status.runtime,
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: Some(100),
                attempt: 2,
                retrier_attempts: vec![1],
                next_attempt_at: Some(105),
            }))
        );
        let Object::Job(stopping) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        let Some(StopCause::Terminate(termination)) = &stopping.spec.stop else {
            panic!("the old job is stopped for its worker");
        };
        assert_eq!(termination.code, TerminationCode::Timeout);
        let waiting = waiting.clone();
        running_job = stopping.clone();

        let (deps, _clock) = seeded_with_jobs_at(
            &version,
            &run,
            &frame,
            &waiting,
            vec![running_job.clone()],
            105,
        )
        .await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 2, "the re-armed job and Task runtime");
        let Object::Job(rearmed) = &events[0].object else {
            panic!("the first entry carries the Job");
        };
        assert_eq!(rearmed.meta.key(), running_job.meta.key());
        assert_eq!(rearmed.spec.attempt, 2);
        assert_eq!(rearmed.spec.stop, None);
        assert_eq!(
            rearmed.spec.heartbeat_seconds,
            Some(10),
            "the heartbeat is evaluated again for the new attempt"
        );
        assert_eq!(rearmed.status.attempt, 1);
        let Object::Activity(ready) = &events[1].object else {
            panic!("the second entry carries the Activity");
        };
        assert_eq!(
            ready.status.runtime,
            Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: Some(135),
                attempt: 2,
                retrier_attempts: vec![1],
                next_attempt_at: None,
            })),
            "the timeout is evaluated again for the new attempt"
        );
    }

    /// A Task waits without writing while its job still carries the previous attempt's status, because
    /// the job's own reconciler resets that status to the attempt the spec asks for.
    #[tokio::test]
    async fn a_task_waits_for_its_job_to_reset_to_the_next_attempt() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 2,
            retrier_attempts: vec![1],
            next_attempt_at: None,
        }));
        let mut stale_job = job(
            &activity,
            6,
            JobState::Failed {
                error: "States.TaskFailed".to_string(),
                cause: Some("old attempt".to_string()),
            },
        );
        stale_job.spec.attempt = 2;
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![stale_job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the old attempt's status is not read as the new attempt's outcome"
        );
    }

    /// A catcher receives the job's failure as `$states.errorOutput`, replaces the state's data boundary
    /// with the catcher's Output and Assign, and routes to the catcher's `Next` once cleanup settles.
    #[tokio::test]
    async fn a_task_catch_uses_error_output_and_routes_to_its_next_state() {
        let definition = r#"{"StartAt":"Work","States":{
            "Work":{"Type":"Task",
                "Resource":"take-orders",
                "Catch":[{
                    "ErrorEquals":["Boom"],
                    "Next":"Recovered",
                    "Output":{
                        "error":"{% $states.errorOutput.Error %}",
                        "cause":"{% $states.errorOutput.Cause %}",
                        "order":"{% $states.input.order %}"
                    },
                    "Assign":{"caught":"{% $states.errorOutput.Error %}"}
                }],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({"order":"O-1"}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let failed_job = job(
            &activity,
            6,
            JobState::Failed {
                error: "Boom".to_string(),
                cause: Some("rejected".to_string()),
            },
        );
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![failed_job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "entering Completing for the catcher and marking the consumed job for deletion are two entries"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(
            *output,
            json!({"error":"Boom","cause":"rejected","order":"O-1"})
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(
            *assigned,
            Some(Map::from_iter([("caught".to_string(), json!("Boom"))]))
        );
        let completing = completing.clone();

        let deps = seeded(&version, &run, &frame, &completing).await;
        let batch = stage(&reconcile(completing.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "the caught state completes");
        let Object::Activity(done) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            completed(done).0,
            &json!({"error":"Boom","cause":"rejected","order":"O-1"})
        );
        assert_eq!(
            completed(done).1,
            &Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(
            completed(done).2,
            &Some(Map::from_iter([("caught".to_string(), json!("Boom"))]))
        );
    }

    /// A matching retrier that has used all its attempts does not fall through to a later retrier; the
    /// failure goes to the first matching catcher, whose absent Output defaults to the error object.
    #[tokio::test]
    async fn an_exhausted_task_retrier_does_not_fall_through_to_a_later_retrier() {
        let definition = r#"{"StartAt":"Work","States":{
            "Work":{"Type":"Task",
                "Resource":"take-orders",
                "Retry":[
                    {"ErrorEquals":["Boom"],"MaxAttempts":1},
                    {"ErrorEquals":["States.ALL"],"MaxAttempts":3}
                ],
                "Catch":[{"ErrorEquals":["States.ALL"],"Next":"Recovered"}],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 1,
            retrier_attempts: vec![1, 0],
            next_attempt_at: None,
        }));
        let failed_job = job(
            &activity,
            6,
            JobState::Failed {
                error: "Boom".to_string(),
                cause: Some("bad".to_string()),
            },
        );
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![failed_job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the exhausted retrier goes straight to the catcher and marks the consumed job for deletion"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(*output, json!({"Error":"Boom","Cause":"bad"}));
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A Task whose Arguments query fails retries without creating any Job, advances its attempt when
    /// each retry is scheduled, and hands the exhausted failure to its catcher.
    #[tokio::test]
    async fn a_task_arguments_failure_retries_and_then_reaches_its_catcher() {
        let definition = r#"{"StartAt":"Work","States":{
            "Work":{"Type":"Task",
                "Resource":"take-orders",
                "Arguments":"{% $missingFunction() %}",
                "Retry":[{
                    "ErrorEquals":["States.QueryEvaluationError"],
                    "IntervalSeconds":5,
                    "MaxAttempts":2,
                    "BackoffRate":2
                }],
                "Catch":[{"ErrorEquals":["States.QueryEvaluationError"],"Next":"Recovered"}],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;
        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "scheduling an Arguments retry is one Activity write"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Task(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Task runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
        let waiting = waiting.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &waiting, Vec::new(), 105).await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the next failed Arguments schedules another retry"
        );
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        let Some(ActivityRuntime::Task(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Task runtime");
        };
        assert_eq!(runtime.attempt, 3);
        assert_eq!(runtime.retrier_attempts, vec![2]);
        assert_eq!(runtime.next_attempt_at, Some(115));
        let waiting = waiting.clone();

        let (deps, _clock) =
            seeded_with_fibers_at(&version, &run, &frame, &waiting, Vec::new(), 115).await;
        let batch = stage(&reconcile(waiting.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "the exhausted Arguments retry enters Completing for the catcher"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(output["Error"], json!("States.QueryEvaluationError"));
        let cause = output["Cause"]
            .as_str()
            .expect("the caught error explains itself");
        assert!(
            cause.contains("$missingFunction"),
            "the cause keeps the Arguments failure: {cause}"
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// An Output query failure retries the whole Task: the attempt is recorded as failed and the next
    /// attempt re-arms the job instead of ending the step.
    #[tokio::test]
    async fn a_task_output_failure_retries_the_whole_task() {
        let definition = r#"{"StartAt":"Work","States":{"Work":{"Type":"Task",
            "Resource":"take-orders",
            "Output":"{% $missingFunction() %}",
            "Retry":[{
                "ErrorEquals":["States.QueryEvaluationError"],
                "IntervalSeconds":5,
                "MaxAttempts":1
            }],
            "End":true}}}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let completed_job = job(
            &activity,
            6,
            JobState::Completed {
                output: json!({"total":3}),
            },
        );
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![completed_job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(events.len(), 1, "scheduling a retry is one Activity write");
        let Object::Activity(waiting) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(waiting.status.state, ActivityState::Running);
        let Some(ActivityRuntime::Task(runtime)) = &waiting.status.runtime else {
            panic!("the retry keeps its Task runtime");
        };
        assert_eq!(runtime.attempt, 2);
        assert_eq!(runtime.retrier_attempts, vec![1]);
        assert_eq!(runtime.next_attempt_at, Some(105));
    }

    /// An Assign query failure goes through the same Catch path, with the catcher replacing the state's
    /// data boundary and routing to its Next.
    #[tokio::test]
    async fn a_task_assign_failure_catches_as_query_evaluation_error() {
        let definition = r#"{"StartAt":"Work","States":{
            "Work":{"Type":"Task",
                "Resource":"take-orders",
                "Output":{"ok":true},
                "Assign":{"broken":"{% $missingFunction() %}"},
                "Catch":[{"ErrorEquals":["States.QueryEvaluationError"],"Next":"Recovered"}],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let completed_job = job(
            &activity,
            6,
            JobState::Completed {
                output: json!({"total":3}),
            },
        );
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![completed_job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "entering Completing for the catcher and marking the consumed job for deletion are two entries"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(output["Error"], json!("States.QueryEvaluationError"));
        let cause = output["Cause"]
            .as_str()
            .expect("the caught error explains itself");
        assert!(
            cause.contains("Assign"),
            "the cause names the field: {cause}"
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A timeout expression failure is an attempt failure like any other: it can be caught instead of
    /// ending the step immediately.
    #[tokio::test]
    async fn a_task_timeout_expression_failure_catches_as_query_evaluation_error() {
        let definition = r#"{"StartAt":"Work","States":{
            "Work":{"Type":"Task",
                "Resource":"take-orders",
                "TimeoutSeconds":"{% $states.input.timeout %}",
                "Catch":[{"ErrorEquals":["States.QueryEvaluationError"],"Next":"Recovered"}],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({"timeout":0}), "Work");
        let (deps, _clock) = seeded_at(&version, &run, &frame, &activity, 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            1,
            "entering Completing for the catcher is one entry"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        let ActivityState::Completing {
            output,
            continuation,
            assigned,
        } = &completing.status.state
        else {
            panic!(
                "the caught state is completing: {:?}",
                completing.status.state
            );
        };
        assert_eq!(output["Error"], json!("States.QueryEvaluationError"));
        let cause = output["Cause"]
            .as_str()
            .expect("the caught error explains itself");
        assert!(
            cause.contains("TimeoutSeconds"),
            "the cause names the field: {cause}"
        );
        assert_eq!(
            *continuation,
            Continuation::Next(spica_asl::StatePath::root().state("Recovered"))
        );
        assert_eq!(*assigned, None);
    }

    /// A catch expression that cannot be evaluated enters `Completing` as ASL's query evaluation error
    /// instead of leaving the failed step running or writing a partial catcher result.
    #[tokio::test]
    async fn a_task_catch_output_failure_enters_completing_as_query_evaluation_error() {
        let definition = r#"{"StartAt":"Work","States":{
            "Work":{"Type":"Task",
                "Resource":"take-orders",
                "Catch":[{
                    "ErrorEquals":["Boom"],
                    "Next":"Recovered",
                    "Output":"{% $missingFunction() %}"
                }],
                "End":true},
            "Recovered":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.runtime = Some(ActivityRuntime::Task(TaskActivityRuntime {
            deadline: None,
            attempt: 1,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let failed_job = job(
            &activity,
            6,
            JobState::Failed {
                error: "Boom".to_string(),
                cause: Some("bad".to_string()),
            },
        );
        let (deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![failed_job], 100).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "entering Completing and marking the consumed job for deletion are two entries"
        );
        let Object::Activity(completing) = &events[0].object else {
            panic!("the first entry carries the Activity");
        };
        assert_eq!(completing.status.runtime, None);
        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Job(marked) = &events[1].object else {
            panic!("the second entry carries the Job");
        };
        assert_eq!(
            marked.meta.deletion_timestamp,
            Some(100),
            "the job is marked for its own reconciler to remove"
        );
        let (error, cause) = failing_completing(completing);
        assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
        let cause = cause.as_deref().expect("the failure explains itself");
        assert!(
            cause.contains("Output of the Catch"),
            "the cause names the catch expression: {cause}"
        );
    }
}
