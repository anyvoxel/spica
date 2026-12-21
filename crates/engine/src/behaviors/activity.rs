use async_trait::async_trait;
use tracing::{debug, info};

use spica_protocol::{
    Activity, ActivityState, ChangeKind, Event, Fiber, Job, Object, ObjectKey, ObjectKind,
    ObjectRef, StopCause, Termination,
};

use super::machine::{self, MachineError};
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
            // A step owns no frame's progress, but the frames it opened — one per Map item — are what it
            // aggregates, and their removal is what tells a marked step its last child is gone.
            Object::Fiber(fiber) => {
                if let Some(owner) = &fiber.meta.owner
                    && owner.kind == ObjectKind::Activity
                {
                    queue.enqueue(Box::new(ActivityReconciler {
                        key: ObjectKey::new(ObjectKind::Activity, owner.name.clone()),
                    }));
                }
            }
            Object::Flow(_) | Object::FlowVersion(_) | Object::Execution(_) => {}
            // A step that handed work to a worker reads the Job's outcome from there, so the Job's changes
            // are what wake it — a settlement, a release, and its removal alike.
            Object::Job(job) => {
                if let Some(owner) = &job.meta.owner
                    && owner.kind == ObjectKind::Activity
                {
                    queue.enqueue(Box::new(ActivityReconciler {
                        key: ObjectKey::new(ObjectKind::Activity, owner.name.clone()),
                    }));
                }
            }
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
            | Request::CancelExecution { .. }
            | Request::ClaimJob { .. }
            | Request::CompleteJob { .. }
            | Request::FailJob { .. }
            | Request::WakeJob { .. }
            | Request::StopObject { .. }
            | Request::DeleteObject { .. } => false,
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
            return self.reconcile_deletion(ctx, activity).await;
        }
        // A step under a stop ends it before anything else: the owner — or the step's own earlier look —
        // decided its outcome, so running the state would only overwrite it.
        if let Some(cause) = stop_cause(&activity) {
            return reconcile_stop(ctx, activity, cause).await;
        }
        if activity.status.state != ActivityState::Running {
            return Ok(());
        }
        let Some(owner) = activity.meta.owner.clone() else {
            return states::terminate_inconsistent(
                ctx,
                activity,
                "the activity names no fiber".to_string(),
            )
            .await;
        };
        if owner.kind != ObjectKind::Fiber {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!(
                    "the activity is owned by a {}, but an activity belongs to a fiber",
                    owner.kind
                ),
            )
            .await;
        }
        let fiber_key = ObjectKey::new(ObjectKind::Fiber, owner.name);
        let Some(fiber) = ctx.txn().get_fiber(&fiber_key).await? else {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!("the fiber {fiber_key} no longer exists"),
            )
            .await;
        };
        if fiber.meta.uid != owner.uid {
            return states::terminate_inconsistent(
                ctx,
                activity,
                format!("the fiber {fiber_key} was recreated after this activity was activated"),
            )
            .await;
        }
        if fiber.meta.deletion_timestamp.is_some() {
            // Running the step would write an outcome for a frame that is on its way out — and the frame's
            // mark is about to reach this Activity as well.
            debug!(activity = %self.key, fiber = %fiber_key, "the occupying fiber is being deleted");
            return Ok(());
        }
        let machine = match machine::resolve_machine(ctx, &fiber).await {
            Ok(Some(machine)) => machine,
            // An owner on the chain is leaving: its mark is about to reach this Activity as well.
            Ok(None) => {
                debug!(activity = %self.key, "an owner of the activity is being deleted");
                return Ok(());
            }
            Err(MachineError::Storage(error)) => return Err(error),
            Err(MachineError::Inconsistent(reason)) => {
                return states::terminate_inconsistent(ctx, activity, reason).await;
            }
        };
        let Some(state) = machine.states.get(&activity.spec.state) else {
            let reason = format!("the state {:?} is not defined", activity.spec.state);
            return states::terminate_inconsistent(ctx, activity, reason).await;
        };
        states::reconcile_state(ctx, activity, state, &machine, &fiber).await
    }
}

impl ActivityReconciler {
    /// Converge a marked step towards deletion: mark every frame it owns and ask every job it owns to be
    /// removed, then remove the step itself once none are left. A child's own reconcile removes it, and its
    /// removal wakes this step to look again.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx,
        activity: Activity,
    ) -> Result<(), ExecutionError> {
        let children = owned_fibers(ctx, &activity).await?;
        let jobs = owned_jobs(ctx, &activity).await?;
        if children.is_empty() && jobs.is_empty() {
            info!(activity = %self.key, "an activity was removed");
            ctx.txn().delete_activity(activity);
            return Ok(());
        }
        let now = ctx.now();
        for mut child in children {
            if child.meta.deletion_timestamp.is_some() {
                debug!(activity = %self.key, fiber = %child.meta.key(), "waiting for a marked frame to be removed");
                continue;
            }
            child.meta.deletion_timestamp = Some(now);
            child.meta.generation += 1;
            child.meta.updated_at = now;
            info!(activity = %self.key, fiber = %child.meta.key(), "marked an owned frame for deletion");
            ctx.txn().update_fiber(child);
        }
        // A job is a leaf, so it removes itself in one entry rather than waiting on a mark of its own; asking
        // again on the next look is how this step learns the removal has not landed yet.
        for job in jobs {
            info!(activity = %self.key, job = %job.meta.key(), "asked a job to be removed");
            ctx.send_request(Request::DeleteObject {
                key: job.meta.key(),
            });
        }
        Ok(())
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
///
/// The work a step has in flight is the frames it opened, one per Map item, and the Job a Task state handed
/// to a worker. Like a frame's own stop, the step never writes a child's end: it records the cause on a
/// frame's `spec`, and asks a job's own reconciler to stop it with `StopObject` — the job's key is the only
/// place its row is written. The child's reconcile settles it, and the child's change wakes this task.
async fn reconcile_stop(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    cause: StopCause,
) -> Result<(), ExecutionError> {
    // A terminal step keeps the outcome it recorded: a stop arriving afterwards has nothing left to end.
    if activity.status.state.is_terminal() {
        return Ok(());
    }
    let now = ctx.now();
    let mut moving = false;
    for mut child in owned_fibers(ctx, &activity).await? {
        if child.status.state.is_terminal() {
            continue;
        }
        moving = true;
        if child.spec.stop.as_ref() == Some(&cause) {
            debug!(activity = %activity.meta.key(), fiber = %child.meta.key(), "waiting for a stopped frame to settle");
            continue;
        }
        child.spec.stop = Some(cause.clone());
        child.meta.generation += 1;
        child.meta.updated_at = now;
        info!(activity = %activity.meta.key(), fiber = %child.meta.key(), "asked an item frame to stop");
        ctx.txn().update_fiber(child);
    }
    for job in owned_jobs(ctx, &activity).await? {
        if job.status.state.is_terminal() {
            continue;
        }
        moving = true;
        info!(activity = %activity.meta.key(), job = %job.meta.key(), ?cause, "asked a job to stop");
        ctx.send_request(Request::StopObject {
            key: job.meta.key(),
            cause: cause.clone(),
        });
    }
    // A child that settled under the cause is the event that wakes this task, so the step keeps its
    // stopping state until none is left.
    match (&cause, &activity.status.state) {
        (StopCause::Cancel, ActivityState::Cancelling) => {
            if moving {
                return Ok(());
            }
            info!(activity = %activity.meta.key(), "an activity was cancelled");
            activity.enter_cancelled(now);
        }
        (StopCause::Cancel, _) => {
            info!(activity = %activity.meta.key(), "an activity is cancelling");
            activity.enter_cancelling(now);
        }
        (StopCause::Terminate(termination), ActivityState::Terminating { .. }) => {
            if moving {
                return Ok(());
            }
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
/// A step with no children of its own — every state but a Map, and a Map that failed before opening any —
/// settles in one entry. A step that owns frames or a job records the verdict in `Terminating` first: the
/// stop it implies is carried out by the next look, which stops every child still moving and settles once
/// none is.
pub(super) async fn terminate_activity(
    ctx: &mut ReconcileCtx,
    mut activity: Activity,
    termination: Termination,
) -> Result<(), ExecutionError> {
    info!(activity = %activity.meta.key(), code = ?termination.code, reason = %termination.reason, "an activity terminated itself");
    let moving = owned_fibers(ctx, &activity)
        .await?
        .iter()
        .any(|child| !child.status.state.is_terminal())
        || owned_jobs(ctx, &activity)
            .await?
            .iter()
            .any(|job| !job.status.state.is_terminal());
    if moving {
        activity.enter_terminating(termination, ctx.now());
    } else {
        activity.enter_terminated(termination, ctx.now());
    }
    ctx.txn().update_activity(activity);
    Ok(())
}

/// Every frame this step opened for its items, addressed by the step's own reference so a recreated step's
/// children are not taken for this one's.
pub(super) async fn owned_fibers(
    ctx: &mut ReconcileCtx,
    activity: &Activity,
) -> Result<Vec<Fiber>, ExecutionError> {
    let owner = ObjectRef {
        kind: ObjectKind::Activity,
        name: activity.meta.name.clone(),
        uid: activity.meta.uid,
    };
    Ok(ctx
        .txn()
        .list_fibers()
        .await?
        .into_iter()
        .filter(|fiber| fiber.meta.owner.as_ref() == Some(&owner))
        .collect())
}

/// Every Job this step created, addressed by the step's own reference so a recreated step's jobs are not
/// taken for this one's.
pub(super) async fn owned_jobs(
    ctx: &mut ReconcileCtx,
    activity: &Activity,
) -> Result<Vec<Job>, ExecutionError> {
    let owner = ObjectRef {
        kind: ObjectKind::Activity,
        name: activity.meta.name.clone(),
        uid: activity.meta.uid,
    };
    Ok(ctx
        .txn()
        .list_jobs()
        .await?
        .into_iter()
        .filter(|job| job.meta.owner.as_ref() == Some(&owner))
        .collect())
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
        Activity, ActivitySpec, ActivityState, ActivityStatus, Batch, ChangeKind, Completion,
        Continuation, Ending, Execution, ExecutionSpec, ExecutionState, ExecutionStatus, Fiber,
        FiberSpec, FiberStatus, FlowVersion, Job as JobRow, JobSpec, JobState, JobStatus,
        ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid, Termination, TerminationCode,
    };
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;
    use spica_timer::Timer;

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
            ObjectMeta::new(FlowVersion::key(&flow, 1), ObjectUid::new(1), 100).with_owner(
                ObjectRef {
                    kind: ObjectKind::Flow,
                    name: flow.clone(),
                    uid: ObjectUid::new(2),
                },
            ),
            1,
            definition,
        )
    }

    fn execution(version: &FlowVersion, input: Value) -> Execution {
        Execution {
            meta: ObjectMeta::new(
                ObjectKey::new(ObjectKind::Execution, name("run-1")),
                ObjectUid::new(3),
                100,
            ),
            spec: ExecutionSpec {
                flow_version: ObjectRef {
                    kind: ObjectKind::FlowVersion,
                    name: version.meta.name.clone(),
                    uid: version.meta.uid,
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
            uid: execution.meta.uid,
        };
        Fiber {
            meta: ObjectMeta::new(Fiber::key(&execution.meta.name), ObjectUid::new(4), 100)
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
        let uid = ObjectUid::new(5);
        Activity {
            meta: ObjectMeta::new(Activity::key(&execution.meta.name, &uid), uid, 100).with_owner(
                ObjectRef {
                    kind: ObjectKind::Fiber,
                    name: Fiber::key(&execution.meta.name).name,
                    uid: frame.meta.uid,
                },
            ),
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

    /// An item frame the step opened: owned by the step, carrying its slot and its item as input.
    fn item(execution: &Execution, activity: &Activity, slot: u64, state: ExecutionState) -> Fiber {
        let uid = ObjectUid::new(100 + slot);
        Fiber {
            meta: ObjectMeta::new(Fiber::child_key(&execution.meta.name, &uid), uid, 100)
                .with_owner(ObjectRef {
                    kind: ObjectKind::Activity,
                    name: activity.meta.name.clone(),
                    uid: activity.meta.uid,
                }),
            spec: FiberSpec {
                execution: ObjectRef {
                    kind: ObjectKind::Execution,
                    name: execution.meta.name.clone(),
                    uid: execution.meta.uid,
                },
                scope_path: format!("/root/{slot}"),
                input: Some(json!({ "n": slot })),
                slot: Some(slot),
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
        slot: u64,
        input: Value,
        state: ExecutionState,
    ) -> Fiber {
        let uid = ObjectUid::new(200 + slot);
        Fiber {
            meta: ObjectMeta::new(Fiber::child_key(&execution.meta.name, &uid), uid, 100)
                .with_owner(ObjectRef {
                    kind: ObjectKind::Activity,
                    name: activity.meta.name.clone(),
                    uid: activity.meta.uid,
                }),
            spec: FiberSpec {
                execution: ObjectRef {
                    kind: ObjectKind::Execution,
                    name: execution.meta.name.clone(),
                    uid: execution.meta.uid,
                },
                scope_path: format!("/root/{slot}"),
                input: Some(input),
                slot: Some(slot),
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
    ) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(execution.clone());
        txn.create_fiber(frame.clone());
        txn.create_activity(activity.clone());
        for child in children {
            txn.create_fiber(child);
        }
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        Deps::new(storage)
    }

    /// A projection holding the version, the run, its frame and the Activity to advance.
    async fn seeded(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
    ) -> Deps {
        seeded_with_fibers(version, execution, frame, activity, Vec::new()).await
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

    /// A job the step created, owned by it and offering a worker pool.
    fn job(activity: &Activity, uid: u64, state: JobState) -> JobRow {
        let uid = ObjectUid::new(uid);
        JobRow {
            meta: ObjectMeta::new(JobRow::key(&name("run-1"), &uid), uid, 100).with_owner(
                ObjectRef {
                    kind: ObjectKind::Activity,
                    name: activity.meta.name.clone(),
                    uid: activity.meta.uid,
                },
            ),
            spec: JobSpec {
                resource: "take-orders".to_string(),
                arguments: json!({"order": "a"}),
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
        jobs: Vec<JobRow>,
    ) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(execution.clone());
        txn.create_fiber(frame.clone());
        txn.create_activity(activity.clone());
        for job in jobs {
            txn.create_job(job);
        }
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        Deps::new(storage)
    }

    async fn seeded_with_jobs_at(
        version: &FlowVersion,
        execution: &Execution,
        frame: &Fiber,
        activity: &Activity,
        jobs: Vec<JobRow>,
        now: i64,
    ) -> (Deps, Arc<FixedClock>) {
        let mut deps = seeded_with_jobs(version, execution, frame, activity, jobs).await;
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

    /// A Map opens one frame per item, each owned by the step and carrying its item and its slot: the step
    /// itself does no work.
    #[tokio::test]
    async fn a_map_opens_one_frame_per_item() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "one frame per item");
        for (slot, event) in events.iter().enumerate() {
            assert_eq!(event.kind, ChangeKind::Created);
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries an item frame");
            };
            assert_eq!(child.spec.slot, Some(slot as u64));
            assert_eq!(child.spec.input, Some(json!({ "n": slot })));
            assert_eq!(
                child.meta.owner.as_ref(),
                Some(&ObjectRef {
                    kind: ObjectKind::Activity,
                    name: activity.meta.name.clone(),
                    uid: activity.meta.uid,
                }),
                "the step owns the frame it opened"
            );
            assert_eq!(
                child.meta.name,
                Fiber::child_key(&run.meta.name, &child.meta.uid).name,
                "the frame is addressed by its own uid"
            );
        }
    }

    /// Once every item settled, the step completes with their results in slot order — the slot, not the
    /// order the rows are read back in, is what keeps them in place.
    #[tokio::test]
    async fn a_map_completes_with_its_item_results_in_slot_order() {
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
        let third = item(&run, &activity, 2, ExecutionState::Running);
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

    /// An item the engine had to terminate terminates the state with the same verdict once no other item is
    /// still moving.
    #[tokio::test]
    async fn a_terminated_item_terminates_the_map() {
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

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            terminated(activity),
            &Termination::inconsistent("the item could not run")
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

    /// A MaxConcurrency the state cannot honor is refused instead of silently ignored: the items would run
    /// in a shape the definition did not ask for.
    #[tokio::test]
    async fn a_map_with_a_concurrency_limit_terminates() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map",
                "Items":[{"n":0}],
                "MaxConcurrency":1,
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(
            terminated(activity).reason.contains("MaxConcurrency"),
            "the reason names the field: {}",
            terminated(activity).reason
        );
    }

    /// A Map without an ItemProcessor has nothing to run, so the step is terminated rather than completed.
    #[tokio::test]
    async fn a_map_without_an_item_processor_terminates() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map","Items":[{"n":0}],"End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Each");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(
            terminated(activity).reason.contains("ItemProcessor"),
            "the reason names the missing field: {}",
            terminated(activity).reason
        );
    }

    /// A stop on a Map reaches its item frames first and holds the step in `Cancelling` until they settle.
    #[tokio::test]
    async fn cancelling_a_map_asks_its_item_frames_to_stop_first() {
        let version = version("orders", MAP_ITEMS);
        let (run, frame, mut activity) = started(&version, json!({}), "Each");
        let first = item(&run, &activity, 0, ExecutionState::Running);
        let second = item(&run, &activity, 1, ExecutionState::Running);
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "both marks and the step's state, one batch"
        );
        for event in &events[..2] {
            let Object::Fiber(child) = &event.object else {
                panic!("the marks come first");
            };
            assert_eq!(child.spec.stop, Some(StopCause::Cancel));
        }
        let Object::Activity(cancelling) = &events[2].object else {
            panic!("the step's state follows");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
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
        assert_eq!(marked.meta.generation, 2, "the mark moved it once");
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
        let (enqueuer, jobs) = queue();
        let version = version("orders", MAP_ITEMS);
        let (run, _frame, activity) = started(&version, json!({}), "Each");
        let child = item(&run, &activity, 0, ExecutionState::Running);

        ActivityTaskDispatcher.changed(&Event::modified(child.clone()), &enqueuer);
        assert_eq!(queued(&jobs), Some(activity.meta.key()));

        let (second, second_jobs) = queue();
        ActivityTaskDispatcher.changed(&Event::deleted(child), &second);
        assert_eq!(queued(&second_jobs), Some(activity.meta.key()));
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
        for (slot, event) in events.iter().enumerate() {
            assert_eq!(event.kind, ChangeKind::Created);
            let Object::Fiber(child) = &event.object else {
                panic!("the entry carries a branch frame");
            };
            assert_eq!(child.spec.slot, Some(slot as u64));
            assert_eq!(
                child.spec.input,
                Some(json!({"order": "state"})),
                "every branch starts from the state's input"
            );
            assert_eq!(child.spec.scope_path, format!("/root/{slot}"));
            assert_eq!(
                child.meta.owner.as_ref(),
                Some(&ObjectRef {
                    kind: ObjectKind::Activity,
                    name: activity.meta.name.clone(),
                    uid: activity.meta.uid,
                }),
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

    /// Once every branch settled, the step completes with their results in branch order — the slot, not
    /// the order the rows are read back in, is what keeps them in place.
    #[tokio::test]
    async fn a_parallel_completes_with_its_branch_results_in_slot_order() {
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

    /// A Parallel without branches has nothing to run, so the step is terminated rather than completed.
    #[tokio::test]
    async fn a_parallel_with_no_branches_terminates() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel","Branches":[],"End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(
            terminated(activity).reason.contains("branch"),
            "the reason names the missing branches: {}",
            terminated(activity).reason
        );
    }

    /// A branch whose `StartAt` is not one of its own states cannot run, so the step is terminated with a
    /// reason naming the branch.
    #[tokio::test]
    async fn a_parallel_branch_that_starts_at_an_undefined_state_terminates() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel","Branches":[
                {"StartAt":"Ghost","States":{"A":{"Type":"Pass","End":true}}}
            ],"End":true}
        }}"#;
        let version = version("orders", definition);
        let (run, frame, activity) = started(&version, json!({}), "Fan");
        let deps = seeded(&version, &run, &frame, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(
            terminated(activity).reason.contains("Ghost"),
            "the reason names the missing state: {}",
            terminated(activity).reason
        );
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
        let third = branch(&run, &activity, 2, input, ExecutionState::Running);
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

    /// A branch the engine had to terminate terminates the state with the same verdict.
    #[tokio::test]
    async fn a_terminated_branch_terminates_the_parallel() {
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

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            terminated(activity),
            &Termination::inconsistent("the branch could not run")
        );
    }

    /// A stop on a Parallel reaches its branch frames first and holds the step in `Cancelling` until they
    /// settle.
    #[tokio::test]
    async fn cancelling_a_parallel_asks_its_branch_frames_to_stop_first() {
        let version = version("orders", PARALLEL_BRANCHES);
        let (run, frame, mut activity) = started(&version, json!({}), "Fan");
        let input = json!({});
        let first = branch(&run, &activity, 0, input.clone(), ExecutionState::Running);
        let second = branch(&run, &activity, 1, input, ExecutionState::Running);
        activity.spec.stop = Some(StopCause::Cancel);
        let deps = seeded_with_fibers(&version, &run, &frame, &activity, vec![first, second]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "both marks and the step's state, one batch"
        );
        for event in &events[..2] {
            let Object::Fiber(child) = &event.object else {
                panic!("the marks come first");
            };
            assert_eq!(child.spec.stop, Some(StopCause::Cancel));
        }
        let Object::Activity(cancelling) = &events[2].object else {
            panic!("the step's state follows");
        };
        assert_eq!(cancelling.status.state, ActivityState::Cancelling);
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
        let owner = job.meta.owner.as_ref().expect("the job names its step");
        assert_eq!(owner.kind, ObjectKind::Activity);
        assert_eq!(owner.name, activity.meta.name);
        assert_eq!(owner.uid, activity.meta.uid);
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
        clock.0.store(130, Ordering::SeqCst);
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::WakeActivity { activity } if activity == key),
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

    /// A task that ran past its deadline ends as `States.Timeout` and asks the job to stop: a worker may
    /// still be running it.
    #[tokio::test]
    async fn a_task_that_ran_past_its_deadline_times_out() {
        let version = version("orders", TASK_TIMEOUT);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.status.wait_until = Some(100);
        let job = job(&activity, 6, JobState::Pending);
        let (mut deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);

        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity.meta.key()), &deps).await;
        side_effects.flush();

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let (error, cause) = failing_end(activity);
        assert_eq!(error.as_deref(), Some("States.Timeout"));
        assert!(
            cause.as_deref().is_some_and(|cause| cause.contains("100")),
            "the cause names the deadline"
        );
        let request = requests.try_recv().expect("the job is asked to stop");
        let Request::StopObject { key, cause } = request else {
            panic!("the request stops the job: {request:?}");
        };
        assert_eq!(key, job.meta.key());
        let StopCause::Terminate(termination) = cause else {
            panic!("the stop terminates the job");
        };
        assert_eq!(termination.code, TerminationCode::Timeout);
    }

    /// A job cancelled without the step being stopped is an inconsistency: the step cannot read an outcome
    /// nobody asked for.
    #[tokio::test]
    async fn a_job_cancelled_under_a_running_task_terminates_the_step() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let job = job(&activity, 6, JobState::Cancelled);
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        let reason = &terminated(activity).reason;
        assert!(
            reason.contains("cancelled"),
            "the reason says what happened: {reason}"
        );
    }

    /// A terminated job terminates the step with the same verdict.
    #[tokio::test]
    async fn a_terminated_job_terminates_the_step() {
        let version = version("orders", TASK_END);
        let (run, frame, activity) = started(&version, json!({}), "Work");
        let termination = Termination::inconsistent("the job could not run");
        let job = job(
            &activity,
            6,
            JobState::Terminated {
                termination: termination.clone(),
            },
        );
        let deps = seeded_with_jobs(&version, &run, &frame, &activity, vec![job]).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(terminated(activity), &termination);
    }

    /// A stop on a Task reaches the Job it handed work to and holds the step in `Cancelling` until the job
    /// settles.
    #[tokio::test]
    async fn cancelling_a_task_asks_its_job_to_stop() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.spec.stop = Some(StopCause::Cancel);
        let job = job(&activity, 6, JobState::Pending);
        let (mut deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);

        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity.meta.key()), &deps).await;
        side_effects.flush();

        let events = batch.events();
        assert_eq!(events.len(), 1, "the step's own state is the only entry");
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.state, ActivityState::Cancelling);
        let request = requests.try_recv().expect("the job is asked to stop");
        assert!(
            matches!(request, Request::StopObject { key, cause: StopCause::Cancel } if key == job.meta.key()),
            "the stop names the job"
        );
    }

    /// A marked Task waits for the Job it created to be removed before removing itself.
    #[tokio::test]
    async fn a_marked_task_asks_its_job_to_be_removed() {
        let version = version("orders", TASK_END);
        let (run, frame, mut activity) = started(&version, json!({}), "Work");
        activity.meta.deletion_timestamp = Some(100);
        let job = job(&activity, 6, JobState::Pending);
        let (mut deps, _clock) =
            seeded_with_jobs_at(&version, &run, &frame, &activity, vec![job.clone()], 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);

        let (batch, side_effects) =
            stage_with_effects(&reconcile(activity.meta.key()), &deps).await;
        side_effects.flush();

        assert!(
            batch.events().is_empty(),
            "the step stays until its job is gone"
        );
        let request = requests.try_recv().expect("the job is asked to leave");
        assert!(
            matches!(request, Request::DeleteObject { key } if key == job.meta.key()),
            "the request names the job"
        );
    }
}
