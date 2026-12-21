use async_trait::async_trait;
use serde_json::{Map, Value};
use tracing::{debug, info};

use spica_protocol::{
    Activity, ActivitySpec, ActivityState, ActivityStatus, ChangeKind, Completion, Continuation,
    Ending, Event, ExecutionState, Fiber, Object, ObjectKey, ObjectKind, ObjectMeta, ObjectName,
    ObjectRef, StopCause, Termination,
};

use super::machine::{self, MachineError};
use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Task};

/// Queues the work that advances the control-flow frames runs open.
pub struct FiberTaskDispatcher;

impl TaskDispatcher for FiberTaskDispatcher {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        match &event.object {
            Object::Fiber(fiber)
                if event.kind != ChangeKind::Deleted
                    && (!fiber.status.state.is_terminal()
                        || fiber.meta.deletion_timestamp.is_some()) =>
            {
                // A frame still moving, and a marked one whose finalization is to remove what it owns and
                // then itself: neither is covered by the state alone.
                queue.enqueue(Box::new(FiberReconciler {
                    key: fiber.meta.key(),
                }));
            }
            // A terminal frame has nothing left to advance, and a removed one cannot be read.
            Object::Fiber(_) => {}
            // A step is run by the frame that owns it, so its outcome is read from there — and its removal,
            // in particular, is what tells the frame its last child is gone.
            Object::Activity(activity) => {
                if let Some(owner) = &activity.meta.owner
                    && owner.kind == ObjectKind::Fiber
                {
                    queue.enqueue(Box::new(FiberReconciler {
                        key: ObjectKey::from(owner),
                    }));
                }
            }
            Object::Flow(_) | Object::FlowVersion(_) | Object::Execution(_) | Object::Job(_) => {}
        }
    }

    fn requested(&self, request: &Request, _queue: &Enqueuer) -> bool {
        match request {
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::CreateExecution { .. }
            | Request::DeleteExecution { .. }
            | Request::CancelExecution { .. }
            | Request::WakeActivity { .. }
            | Request::ClaimJob { .. }
            | Request::CompleteJob { .. }
            | Request::FailJob { .. }
            | Request::WakeJob { .. }
            | Request::StopObject { .. }
            | Request::DeleteObject { .. } => false,
        }
    }
}

/// Reconciles a Fiber: it activates the step the frame waits for and follows each completed step's
/// transition, so the frame — not the run — is what moves a definition forward.
///
/// The frame reads only the step it points at. A run's position is its current Activity, recorded on the
/// frame, so a wake-up costs one read per step instead of a walk from `StartAt` over everything that has
/// run — and a restart resumes exactly where the frame stopped.
struct FiberReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for FiberReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(fiber) = ctx.txn().get_fiber(&self.key).await? else {
            return Ok(());
        };
        // A marked frame is finishing, whatever its state says: its job now is to leave.
        if fiber.meta.deletion_timestamp.is_some() {
            return self.reconcile_deletion(ctx, fiber).await;
        }
        // A frame the run — or a later look of the frame itself — asked to stop stops activating and
        // converges on its children reaching their end, whether it is already stopping or the cause arrived
        // while it was still `Running`.
        if let Some(cause) = stop_cause(&fiber) {
            return self.reconcile_stop(ctx, fiber, cause).await;
        }
        if fiber.status.state != ExecutionState::Running {
            return Ok(());
        }
        self.reconcile_running(ctx, fiber).await
    }
}

impl FiberReconciler {
    /// Reconcile the frame that is running and not stopping: activate the first step when it has none,
    /// otherwise read the step it waits on and either wait some more or follow what that step recorded.
    async fn reconcile_running(
        &self,
        ctx: &mut ReconcileCtx,
        fiber: Fiber,
    ) -> Result<(), ExecutionError> {
        let Some(current) = fiber.status.current_activity.clone() else {
            return self.activate_start(ctx, fiber).await;
        };
        let activity_key = ObjectKey::from(&current);
        let Some(activity) = ctx.txn().get_activity(&activity_key).await? else {
            return self
                .terminate_fiber(
                    ctx,
                    fiber,
                    Termination::inconsistent(format!(
                        "the frame points at the activity {activity_key}, which no longer exists"
                    )),
                )
                .await;
        };
        if activity.meta.uid != current.uid {
            return self
                .terminate_fiber(
                    ctx,
                    fiber,
                    Termination::inconsistent(format!(
                        "the activity {activity_key} was recreated after this frame activated it"
                    )),
                )
                .await;
        }
        match activity.status.state.clone() {
            // The step has not finished; its own change brings this task back. A stopping one is still
            // stopping, so the frame has nothing to read from it yet.
            ActivityState::Running
            | ActivityState::Cancelling
            | ActivityState::Terminating { .. } => Ok(()),
            ActivityState::Completed {
                output,
                continuation,
                assigned,
            } => {
                self.complete_step(ctx, fiber, activity, output, continuation, assigned)
                    .await
            }
            // A step the engine had to stop ends the frame the same way: the verdict that could not let the
            // step go on cannot let the rest of the frame's work go on either.
            ActivityState::Terminated { termination } => {
                self.terminate_fiber(ctx, fiber, termination).await
            }
            // Unreachable while the frame itself is not stopping: a step only reaches this state by its own
            // reconcile after the frame marked it, and the frame's cause routes above.
            ActivityState::Cancelled => Ok(()),
        }
    }

    /// Activate `StartAt` for a frame that has not started yet, with the input the frame starts from and the
    /// scope it holds.
    async fn activate_start(
        &self,
        ctx: &mut ReconcileCtx,
        mut fiber: Fiber,
    ) -> Result<(), ExecutionError> {
        let execution_key = ObjectKey::from(&fiber.spec.execution);
        let Some(execution) = ctx.txn().get_execution(&execution_key).await? else {
            return self
                .terminate_fiber(
                    ctx,
                    fiber,
                    Termination::inconsistent(format!("the run {execution_key} no longer exists")),
                )
                .await;
        };
        if execution.meta.uid != fiber.spec.execution.uid {
            return self
                .terminate_fiber(
                    ctx,
                    fiber,
                    Termination::inconsistent(format!(
                        "the run {execution_key} was recreated after this frame was opened"
                    )),
                )
                .await;
        }
        if execution.meta.deletion_timestamp.is_some() {
            // The run is going away, so starting a step would write an outcome nobody will read — and its
            // mark is about to reach this frame as well.
            debug!(fiber = %self.key, execution = %execution_key, "the owning execution is being deleted");
            return Ok(());
        }
        let machine = match machine::resolve_machine(ctx, &fiber).await {
            Ok(Some(machine)) => machine,
            Ok(None) => return Ok(()),
            Err(MachineError::Storage(error)) => return Err(error),
            Err(MachineError::Inconsistent(reason)) => {
                return self
                    .terminate_fiber(ctx, fiber, Termination::inconsistent(reason))
                    .await;
            }
        };
        let start_at = fiber
            .spec
            .start_at
            .clone()
            .unwrap_or_else(|| machine.start_at.clone());
        let Some(definition) = machine.states.get(&start_at).cloned() else {
            return self
                .terminate_fiber(
                    ctx,
                    fiber,
                    Termination::inconsistent(format!(
                        "the compiled state {start_at} is not defined"
                    )),
                )
                .await;
        };
        let now = ctx.now();
        let uid = ctx.next_uid();
        let activity_key = ObjectKey::new(
            ObjectKind::Activity,
            ObjectName::generated_sequence(fiber.spec.execution.name.base(), ctx.next_sequence()),
        );
        let activity_ref = ObjectRef {
            kind: ObjectKind::Activity,
            name: activity_key.name.clone(),
            uid,
        };
        // A child frame starts from the item it was opened for; a root frame starts from the run's input.
        let input = fiber
            .spec
            .input
            .clone()
            .unwrap_or_else(|| execution.spec.input.clone());
        // The frame's pointer and the step it points at land together: a crash cannot leave a frame
        // waiting on a step that was never created, or a step nobody is waiting on.
        fiber.status.current_activity = Some(activity_ref);
        fiber.meta.generation += 1;
        fiber.meta.updated_at = now;
        debug!(fiber = %self.key, state = %start_at, "activated a start state");
        ctx.txn().update_fiber(fiber.clone());
        ctx.txn().create_activity(Activity {
            meta: ObjectMeta::new(activity_key, uid, now).with_owner(fiber_ref(&fiber)),
            spec: ActivitySpec {
                state: start_at,
                definition: Box::new(definition),
                input,
                variables: fiber.status.variables.clone(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                wait_until: None,
            },
        });
        Ok(())
    }

    /// Follow what a completed step recorded: its assignments join the frame's scope, then either the frame
    /// ends with the step's output or the step that runs next is activated.
    async fn complete_step(
        &self,
        ctx: &mut ReconcileCtx,
        mut fiber: Fiber,
        activity: Activity,
        output: Value,
        continuation: Continuation,
        assigned: Option<Map<String, Value>>,
    ) -> Result<(), ExecutionError> {
        // Merging is an overwrite, which makes reading a completed step twice a no-op.
        if let Some(assigned) = assigned {
            for (name, value) in assigned {
                debug!(fiber = %self.key, state = %activity.spec.state, variable = %name, "merged an assigned variable");
                fiber.status.variables.insert(name, value);
            }
        }
        let next = match continuation {
            Continuation::End(ending) => {
                fiber.status.state = match ending {
                    Ending::Succeed => {
                        info!(fiber = %self.key, "a fiber completed");
                        ExecutionState::Completed(Completion::Succeeded { output })
                    }
                    Ending::Fail { error, cause } => {
                        info!(fiber = %self.key, ?error, "a fiber ended as a failure");
                        ExecutionState::Completed(Completion::Failed { error, cause })
                    }
                };
                fiber.status.current_activity = None;
                fiber.meta.generation += 1;
                fiber.meta.updated_at = ctx.now();
                ctx.txn().update_fiber(fiber);
                return Ok(());
            }
            Continuation::Next(next) => next,
        };
        let definition = match machine::resolve_machine(ctx, &fiber).await {
            Ok(Some(machine)) => match machine.states.get(&next) {
                Some(state) => state.clone(),
                None => {
                    return self
                        .terminate_fiber(
                            ctx,
                            fiber,
                            Termination::inconsistent(format!(
                                "the compiled state {next} is not defined"
                            )),
                        )
                        .await;
                }
            },
            // An owner on the chain is leaving: its mark is about to reach this frame as well.
            Ok(None) => return Ok(()),
            Err(MachineError::Storage(error)) => return Err(error),
            Err(MachineError::Inconsistent(reason)) => {
                return self
                    .terminate_fiber(ctx, fiber, Termination::inconsistent(reason))
                    .await;
            }
        };
        // A revisited state is a fresh activation with its own identity: loops are part of a definition, so
        // the frame never looks for a step that already exists at the successor's address.
        let now = ctx.now();
        let uid = ctx.next_uid();
        let successor_key = ObjectKey::new(
            ObjectKind::Activity,
            ObjectName::generated_sequence(fiber.spec.execution.name.base(), ctx.next_sequence()),
        );
        let activity_ref = ObjectRef {
            kind: ObjectKind::Activity,
            name: successor_key.name.clone(),
            uid,
        };
        // The scope the frame now holds and the pointer to the next step travel with the step's creation:
        // the child's snapshot cannot outlive a crash that lost the frame's scope.
        fiber.status.current_activity = Some(activity_ref);
        fiber.meta.generation += 1;
        fiber.meta.updated_at = now;
        debug!(fiber = %self.key, from = %activity.spec.state, to = %next, "followed a state transition");
        ctx.txn().update_fiber(fiber.clone());
        ctx.txn().create_activity(Activity {
            meta: ObjectMeta::new(successor_key, uid, now).with_owner(fiber_ref(&fiber)),
            spec: ActivitySpec {
                state: next,
                definition: Box::new(definition),
                input: output,
                variables: fiber.status.variables.clone(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                wait_until: None,
            },
        });
        Ok(())
    }

    /// Converge a frame under a stop: ask every step it owns that is still running to stop with the same
    /// cause, and end the frame once none of them are still running.
    ///
    /// The frame never writes its children's state itself. It records the cause on the child's `spec`; the
    /// child's own reconcile settles it, and the child's change is what wakes this task to look again — so
    /// both halves of the stop are on the log, and a crash between them replays the half that is missing.
    async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx,
        mut fiber: Fiber,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        let running: Vec<Activity> = owned_activities(ctx, &fiber)
            .await?
            .into_iter()
            .filter(|activity| {
                matches!(
                    activity.status.state,
                    ActivityState::Running
                        | ActivityState::Cancelling
                        | ActivityState::Terminating { .. }
                )
            })
            .collect();
        if running.is_empty() {
            if !fiber.status.state.is_terminal() {
                info!(fiber = %self.key, ?cause, "a fiber reached the end of its stop");
                fiber.status.state = match cause {
                    StopCause::Cancel => ExecutionState::Cancelled,
                    StopCause::Terminate(termination) => ExecutionState::Terminated { termination },
                };
                fiber.status.current_activity = None;
                fiber.meta.generation += 1;
                fiber.meta.updated_at = ctx.now();
                ctx.txn().update_fiber(fiber);
            }
            return Ok(());
        }
        let stopping = match &cause {
            StopCause::Cancel => ExecutionState::Cancelling,
            StopCause::Terminate(termination) => ExecutionState::Terminating {
                termination: termination.clone(),
            },
        };
        for mut activity in running {
            if activity.spec.stop.is_some() {
                // Its own reconcile will record the end; that event wakes this task to look again.
                debug!(fiber = %self.key, activity = %activity.meta.key(), "waiting for a stopped activity to settle");
                continue;
            }
            activity.spec.stop = Some(cause.clone());
            activity.meta.generation += 1;
            activity.meta.updated_at = ctx.now();
            info!(fiber = %self.key, activity = %activity.meta.key(), "asked an activity to stop");
            ctx.txn().update_activity(activity);
        }
        if fiber.status.state != stopping {
            info!(fiber = %self.key, ?stopping, "a fiber is stopping");
            fiber.status.state = stopping;
            fiber.meta.generation += 1;
            fiber.meta.updated_at = ctx.now();
            ctx.txn().update_fiber(fiber);
        }
        Ok(())
    }

    /// Decide the frame cannot go on: record the termination it implies and carry out the stop, so the
    /// steps still running are ended before the frame settles `Terminated`.
    async fn terminate_fiber(
        &self,
        ctx: &mut ReconcileCtx,
        fiber: Fiber,
        termination: Termination,
    ) -> Result<(), ExecutionError> {
        info!(fiber = %self.key, code = ?termination.code, reason = %termination.reason, "a fiber is terminating itself");
        self.reconcile_stop(ctx, fiber, StopCause::Terminate(termination))
            .await
    }

    /// Converge a marked frame towards deletion: mark every step it owns, and remove the frame itself once
    /// none are left.
    ///
    /// The frame never removes its children. A marked Activity is removed by the Activity's own reconciler,
    /// and the `Deleted` event that follows is what brings this task back to look again.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx,
        fiber: Fiber,
    ) -> Result<(), ExecutionError> {
        let owned = owned_activities(ctx, &fiber).await?;
        if owned.is_empty() {
            info!(fiber = %self.key, "a fiber was removed");
            ctx.txn().delete_fiber(fiber);
            return Ok(());
        }
        for mut activity in owned {
            if activity.meta.deletion_timestamp.is_some() {
                // Its own reconciler will remove it; that event wakes this task to look again.
                debug!(fiber = %self.key, activity = %activity.meta.key(), "waiting for a marked activity to be removed");
                continue;
            }
            let now = ctx.now();
            activity.meta.deletion_timestamp = Some(now);
            activity.meta.generation += 1;
            activity.meta.updated_at = now;
            info!(fiber = %self.key, activity = %activity.meta.key(), "marked an activity for deletion");
            ctx.txn().update_activity(activity);
        }
        Ok(())
    }
}

/// The stop this frame is under: the owner's request wins over the termination the frame is ending by,
/// because the owner is the one that settles the subtree's outcome.
fn stop_cause(fiber: &Fiber) -> Option<StopCause> {
    fiber
        .spec
        .stop
        .clone()
        .or_else(|| match &fiber.status.state {
            ExecutionState::Terminating { termination } => {
                Some(StopCause::Terminate(termination.clone()))
            }
            _ => None,
        })
}

/// The reference a step records as its owner.
fn fiber_ref(fiber: &Fiber) -> ObjectRef {
    ObjectRef {
        kind: ObjectKind::Fiber,
        name: fiber.meta.name.clone(),
        uid: fiber.meta.uid,
    }
}

/// Every Activity this frame owns, addressed by the frame's own reference so a recreated frame's children
/// are not taken for this one's.
async fn owned_activities(
    ctx: &mut ReconcileCtx,
    fiber: &Fiber,
) -> Result<Vec<Activity>, ExecutionError> {
    Ok(ctx
        .txn()
        .list_activities()
        .await?
        .into_iter()
        .filter(|activity| {
            activity.meta.owner.as_ref().is_some_and(|owner| {
                owner.kind == ObjectKind::Fiber
                    && owner.name == fiber.meta.name
                    && owner.uid == fiber.meta.uid
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Map, Value, json};

    use super::*;

    use crate::runtime::deps::Deps;
    use crate::runtime::runnable_task::RunnableTask;
    use crate::runtime::scheduler::Scheduler;
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{
        ActivityState, Batch, Completion, Continuation, Execution, ExecutionSpec, ExecutionState,
        ExecutionStatus, FiberSpec, FiberStatus, FlowVersion, GeneratedSuffix, ObjectName,
        ObjectUid,
    };
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;

    /// A Pass that ends the run.
    const PASS_END: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

    async fn stage(task: &dyn Task, deps: &Deps) -> Batch {
        let mut ctx = ReconcileCtx::new(deps);
        task.reconcile(&mut ctx)
            .await
            .expect("the reconcile succeeds");
        ctx.into_batch()
    }

    fn name(value: &str) -> ObjectName {
        ObjectName::new(value).expect("the fixture name is valid")
    }

    /// A stable uid for a fixture name: distinct fixtures need distinct incarnations, and the tests never
    /// care what the number is.
    fn sequence(value: &str) -> u64 {
        value.bytes().fold(0, |hash: u64, byte| {
            hash.wrapping_mul(31).wrapping_add(u64::from(byte))
        })
    }

    fn uid(value: &str) -> ObjectUid {
        ObjectUid::from(u128::from(sequence(value)))
    }

    fn path(state: &str) -> spica_asl::StatePath {
        spica_asl::StatePath::root().state(state)
    }

    /// A compiled state with the leaf `state`, enough for a fixture Activity that is not reconciled as a
    /// particular kind.
    fn compiled_state(state: &str) -> spica_asl::CompiledState {
        let definition = json!({
            "StartAt": state,
            "States": { state: { "Type": "Pass", "End": true } }
        })
        .to_string();
        let machine: spica_asl::StateMachine =
            serde_json::from_str(&definition).expect("the fixture definition parses");
        let compiled = machine.compile().expect("the fixture definition compiles");
        compiled
            .states
            .get(&path(state))
            .cloned()
            .expect("the fixture state is compiled")
    }

    /// A version of `flow` owned by it, the shape a publish leaves behind.
    fn version(flow: &str, definition: &str) -> FlowVersion {
        let flow = name(flow);
        FlowVersion::new(
            ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::FlowVersion,
                    ObjectName::generated_version(flow.base(), 1),
                ),
                uid(&format!("uid-{flow}.v1")),
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Flow,
                name: flow.clone(),
                uid: uid(&format!("uid-{flow}")),
            }),
            1,
            definition,
        )
        .expect("the fixture definition compiles")
    }

    fn execution(version: &FlowVersion, input: Value) -> Execution {
        Execution {
            meta: ObjectMeta::new(
                ObjectKey::new(ObjectKind::Execution, name("run-1")),
                uid("uid-run-1"),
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
    fn fiber(run: &Execution) -> Fiber {
        Fiber {
            meta: ObjectMeta::new(
                ObjectKey::new(ObjectKind::Fiber, run.meta.name.clone()),
                ObjectUid::from(4u128),
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Execution,
                name: run.meta.name.clone(),
                uid: run.meta.uid,
            }),
            spec: FiberSpec::root(ObjectRef {
                kind: ObjectKind::Execution,
                name: run.meta.name.clone(),
                uid: run.meta.uid,
            }),
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        }
    }

    /// A step of `frame` in `state`, with the input the run started with.
    fn step(frame: &Fiber, state: &str, status: ActivityState) -> Activity {
        let uid = uid(&format!("uid-{}-{state}", frame.meta.uid));
        let sequence = sequence(&format!("sequence-{}-{state}", frame.meta.uid));
        Activity {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Activity,
                    ObjectName::generated_sequence(frame.spec.execution.name.base(), sequence),
                ),
                uid,
                100,
            )
            .with_owner(fiber_ref(frame)),
            spec: ActivitySpec {
                state: path(state),
                definition: Box::new(compiled_state(state)),
                input: json!({}),
                variables: frame.status.variables.clone(),
                stop: None,
            },
            status: ActivityStatus {
                state: status,
                wait_until: None,
            },
        }
    }

    fn running_step(frame: &Fiber, state: &str) -> Activity {
        step(frame, state, ActivityState::Running)
    }

    fn cancelling_step(frame: &Fiber, state: &str) -> Activity {
        step(frame, state, ActivityState::Cancelling)
    }

    fn completed_step(
        frame: &Fiber,
        state: &str,
        output: Value,
        continuation: Continuation,
        assigned: Option<Map<String, Value>>,
    ) -> Activity {
        step(
            frame,
            state,
            ActivityState::Completed {
                output,
                continuation,
                assigned,
            },
        )
    }

    fn terminated_step(frame: &Fiber, state: &str, reason: &str) -> Activity {
        step(
            frame,
            state,
            ActivityState::Terminated {
                termination: Termination::inconsistent(reason),
            },
        )
    }

    /// Point `frame` at `step`, the way a previous look would have.
    fn pointed_at(mut frame: Fiber, step: &Activity) -> Fiber {
        frame.status.current_activity = Some(ObjectRef {
            kind: ObjectKind::Activity,
            name: step.meta.name.clone(),
            uid: step.meta.uid,
        });
        frame
    }

    /// A projection holding one version, one run, its frame and the steps the test starts from.
    async fn seeded(
        version: &FlowVersion,
        run: &Execution,
        frame: &Fiber,
        activities: Vec<Activity>,
    ) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(frame.clone());
        for activity in activities {
            txn.create_activity(activity);
        }
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        Deps::new(storage)
    }

    fn reconcile(frame: &Fiber) -> FiberReconciler {
        FiberReconciler {
            key: frame.meta.key(),
        }
    }

    /// An enqueuer over seams nothing here reaches through, plus the queue the work it raises lands in.
    fn queue() -> (Enqueuer, async_channel::Receiver<RunnableTask>) {
        let (scheduler, runnable_tasks) = Scheduler::new(
            Deps::new(Arc::new(InMemoryStorage::default())),
            Arc::new(InMemoryLogStream::default()),
        );
        (Enqueuer::new(scheduler), runnable_tasks)
    }

    fn queued(runnable_tasks: &async_channel::Receiver<RunnableTask>) -> Option<ObjectKey> {
        runnable_tasks
            .try_recv()
            .ok()
            .map(|runnable| runnable.key().clone())
    }

    /// A frame that has not started activates its `StartAt` step, owned by this frame's incarnation and
    /// started with the run's own input — the frame's pointer and the step land in one batch.
    #[tokio::test]
    async fn an_unstarted_fiber_activates_its_start_state_with_the_run_input() {
        let version = version("orders", PASS_END);
        let mut run = execution(&version, json!({"order": "a"}));
        run.meta.name = name("run-1");
        let frame = fiber(&run);
        let deps = seeded(&version, &run, &frame, Vec::new()).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the pointer and the step are one entry");
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the frame's pointer comes first");
        };
        let Object::Activity(activity) = &events[1].object else {
            panic!("the step follows its pointer");
        };
        assert_eq!(
            updated.status.current_activity.as_ref(),
            Some(&ObjectRef {
                kind: ObjectKind::Activity,
                name: activity.meta.name.clone(),
                uid: activity.meta.uid,
            }),
            "the frame waits on the step it created"
        );
        assert_eq!(updated.meta.generation, 2, "the activation moved it once");
        assert_eq!(activity.meta.name.base(), run.meta.name.base());
        assert_eq!(
            activity.meta.name.suffix(),
            Some(GeneratedSuffix::Sequence(1)),
            "the generated-name sequence allocates the suffix independently"
        );
        assert_eq!(activity.meta.uid.to_string().len(), 26, "the uid is a ULID");
        assert_eq!(activity.spec.state, path("Init"));
        assert_eq!(activity.status.state, ActivityState::Running);
        assert_eq!(activity.spec.input, json!({"order": "a"}));
        let owner = activity
            .meta
            .owner
            .as_ref()
            .expect("the activity names its frame");
        assert_eq!(owner.kind, ObjectKind::Fiber);
        assert_eq!(
            owner.uid, frame.meta.uid,
            "the owner is this frame's incarnation"
        );
    }

    /// A completed step that ends the definition ends the frame, which carries its output: the run reads the
    /// result back rather than deriving one.
    #[tokio::test]
    async fn a_completed_step_completes_the_fiber_with_its_output() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({"order": "a"}));
        let done = completed_step(
            &fiber(&run),
            "Init",
            json!({"total": 3}),
            Continuation::End(Ending::Succeed),
            None,
        );
        let frame = pointed_at(fiber(&run), &done);
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the frame's outcome is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            updated.status.state,
            ExecutionState::Completed(Completion::Succeeded {
                output: json!({"total": 3}),
            })
        );
        assert_eq!(updated.status.current_activity, None);
        assert_eq!(updated.meta.generation, 2, "the completion moved it once");
    }

    /// A completed step that names `Next` does not end the frame: the next step is activated with what the
    /// completed one produced, and the frame points at it.
    #[tokio::test]
    async fn a_completed_step_with_next_activates_the_next_step_with_its_output() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({"order": "a"}));
        let done = completed_step(
            &fiber(&run),
            "Init",
            json!({"order": "a"}),
            Continuation::Next(path("After")),
            None,
        );
        let frame = pointed_at(fiber(&run), &done);
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the pointer and the step are one entry");
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the frame's pointer comes first");
        };
        let Object::Activity(activity) = &events[1].object else {
            panic!("the step follows its pointer");
        };
        assert_eq!(
            updated.status.current_activity.as_ref(),
            Some(&ObjectRef {
                kind: ObjectKind::Activity,
                name: activity.meta.name.clone(),
                uid: activity.meta.uid,
            }),
            "the frame waits on the next step"
        );
        assert_eq!(activity.meta.name.base(), run.meta.name.base());
        assert!(matches!(
            activity.meta.name.suffix(),
            Some(GeneratedSuffix::Sequence(_))
        ));
        assert_eq!(activity.spec.state, path("After"));
        assert_eq!(
            activity.spec.input,
            json!({"order": "a"}),
            "the next state receives the previous output"
        );
        assert_eq!(activity.status.state, ActivityState::Running);
    }

    /// What a completed step assigned joins the frame's scope before the next step is activated, and both
    /// writes ride the same batch.
    #[tokio::test]
    async fn an_assignment_is_merged_into_the_fiber_before_the_next_step_activates() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({"order": "a"}));
        let mut assigned = Map::new();
        assigned.insert("memo".to_string(), json!("a-memo"));
        let done = completed_step(
            &fiber(&run),
            "Init",
            json!({"order": "a"}),
            Continuation::Next(path("After")),
            Some(assigned),
        );
        let frame = pointed_at(fiber(&run), &done);
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the frame's scope and the next step are written together"
        );
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the first entry carries the Fiber");
        };
        assert_eq!(
            updated.status.variables.get("memo"),
            Some(&json!("a-memo")),
            "the frame keeps what the step assigned"
        );
        let Object::Activity(activity) = &events[1].object else {
            panic!("the second entry carries the Activity");
        };
        assert_eq!(activity.spec.state, path("After"));
        assert_eq!(
            activity.spec.variables.get("memo"),
            Some(&json!("a-memo")),
            "the next step enters with the merged scope"
        );
    }

    /// A completed chain ends with the last step's output — read straight from where the frame points,
    /// without re-walking the states that produced it.
    #[tokio::test]
    async fn a_completed_chain_completes_the_fiber_with_the_last_output() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({"order": "a"}));
        let after = completed_step(
            &fiber(&run),
            "After",
            json!({"memo": "a-done"}),
            Continuation::End(Ending::Succeed),
            None,
        );
        let frame = pointed_at(fiber(&run), &after);
        let deps = seeded(&version, &run, &frame, vec![after]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the frame's outcome is one entry");
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            updated.status.state,
            ExecutionState::Completed(Completion::Succeeded {
                output: json!({"memo": "a-done"}),
            })
        );
    }

    /// A `Next` back to an earlier state is a revisit, not a dead end: the frame activates a fresh step
    /// whose address is new, so the earlier activation keeps its own identity.
    #[tokio::test]
    async fn a_run_that_returns_to_a_state_activates_it_again() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","Next":"Init"}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({}));
        let init = completed_step(
            &fiber(&run),
            "Init",
            json!({}),
            Continuation::End(Ending::Succeed),
            None,
        );
        let after = completed_step(
            &fiber(&run),
            "After",
            json!({}),
            Continuation::Next(path("Init")),
            None,
        );
        let frame = pointed_at(fiber(&run), &after);
        let deps = seeded(&version, &run, &frame, vec![init.clone(), after]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the pointer and the step it names");
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the first entry carries the Fiber");
        };
        let Object::Activity(revisit) = &events[1].object else {
            panic!("the second entry carries the new Activity");
        };
        assert_eq!(revisit.spec.state, path("Init"));
        assert_eq!(updated.status.state, ExecutionState::Running);
        assert_ne!(
            revisit.meta.key(),
            init.meta.key(),
            "a revisit is a new activation, not the one that already ran"
        );
        assert_eq!(revisit.meta.name.base(), run.meta.name.base());
        assert!(
            matches!(
                revisit.meta.name.suffix(),
                Some(GeneratedSuffix::Sequence(_))
            ),
            "the address comes from the generated-name sequence"
        );
        assert_eq!(
            updated.status.current_activity,
            Some(ObjectRef {
                kind: ObjectKind::Activity,
                name: revisit.meta.name.clone(),
                uid: revisit.meta.uid,
            }),
            "the frame points at the revisit"
        );
    }

    /// A step that ends as a failure completes the frame as a failure: the error and cause it declared are
    /// what the caller reads, and the run copies them rather than learning of a failure some other way.
    #[tokio::test]
    async fn a_step_that_ends_as_a_failure_completes_the_fiber_with_its_error() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let failed = completed_step(
            &fiber(&run),
            "Init",
            serde_json::Value::Null,
            Continuation::End(Ending::Fail {
                error: Some("ErrorA".to_string()),
                cause: Some("the response was invalid".to_string()),
            }),
            None,
        );
        let frame = pointed_at(fiber(&run), &failed);
        let deps = seeded(&version, &run, &frame, vec![failed]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let Object::Fiber(updated) = &batch.events()[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            updated.status.state,
            ExecutionState::Completed(Completion::Failed {
                error: Some("ErrorA".to_string()),
                cause: Some("the response was invalid".to_string()),
            })
        );
    }

    /// A step that is still running means the frame has nothing to write: waiting is not a change.
    #[tokio::test]
    async fn a_running_step_leaves_the_fiber_alone() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let waiting = running_step(&fiber(&run), "Init");
        let frame = pointed_at(fiber(&run), &waiting);
        let deps = seeded(&version, &run, &frame, vec![waiting]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a waiting frame must not append an entry"
        );
    }

    /// The uid in the reference is what keeps a recreated version from being followed: the name still
    /// resolves, but it is not the incarnation this run was pinned to.
    #[tokio::test]
    async fn a_pinned_version_that_was_recreated_terminates_the_fiber() {
        let version = version("orders", PASS_END);
        let mut run = execution(&version, json!({}));
        run.spec.flow_version.uid = uid("uid-stale");
        let frame = fiber(&run);
        let deps = seeded(&version, &run, &frame, Vec::new()).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let Object::Fiber(updated) = &batch.events()[0].object else {
            panic!("the entry carries the Fiber");
        };
        let ExecutionState::Terminated { termination } = &updated.status.state else {
            panic!("the frame was terminated: {:?}", updated.status.state);
        };
        assert!(
            termination.reason.contains("recreated"),
            "the reason names the stale pin: {}",
            termination.reason
        );
    }

    /// A frame whose run is gone cannot act, and saying so terminates the frame rather than hanging it.
    #[tokio::test]
    async fn a_fiber_whose_run_is_gone_is_terminated() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let frame = fiber(&run);
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_fiber(frame.clone());
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");

        let batch = stage(&reconcile(&frame), &Deps::new(storage)).await;

        let Object::Fiber(updated) = &batch.events()[0].object else {
            panic!("the entry carries the Fiber");
        };
        let ExecutionState::Terminated { termination } = &updated.status.state else {
            panic!("the frame was terminated: {:?}", updated.status.state);
        };
        assert!(
            termination.reason.contains("no longer exists"),
            "the reason names the missing run: {}",
            termination.reason
        );
    }

    /// A pointer to a step that is not there terminates the frame: nothing can reach the outcome it waits
    /// for.
    #[tokio::test]
    async fn a_fiber_pointing_at_a_missing_step_is_terminated() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let frame = pointed_at(fiber(&run), &running_step(&fiber(&run), "Init"));
        let deps = seeded(&version, &run, &frame, Vec::new()).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let Object::Fiber(updated) = &batch.events()[0].object else {
            panic!("the entry carries the Fiber");
        };
        let ExecutionState::Terminated { termination } = &updated.status.state else {
            panic!("the frame was terminated: {:?}", updated.status.state);
        };
        assert!(
            termination.reason.contains("no longer exists"),
            "the reason names the missing step: {}",
            termination.reason
        );
    }

    /// A cancelling frame enters `Cancelling` and, in the same batch, marks the step that is still running:
    /// the frame never writes the step's state, so the mark is the whole of its request.
    #[tokio::test]
    async fn a_cancelling_fiber_marks_the_running_step_and_enters_cancelling() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let running = running_step(&fiber(&run), "Init");
        let mut frame = pointed_at(fiber(&run), &running);
        frame.spec.stop = Some(StopCause::Cancel);
        let deps = seeded(&version, &run, &frame, vec![running]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the step's mark and the frame's state, one batch"
        );
        let Object::Activity(marked) = &events[0].object else {
            panic!("the activity comes first");
        };
        assert_eq!(
            marked.spec.stop,
            Some(StopCause::Cancel),
            "the step is asked to stop"
        );
        assert_eq!(
            marked.status.state,
            ActivityState::Running,
            "the step ends itself"
        );
        let Object::Fiber(updated) = &events[1].object else {
            panic!("the frame's state follows");
        };
        assert_eq!(updated.status.state, ExecutionState::Cancelling);
        assert_eq!(updated.meta.generation, 2, "the state moved it once");
    }

    /// With nothing still running, the frame ends `Cancelled` — that is the whole process's last step.
    #[tokio::test]
    async fn a_cancelling_fiber_with_no_running_step_ends_cancelled() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let done = completed_step(
            &fiber(&run),
            "Init",
            json!({}),
            Continuation::End(Ending::Succeed),
            None,
        );
        let mut frame = pointed_at(fiber(&run), &done);
        frame.spec.stop = Some(StopCause::Cancel);
        frame.status.state = ExecutionState::Cancelling;
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "ending the frame is one entry");
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(updated.status.state, ExecutionState::Cancelled);
        assert_eq!(updated.meta.generation, 2, "the end moved it once");
    }

    /// A step that was already asked to stop holds the frame back: the step's own end is what wakes the
    /// frame to finish, so the frame must not move a second time.
    #[tokio::test]
    async fn a_cancelling_fiber_waits_for_a_marked_step() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut waiting = running_step(&fiber(&run), "Init");
        waiting.spec.stop = Some(StopCause::Cancel);
        let mut frame = pointed_at(fiber(&run), &waiting);
        frame.spec.stop = Some(StopCause::Cancel);
        frame.status.state = ExecutionState::Cancelling;
        let deps = seeded(&version, &run, &frame, vec![waiting]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the step is already on its way out"
        );
    }

    /// A step that accepted the stop but has not recorded its end is still stopping, so the frame must not
    /// end before it: `Cancelling` is not an end.
    #[tokio::test]
    async fn a_cancelling_fiber_waits_for_a_cancelling_step() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut stopping = cancelling_step(&fiber(&run), "Init");
        stopping.spec.stop = Some(StopCause::Cancel);
        let mut frame = pointed_at(fiber(&run), &stopping);
        frame.spec.stop = Some(StopCause::Cancel);
        frame.status.state = ExecutionState::Cancelling;
        let deps = seeded(&version, &run, &frame, vec![stopping]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the frame ends only once its step has recorded an end"
        );
    }

    /// A step the engine had to terminate makes the frame terminate as well: it enters `Terminating` and asks
    /// the steps still running to stop under the same cause, so the verdict reaches every branch.
    #[tokio::test]
    async fn a_terminating_fiber_marks_the_running_step_and_enters_terminating() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let failed = terminated_step(&fiber(&run), "Init", "the state is a Task");
        let other = running_step(&fiber(&run), "Other");
        let frame = pointed_at(fiber(&run), &failed);
        let deps = seeded(&version, &run, &frame, vec![failed, other]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the sibling's stop and the frame's state, one batch"
        );
        let Object::Activity(marked) = &events[0].object else {
            panic!("the sibling comes first");
        };
        assert_eq!(
            marked.spec.stop,
            Some(StopCause::Terminate(Termination::inconsistent(
                "the state is a Task"
            ))),
            "the sibling stops under the same cause"
        );
        let Object::Fiber(updated) = &events[1].object else {
            panic!("the frame's state follows");
        };
        assert_eq!(
            updated.status.state,
            ExecutionState::Terminating {
                termination: Termination::inconsistent("the state is a Task")
            },
            "the verdict travels with the stop it implies"
        );
    }

    /// A termination recorded by an earlier look is still known on the next one: once nothing it owns is
    /// running, the frame settles `Terminated` from the verdict on the row, though the owner asked for no
    /// stop.
    #[tokio::test]
    async fn a_fiber_settles_a_termination_recorded_by_a_previous_look() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let stopped = terminated_step(&fiber(&run), "Init", "the state is a Task");
        let mut frame = pointed_at(fiber(&run), &stopped);
        frame.status.state = ExecutionState::Terminating {
            termination: Termination::inconsistent("the state is a Task"),
        };
        let deps = seeded(&version, &run, &frame, vec![stopped]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "settling the frame is one entry");
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            updated.status.state,
            ExecutionState::Terminated {
                termination: Termination::inconsistent("the state is a Task")
            },
            "the verdict settles into the termination"
        );
    }

    /// A stop the owner asked for wins over a termination the frame was carrying out: the frame settles on
    /// the owner's cause and drops the verdict, so a user cancel ends the run cancelled.
    #[tokio::test]
    async fn an_owners_cancel_wins_over_a_pending_termination() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let stopped = terminated_step(&fiber(&run), "Init", "the state is a Task");
        let mut frame = pointed_at(fiber(&run), &stopped);
        frame.spec.stop = Some(StopCause::Cancel);
        frame.status.state = ExecutionState::Terminating {
            termination: Termination::inconsistent("the state is a Task"),
        };
        let deps = seeded(&version, &run, &frame, vec![stopped]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let Object::Fiber(updated) = &batch.events()[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(updated.status.state, ExecutionState::Cancelled);
    }

    /// A marked frame marks the step it owns and stops there, even when the step already finished: removal
    /// belongs to the object itself, and the step's removal is what wakes the frame again.
    #[tokio::test]
    async fn a_marked_fiber_marks_the_step_it_owns() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let done = completed_step(
            &fiber(&run),
            "Init",
            json!({}),
            Continuation::End(Ending::Succeed),
            None,
        );
        let mut frame = pointed_at(fiber(&run), &done);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        frame.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "marking the step is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(activity.meta.deletion_timestamp.is_some());
        assert_eq!(activity.meta.generation, 2, "the mark moved it once");
    }

    /// A step that is already marked holds the frame back: the step's own removal is what wakes the frame to
    /// remove itself.
    #[tokio::test]
    async fn a_marked_fiber_waits_for_a_marked_step() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut waiting = running_step(&fiber(&run), "Init");
        waiting.meta.deletion_timestamp = Some(150);
        let mut frame = pointed_at(fiber(&run), &waiting);
        frame.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, vec![waiting]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the step is already on its way out"
        );
    }

    /// With nothing left that the frame owns, the frame removes itself — the last entry before its run does.
    #[tokio::test]
    async fn a_marked_fiber_with_no_step_removes_itself() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut frame = fiber(&run);
        frame.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, Vec::new()).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
        let Object::Fiber(removed) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(removed.meta.deletion_timestamp, Some(200));
    }

    /// A step that belongs to another incarnation is not this frame's to wait for: it can remove itself
    /// without touching a row it never owned.
    #[tokio::test]
    async fn a_marked_fiber_removes_itself_when_nothing_owned_is_left() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut foreign = running_step(&fiber(&run), "Init");
        foreign
            .meta
            .owner
            .as_mut()
            .expect("the fixture names an owner")
            .uid = uid("uid-other");
        let mut frame = fiber(&run);
        frame.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &frame, vec![foreign]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
    }

    /// A marked frame raises its reconciler even after it ended: the state no longer says whether work is
    /// left, and removing the frame is still work.
    #[test]
    fn a_marked_terminal_fiber_raises_its_reconciler() {
        let (queue, runnable_tasks) = queue();
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        frame.meta.deletion_timestamp = Some(200);

        FiberTaskDispatcher.changed(&Event::modified(frame.clone()), &queue);

        assert_eq!(queued(&runnable_tasks), Some(frame.meta.key()));
    }

    /// The frame's own removal raises nothing: it can no longer be read, and it owns nothing that could be.
    #[test]
    fn a_removed_fiber_raises_nothing() {
        let (queue, runnable_tasks) = queue();
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));

        FiberTaskDispatcher.changed(&Event::deleted(fiber(&run)), &queue);

        assert!(queued(&runnable_tasks).is_none());
    }

    /// A step's change wakes the frame that owns it, and a step's removal does too — that event is how a
    /// marked frame learns its last child is gone.
    #[test]
    fn a_step_event_wakes_its_fiber() {
        let (enqueuer, runnable_tasks) = queue();
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let frame = fiber(&run);
        let done = completed_step(
            &frame,
            "Init",
            json!({}),
            Continuation::End(Ending::Succeed),
            None,
        );

        FiberTaskDispatcher.changed(&Event::modified(done.clone()), &enqueuer);
        assert_eq!(queued(&runnable_tasks), Some(frame.meta.key()));

        // The first job still holds the frame, so the removal is asked of a scheduler that has nothing else
        // waiting on this object.
        let (second, second_jobs) = queue();
        FiberTaskDispatcher.changed(&Event::deleted(done), &second);
        assert_eq!(queued(&second_jobs), Some(frame.meta.key()));
    }

    /// A child frame opened by a Map runs the state's `ItemProcessor`, and starts from its own item rather
    /// than the run's input: the same activation path serves a run and an item.
    #[tokio::test]
    async fn a_child_frame_activates_the_item_processor_with_its_item() {
        let definition = r#"{"StartAt":"Each","States":{
            "Each":{"Type":"Map","Items":[{"n":0}],
                "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
                "End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({"order": "a"}));
        let root = fiber(&run);
        let each = running_step(&root, "Each");
        let child_uid = ObjectUid::from(9u128);
        let child = Fiber {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Fiber,
                    ObjectName::generated_sequence(run.meta.name.base(), 9),
                ),
                child_uid,
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Activity,
                name: each.meta.name.clone(),
                uid: each.meta.uid,
            }),
            spec: FiberSpec {
                execution: ObjectRef {
                    kind: ObjectKind::Execution,
                    name: run.meta.name.clone(),
                    uid: run.meta.uid,
                },
                input: Some(json!({"n": 0})),
                slot: Some(0),
                start_at: Some(path("Each").item_processor().state("Work")),
                stop: None,
            },
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        };
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(root.clone());
        txn.create_activity(each.clone());
        txn.create_fiber(child.clone());
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        let deps = Deps::new(storage);

        let batch = stage(&reconcile(&child), &deps).await;

        let Object::Activity(activity) = &batch.events()[1].object else {
            panic!("the step follows its pointer");
        };
        assert_eq!(
            activity.spec.state,
            path("Each").item_processor().state("Work")
        );
        assert_eq!(
            activity.spec.input,
            json!({"n": 0}),
            "the child starts from its item, not from the run's input"
        );
        assert_eq!(
            activity.meta.owner.as_ref(),
            Some(&ObjectRef {
                kind: ObjectKind::Fiber,
                name: child.meta.name.clone(),
                uid: child_uid,
            }),
            "the step belongs to the child frame"
        );
    }

    /// A child frame opened by a Parallel runs the branch its slot names, starting from the input the
    /// state opened it with.
    #[tokio::test]
    async fn a_child_frame_activates_the_parallel_branch_its_slot_names() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel","Branches":[
                {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
                {"StartAt":"B","States":{"B":{"Type":"Pass","End":true}}}
            ],"End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({"order": "a"}));
        let root = fiber(&run);
        let fan = running_step(&root, "Fan");
        let child = child_frame(
            &run,
            &fan,
            1,
            json!({"order": "a"}),
            Some(path("Fan").branch(1).state("B")),
        );
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(root.clone());
        txn.create_activity(fan.clone());
        txn.create_fiber(child.clone());
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        let deps = Deps::new(storage);

        let batch = stage(&reconcile(&child), &deps).await;

        let Object::Activity(activity) = &batch.events()[1].object else {
            panic!("the step follows its pointer");
        };
        assert_eq!(
            activity.spec.state,
            path("Fan").branch(1).state("B"),
            "the slot names the second branch's StartAt"
        );
        assert_eq!(
            activity.spec.input,
            json!({"order": "a"}),
            "the branch starts from the input the state opened it with"
        );
        assert_eq!(
            activity.meta.owner.as_ref(),
            Some(&ObjectRef {
                kind: ObjectKind::Fiber,
                name: child.meta.name.clone(),
                uid: child.meta.uid,
            }),
            "the step belongs to the child frame"
        );
    }

    /// A branch frame whose slot is past the Parallel's branches cannot be resolved, so the frame is
    /// terminated rather than run as some other branch.
    #[tokio::test]
    async fn a_child_frame_outside_the_parallel_branches_terminates_the_fiber() {
        let definition = r#"{"StartAt":"Fan","States":{
            "Fan":{"Type":"Parallel","Branches":[
                {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}
            ],"End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({}));
        let root = fiber(&run);
        let fan = running_step(&root, "Fan");
        let child = child_frame(
            &run,
            &fan,
            2,
            json!({}),
            Some(path("Fan").branch(2).state("Missing")),
        );
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(root.clone());
        txn.create_activity(fan.clone());
        txn.create_fiber(child.clone());
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        let deps = Deps::new(storage);

        let batch = stage(&reconcile(&child), &deps).await;

        let Object::Fiber(updated) = &batch.events()[0].object else {
            panic!("the entry carries the Fiber");
        };
        let ExecutionState::Terminated { termination } = &updated.status.state else {
            panic!("the frame was terminated: {:?}", updated.status.state);
        };
        assert!(
            termination.reason.contains("Branches/2"),
            "the reason names the branch: {}",
            termination.reason
        );
    }

    /// The frame a Map-or-Parallel step opened: owned by the step, carrying its slot.
    fn child_frame(
        run: &Execution,
        step: &Activity,
        slot: u64,
        input: Value,
        start_at: Option<spica_asl::StatePath>,
    ) -> Fiber {
        let uid = ObjectUid::from(u128::from(9 + slot));
        Fiber {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Fiber,
                    ObjectName::generated_sequence(run.meta.name.base(), 9 + slot),
                ),
                uid,
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Activity,
                name: step.meta.name.clone(),
                uid: step.meta.uid,
            }),
            spec: FiberSpec {
                execution: ObjectRef {
                    kind: ObjectKind::Execution,
                    name: run.meta.name.clone(),
                    uid: run.meta.uid,
                },
                input: Some(input),
                slot: Some(slot),
                start_at,
                stop: None,
            },
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        }
    }
}
