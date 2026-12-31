use async_trait::async_trait;
use serde_json::{Map, Value};
use tracing::{debug, error, info};

use spica_protocol::{
    Activity, ActivityKind, ActivitySpec, ActivityState, ActivityStatus, ChangeKind, Completion,
    Continuation, Ending, Event, ExecutionState, Fiber, Object, ObjectKey, ObjectKind, ObjectMeta,
    ObjectName, ObjectRef, StopCause, Termination,
};
use spica_storage::ActivityFilter;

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
            Object::Fiber(fiber) if event.kind != ChangeKind::Deleted => {
                queue.enqueue(Box::new(FiberReconciler {
                    key: fiber.meta.key(),
                }));
            }
            // A removed frame is gone from the projection and cannot be read.
            Object::Fiber(_) => {}
            // A step is run by the frame that owns it, so its outcome is read from there — and its removal,
            // in particular, is what tells the frame its last child is gone.
            Object::Activity(activity) => {
                queue.enqueue(Box::new(FiberReconciler {
                    key: ObjectKey::from(&activity.meta.owner),
                }));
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
            | Request::InternalWakeExecution { .. }
            | Request::InternalWakeActivity { .. }
            | Request::ClaimJob { .. }
            | Request::RenewJobClaim { .. }
            | Request::CompleteJob { .. }
            | Request::FailJob { .. }
            | Request::InternalWakeJob { .. } => false,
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

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(fiber) = ctx.txn().get_fiber(&self.key).await? else {
            return Ok(());
        };
        // A marked frame is finishing, whatever its state says: its job now is to leave.
        if fiber.meta.deletion_timestamp.is_some() {
            return self.reconcile_deletion(ctx, fiber).await;
        }
        // A stop recorded on the frame — by the run or by a look of the frame itself — ends activation and
        // converges on its children reaching their end.
        if let Some(cause) = fiber.spec.stop.clone() {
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
        ctx: &mut ReconcileCtx<'_>,
        fiber: Fiber,
    ) -> Result<(), ExecutionError> {
        let Some(current) = fiber.status.current_activity.clone() else {
            return self.start_fiber(ctx, fiber).await;
        };
        let activity_key = ObjectKey::from(&current);
        let Some(activity) = ctx.txn().get_activity(&activity_key).await? else {
            error!(
                fiber = %self.key,
                activity = %activity_key,
                uid = %current.uid(),
                "a fiber points at an activity that no longer exists"
            );
            return Ok(());
        };
        if activity.meta.uid != current.uid() {
            error!(
                fiber = %self.key,
                activity = %activity_key,
                expected_uid = %current.uid(),
                actual_uid = %activity.meta.uid,
                "a fiber points at an activity that was recreated after it was activated"
            );
            return Ok(());
        }
        match activity.status.state.clone() {
            // The step has not finished; its own change brings this task back. A stopping one is still
            // stopping, so the frame has nothing to read from it yet.
            ActivityState::Running
            | ActivityState::Completing { .. }
            | ActivityState::Cancelling
            | ActivityState::Terminating { .. } => Ok(()),
            ActivityState::Completed {
                output,
                continuation,
                assigned,
            } => {
                self.process_activity_completed(
                    ctx,
                    fiber,
                    activity,
                    output,
                    continuation,
                    assigned,
                )
                .await
            }
            // A step the engine had to stop ends the frame the same way: the verdict that could not let the
            // step go on cannot let the rest of the frame's work go on either.
            ActivityState::Terminated { termination } => {
                self.terminate_fiber(ctx, fiber, termination).await?;
                self.mark_consumed_activity(ctx, activity).await;
                Ok(())
            }
            // Unreachable while the frame itself is not stopping: a step only reaches this state by its own
            // reconcile after the frame marked it, and the frame's cause routes above.
            ActivityState::Cancelled => Ok(()),
        }
    }

    /// Activate `StartAt` for a frame that has not started yet, with the input the frame starts from and the
    /// scope it holds.
    async fn start_fiber(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut fiber: Fiber,
    ) -> Result<(), ExecutionError> {
        let resolved = match machine::resolve_machine(ctx, &fiber).await {
            Ok(resolved) => resolved,
            Err(MachineError::Storage(error)) => return Err(error),
            Err(MachineError::Inconsistent(reason)) => {
                return self
                    .terminate_fiber(ctx, fiber, Termination::inconsistent(reason))
                    .await;
            }
        };
        let machine::ResolvedMachine { execution, machine } = resolved;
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
            ObjectName::generated_sequence(fiber.spec.execution.name().base(), ctx.next_sequence()),
        );
        let activity_ref = ObjectRef::<ActivityKind>::new(activity_key.name.clone(), uid);
        // A child frame starts from the item it was opened for; a root frame starts from the run's input.
        let input = fiber
            .spec
            .input
            .clone()
            .unwrap_or_else(|| execution.spec.input.clone());
        // The frame's pointer and the step it points at land together: a crash cannot leave a frame
        // waiting on a step that was never created, or a step nobody is waiting on.
        fiber.status.current_activity = Some(activity_ref);
        debug!(fiber = %self.key, state = %start_at, "activated a start state");
        ctx.txn().update_fiber(fiber.clone()).await;
        ctx.txn().create_activity(Activity {
            meta: ObjectMeta::new(activity_key.name, uid, now, fiber.meta.reference()),
            spec: ActivitySpec {
                state: start_at,
                definition: Box::new(definition),
                input,
                execution: fiber.spec.execution.clone(),
                variables: fiber.variables(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                runtime: None,
            },
        });
        Ok(())
    }

    /// Follow what a completed step recorded: its assignments join the frame's scope, then either the frame
    /// ends with the step's output or the step that runs next is activated.
    async fn process_activity_completed(
        &self,
        ctx: &mut ReconcileCtx<'_>,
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
                ctx.txn().update_fiber(fiber).await;
                self.mark_consumed_activity(ctx, activity).await;
                return Ok(());
            }
            Continuation::Next(next) => next,
        };
        let definition = match machine::resolve_machine(ctx, &fiber).await {
            Ok(resolved) => match resolved.machine.states.get(&next) {
                Some(state) => state.clone(),
                None => {
                    self.terminate_fiber(
                        ctx,
                        fiber,
                        Termination::inconsistent(format!(
                            "the compiled state {next} is not defined"
                        )),
                    )
                    .await?;
                    self.mark_consumed_activity(ctx, activity).await;
                    return Ok(());
                }
            },
            Err(MachineError::Storage(error)) => return Err(error),
            Err(MachineError::Inconsistent(reason)) => {
                self.terminate_fiber(ctx, fiber, Termination::inconsistent(reason))
                    .await?;
                self.mark_consumed_activity(ctx, activity).await;
                return Ok(());
            }
        };
        // A revisited state is a fresh activation with its own identity: loops are part of a definition, so
        // the frame never looks for a step that already exists at the successor's address.
        let now = ctx.now();
        let uid = ctx.next_uid();
        let successor_key = ObjectKey::new(
            ObjectKind::Activity,
            ObjectName::generated_sequence(fiber.spec.execution.name().base(), ctx.next_sequence()),
        );
        let activity_ref = ObjectRef::<ActivityKind>::new(successor_key.name.clone(), uid);
        // The scope the frame now holds and the pointer to the next step travel with the step's creation:
        // the child's snapshot cannot outlive a crash that lost the frame's scope.
        fiber.status.current_activity = Some(activity_ref);
        debug!(fiber = %self.key, from = %activity.spec.state, to = %next, "followed a state transition");
        ctx.txn().update_fiber(fiber.clone()).await;
        ctx.txn().create_activity(Activity {
            meta: ObjectMeta::new(successor_key.name, uid, now, fiber.meta.reference()),
            spec: ActivitySpec {
                state: next,
                definition: Box::new(definition),
                input: output,
                execution: fiber.spec.execution.clone(),
                variables: fiber.variables(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                runtime: None,
            },
        });
        self.mark_consumed_activity(ctx, activity).await;
        Ok(())
    }

    /// Mark a step whose result the frame has consumed so the step's own reconciler removes it.
    async fn mark_consumed_activity(&self, ctx: &mut ReconcileCtx<'_>, mut activity: Activity) {
        if activity.meta.deletion_timestamp.is_some() {
            return;
        }
        let now = ctx.now();
        activity.meta.deletion_timestamp = Some(now);
        info!(
            fiber = %self.key,
            activity = %activity.meta.key(),
            "marked a consumed activity for deletion"
        );
        ctx.txn().update_activity(activity).await;
    }

    /// Converge a frame under a stop: ask every step it owns that is still running to stop with the same
    /// cause, and end the frame once none of them are still running.
    ///
    /// The frame never writes its children's state itself. It records the cause on the child's `spec`; the
    /// child's own reconcile settles it, and the child's change is what wakes this task to look again — so
    /// both halves of the stop are on the log, and a crash between them replays the half that is missing.
    async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut fiber: Fiber,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        let running: Vec<Activity> = self
            .list_activities_owned_by(ctx, &fiber)
            .await?
            .into_iter()
            .filter(|activity| {
                matches!(
                    activity.status.state,
                    ActivityState::Running
                        | ActivityState::Completing { .. }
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
                ctx.txn().update_fiber(fiber).await;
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
            if activity.spec.stop.as_ref() == Some(&cause) {
                // Its own reconcile will record the end; that event wakes this task to look again.
                debug!(fiber = %self.key, activity = %activity.meta.key(), "waiting for a stopped activity to settle");
                continue;
            }
            activity.spec.stop = Some(cause.clone());
            info!(fiber = %self.key, activity = %activity.meta.key(), "asked an activity to stop");
            ctx.txn().update_activity(activity).await;
        }
        if fiber.status.state != stopping {
            info!(fiber = %self.key, ?stopping, "a fiber is stopping");
            fiber.status.state = stopping;
            ctx.txn().update_fiber(fiber).await;
        }
        Ok(())
    }

    /// Decide the frame cannot go on: record the termination on its spec so the next look carries it out.
    async fn terminate_fiber(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut fiber: Fiber,
        termination: Termination,
    ) -> Result<(), ExecutionError> {
        if fiber.spec.stop.is_some() {
            return Ok(());
        }
        info!(fiber = %self.key, code = ?termination.code, reason = %termination.reason, "a fiber is terminating itself");
        fiber.spec.stop = Some(StopCause::Terminate(termination));
        ctx.txn().update_fiber(fiber).await;
        Ok(())
    }

    /// Converge a marked frame towards deletion: mark every step it owns, and remove the frame itself once
    /// none are left.
    ///
    /// The frame never removes its children. A marked Activity is removed by the Activity's own reconciler,
    /// and the `Deleted` event that follows is what brings this task back to look again.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        fiber: Fiber,
    ) -> Result<(), ExecutionError> {
        let owned = self.list_activities_owned_by(ctx, &fiber).await?;
        if owned.is_empty() {
            info!(fiber = %self.key, "a fiber was removed");
            ctx.txn().delete_fiber(fiber).await;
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
            info!(fiber = %self.key, activity = %activity.meta.key(), "marked an activity for deletion");
            ctx.txn().update_activity(activity).await;
        }
        Ok(())
    }

    /// Every Activity owned by this frame's incarnation, addressed by the frame's own reference so a
    /// recreated frame's children are not taken for this one's.
    async fn list_activities_owned_by(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        fiber: &Fiber,
    ) -> Result<Vec<Activity>, ExecutionError> {
        ctx.txn()
            .list_activities(ActivityFilter::owned_by(fiber.meta.reference()))
            .await
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use super::*;

    use crate::testing::{TestSeams, handed_out, queue, stage};
    use spica_protocol::{
        ActivityKind, ActivityState, Completion, Continuation, Execution, ExecutionKind,
        ExecutionSpec, ExecutionState, ExecutionStatus, FiberKind, FiberOwner, FiberSpec,
        FiberStatus, FlowKind, FlowVersion, FlowVersionKind, GeneratedSuffix, NoOwner, ObjectName,
        ObjectRef, ObjectUid,
    };

    /// A Pass that ends the run.
    const PASS_END: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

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
            ObjectMeta::<FlowVersionKind>::new(
                ObjectName::generated_version(flow.base(), 1),
                uid(&format!("uid-{flow}.v1")),
                100,
                ObjectRef::<FlowKind>::new(flow.clone(), uid(&format!("uid-{flow}"))),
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
                uid("uid-run-1"),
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
    fn fiber(run: &Execution) -> Fiber {
        let owner = ObjectRef::<ExecutionKind>::new(run.meta.name.clone(), run.meta.uid);
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                run.meta.name.clone(),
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

    /// A step of `frame` in `state`, with the input the run started with.
    fn step(frame: &Fiber, state: &str, status: ActivityState) -> Activity {
        let uid = uid(&format!("uid-{}-{state}", frame.meta.uid));
        let sequence = sequence(&format!("sequence-{}-{state}", frame.meta.uid));
        Activity {
            meta: ObjectMeta::<ActivityKind>::new(
                ObjectName::generated_sequence(frame.spec.execution.name().base(), sequence),
                uid,
                100,
                frame.meta.reference(),
            ),
            spec: ActivitySpec {
                state: path(state),
                definition: Box::new(compiled_state(state)),
                input: json!({}),
                execution: frame.spec.execution.clone(),
                variables: frame.variables(),
                stop: None,
            },
            status: ActivityStatus {
                state: status,
                runtime: None,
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

    fn completing_step(frame: &Fiber, state: &str) -> Activity {
        step(
            frame,
            state,
            ActivityState::Completing {
                output: Value::Null,
                continuation: Continuation::End(Ending::Fail {
                    error: Some("Boom".to_string()),
                    cause: Some("an item failed".to_string()),
                }),
                assigned: None,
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
        frame.status.current_activity = Some(ObjectRef::new(step.meta.name.clone(), step.meta.uid));
        frame
    }

    /// A projection holding one version, one run, its frame and the steps the test starts from.
    async fn seeded(
        version: &FlowVersion,
        run: &Execution,
        frame: &Fiber,
        activities: Vec<Activity>,
    ) -> TestSeams {
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(frame.clone());
        for activity in activities {
            txn.create_activity(activity);
        }
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;
        deps
    }

    fn reconcile(frame: &Fiber) -> FiberReconciler {
        FiberReconciler {
            key: frame.meta.key(),
        }
    }

    /// Keep looking until the frame records a terminal state, applying each look's entries first.
    async fn reconcile_fiber_until_terminal(frame: &Fiber, deps: &TestSeams) -> Fiber {
        for _ in 0..10 {
            let batch = stage(&reconcile(frame), deps).await;
            let events = batch.events();
            assert!(
                !events.is_empty(),
                "a terminating frame keeps moving until it settles"
            );
            crate::testing::apply_events(&deps.storage(), events).await;
            let updated = events.iter().rev().find_map(|event| match &event.object {
                Object::Fiber(fiber) => Some(fiber.clone()),
                _ => None,
            });
            if let Some(fiber) = updated
                && fiber.status.state.is_terminal()
            {
                return fiber;
            }
        }
        panic!("the frame did not settle within ten looks");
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
            Some(&activity.meta.reference()),
            "the frame waits on the step it created"
        );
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
        assert_eq!(
            activity.meta.owner,
            frame.meta.reference(),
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
        let done_key = done.meta.key();
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the frame's outcome and the step it consumed are written together"
        );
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
        let Object::Activity(consumed) = &events[1].object else {
            panic!("the consumed step follows the frame");
        };
        assert_eq!(consumed.meta.key(), done_key);
        assert!(
            consumed.meta.deletion_timestamp.is_some(),
            "the consumed step is marked for its own reconciler to remove"
        );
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
        let done_key = done.meta.key();
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the pointer, the next step and the consumed step's mark are one entry"
        );
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the frame's pointer comes first");
        };
        let Object::Activity(activity) = &events[1].object else {
            panic!("the step follows its pointer");
        };
        assert_eq!(
            updated.status.current_activity.as_ref(),
            Some(&activity.meta.reference()),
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
        let Object::Activity(consumed) = &events[2].object else {
            panic!("the consumed step's mark follows the next step");
        };
        assert_eq!(consumed.meta.key(), done_key);
        assert!(consumed.meta.deletion_timestamp.is_some());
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
        let done_key = done.meta.key();
        let deps = seeded(&version, &run, &frame, vec![done]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the frame's scope, the next step and the consumed step's mark are written together"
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
        let Object::Activity(consumed) = &events[2].object else {
            panic!("the third entry carries the consumed step");
        };
        assert_eq!(consumed.meta.key(), done_key);
        assert!(consumed.meta.deletion_timestamp.is_some());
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
        let after_key = after.meta.key();
        let deps = seeded(&version, &run, &frame, vec![after]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the frame's outcome and the last step's mark are one entry"
        );
        let Object::Fiber(updated) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            updated.status.state,
            ExecutionState::Completed(Completion::Succeeded {
                output: json!({"memo": "a-done"}),
            })
        );
        let Object::Activity(consumed) = &events[1].object else {
            panic!("the consumed step follows the frame");
        };
        assert_eq!(consumed.meta.key(), after_key);
        assert!(consumed.meta.deletion_timestamp.is_some());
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
        let after_key = after.meta.key();
        let deps = seeded(&version, &run, &frame, vec![init.clone(), after]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            3,
            "the pointer, the step it names and the consumed step's mark"
        );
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
            Some(revisit.meta.reference()),
            "the frame points at the revisit"
        );
        let Object::Activity(consumed) = &events[2].object else {
            panic!("the third entry carries the consumed Activity");
        };
        assert_eq!(consumed.meta.key(), after_key);
        assert!(consumed.meta.deletion_timestamp.is_some());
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

    /// A step still cleaning up its children is not finished: the frame waits for its completion like it
    /// waits for any other non-terminal state.
    #[tokio::test]
    async fn a_completing_step_keeps_the_fiber_running() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let completing = completing_step(&fiber(&run), "Init");
        let frame = pointed_at(fiber(&run), &completing);
        let deps = seeded(&version, &run, &frame, vec![completing]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a frame waits while its step is completing"
        );
    }

    /// A stop on the frame reaches a step that is completing as well: the step is marked with the frame's
    /// cause and settles the stop itself.
    #[tokio::test]
    async fn a_cancelling_fiber_marks_a_completing_step() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let completing = completing_step(&fiber(&run), "Init");
        let mut frame = pointed_at(fiber(&run), &completing);
        frame.spec.stop = Some(StopCause::Cancel);
        let deps = seeded(&version, &run, &frame, vec![completing]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the step's mark and the frame's state");
        let Object::Activity(marked) = &events[0].object else {
            panic!("the activity comes first");
        };
        assert_eq!(marked.spec.stop, Some(StopCause::Cancel));
        let Object::Fiber(updated) = &events[1].object else {
            panic!("the frame's state follows");
        };
        assert_eq!(updated.status.state, ExecutionState::Cancelling);
    }

    /// The uid in the reference is what keeps a recreated version from being followed: the name still
    /// resolves, but it is not the incarnation this run was pinned to.
    #[tokio::test]
    async fn a_pinned_version_that_was_recreated_terminates_the_fiber() {
        let version = version("orders", PASS_END);
        let mut run = execution(&version, json!({}));
        run.spec.flow_version =
            ObjectRef::new(run.spec.flow_version.name().clone(), uid("uid-stale"));
        let frame = fiber(&run);
        let deps = seeded(&version, &run, &frame, Vec::new()).await;

        let updated = reconcile_fiber_until_terminal(&frame, &deps).await;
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
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_fiber(frame.clone());
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;

        let updated = reconcile_fiber_until_terminal(&frame, &deps).await;
        let ExecutionState::Terminated { termination } = &updated.status.state else {
            panic!("the frame was terminated: {:?}", updated.status.state);
        };
        assert!(
            termination.reason.contains("no longer exists"),
            "the reason names the missing run: {}",
            termination.reason
        );
    }

    /// A pointer to a step that is not there cannot be repaired by the frame: it keeps its state and
    /// records an error instead of terminating the run.
    #[tokio::test]
    async fn a_fiber_pointing_at_a_missing_step_records_an_error_and_waits() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let frame = pointed_at(fiber(&run), &running_step(&fiber(&run), "Init"));
        let deps = seeded(&version, &run, &frame, Vec::new()).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a missing step must not stage termination"
        );
        let stored = deps
            .storage()
            .get_fiber(&frame.meta.key())
            .await
            .expect("the read succeeds")
            .expect("the frame remains");
        assert_eq!(stored.status.state, ExecutionState::Running);
    }

    /// A pointer to a step whose uid changed is not the step this frame activated: the frame records an
    /// error and keeps its state instead of adopting or terminating it.
    #[tokio::test]
    async fn a_fiber_pointing_at_a_recreated_step_records_an_error_and_waits() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let frame = fiber(&run);
        let step = running_step(&frame, "Init");
        let frame = pointed_at(frame, &step);
        let mut recreated = step;
        recreated.meta.uid = ObjectUid::from(999u128);
        let deps = seeded(&version, &run, &frame, vec![recreated]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a recreated step must not stage termination"
        );
        let stored = deps
            .storage()
            .get_fiber(&frame.meta.key())
            .await
            .expect("the read succeeds")
            .expect("the frame remains");
        assert_eq!(stored.status.state, ExecutionState::Running);
    }

    /// A cancelling frame enters `Cancelling` and, in the same batch, marks the step that is still running:
    /// the frame never writes the step's state, so the mark is the whole of its request. The frame's cause
    /// wins over one the step chose itself.
    #[tokio::test]
    async fn a_cancelling_fiber_marks_the_running_step_and_enters_cancelling() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut running = running_step(&fiber(&run), "Init");
        running.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the state is a Task",
        )));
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
        let failed_key = failed.meta.key();
        let other = running_step(&fiber(&run), "Other");
        let frame = pointed_at(fiber(&run), &failed);
        let deps = seeded(&version, &run, &frame, vec![failed, other]).await;

        let batch = stage(&reconcile(&frame), &deps).await;
        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the first look records the stop and marks the step it consumed"
        );
        let Object::Fiber(accepted) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            accepted.spec.stop,
            Some(StopCause::Terminate(Termination::inconsistent(
                "the state is a Task"
            ))),
            "the frame records the verdict on its spec"
        );
        assert_eq!(accepted.status.state, ExecutionState::Running);
        let Object::Activity(consumed) = &events[1].object else {
            panic!("the consumed step follows the frame");
        };
        assert_eq!(consumed.meta.key(), failed_key);
        assert!(consumed.meta.deletion_timestamp.is_some());
        crate::testing::apply_events(&deps.storage(), events).await;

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
    /// running, the frame settles `Terminated` from the verdict on its spec, though the owner asked for no
    /// stop.
    #[tokio::test]
    async fn a_fiber_settles_a_termination_recorded_by_a_previous_look() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let stopped = terminated_step(&fiber(&run), "Init", "the state is a Task");
        let mut frame = pointed_at(fiber(&run), &stopped);
        frame.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the state is a Task",
        )));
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

    /// A terminating status without a stop on the spec drives nothing: the spec is the decision, the
    /// status is only what a look recorded.
    #[tokio::test]
    async fn a_fiber_ignores_a_stopping_status_without_a_recorded_stop() {
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let stopped = terminated_step(&fiber(&run), "Init", "the state is a Task");
        let mut frame = pointed_at(fiber(&run), &stopped);
        frame.status.state = ExecutionState::Terminating {
            termination: Termination::inconsistent("the state is a Task"),
        };
        let deps = seeded(&version, &run, &frame, vec![stopped]).await;

        let batch = stage(&reconcile(&frame), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a stopping status alone must not append an entry"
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
        foreign.meta.owner = ObjectRef::new(foreign.meta.owner.name().clone(), uid("uid-other"));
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
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        frame.meta.deletion_timestamp = Some(200);

        FiberTaskDispatcher.changed(&Event::modified(frame.clone(), 100), &queue);

        assert_eq!(handed_out(&runnable_tasks), Some(frame.meta.key()));
    }

    /// Every present frame event raises its reconciler, including a terminal one: the frame itself
    /// decides whether it has work left.
    #[test]
    fn every_present_fiber_event_raises_its_reconciler() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });

        FiberTaskDispatcher.changed(&Event::modified(frame.clone(), 100), &queue);

        assert_eq!(handed_out(&runnable_tasks), Some(frame.meta.key()));
    }

    /// The frame's own removal raises nothing: it can no longer be read, and it owns nothing that could be.
    #[test]
    fn a_removed_fiber_raises_nothing() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", PASS_END);
        let run = execution(&version, json!({}));

        FiberTaskDispatcher.changed(&Event::deleted(fiber(&run), 100), &queue);

        assert!(handed_out(&runnable_tasks).is_none());
    }

    /// A step's change wakes the frame that owns it, and a step's removal does too — that event is how a
    /// marked frame learns its last child is gone.
    #[test]
    fn a_step_event_wakes_its_fiber() {
        let (enqueuer, runnable_tasks, _seams) = queue();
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

        FiberTaskDispatcher.changed(&Event::modified(done.clone(), 100), &enqueuer);
        assert_eq!(handed_out(&runnable_tasks), Some(frame.meta.key()));

        // The first job still holds the frame, so the removal is asked of a scheduler that has nothing else
        // waiting on this object.
        let (second, second_jobs, _seams) = queue();
        FiberTaskDispatcher.changed(&Event::deleted(done, 100), &second);
        assert_eq!(handed_out(&second_jobs), Some(frame.meta.key()));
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
            meta: ObjectMeta::<FiberKind>::new(
                ObjectName::generated_sequence(run.meta.name.base(), 9),
                child_uid,
                100,
                FiberOwner::Activity(each.meta.reference()),
            ),
            spec: FiberSpec {
                execution: run.meta.reference(),
                input: Some(json!({"n": 0})),
                variables: Map::new(),
                index: Some(0),
                start_at: Some(path("Each").item_processor().state("Work")),
                attempt: 0,
                stop: None,
            },
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        };
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(root.clone());
        txn.create_activity(each.clone());
        txn.create_fiber(child.clone());
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;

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
            activity.meta.owner,
            child.meta.reference(),
            "the step belongs to the child frame"
        );
    }

    /// A child frame opened by a Parallel runs the branch its index names, starting from the input the
    /// state opened it with.
    #[tokio::test]
    async fn a_child_frame_activates_the_parallel_branch_its_index_names() {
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
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(root.clone());
        txn.create_activity(fan.clone());
        txn.create_fiber(child.clone());
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;

        let batch = stage(&reconcile(&child), &deps).await;

        let Object::Activity(activity) = &batch.events()[1].object else {
            panic!("the step follows its pointer");
        };
        assert_eq!(
            activity.spec.state,
            path("Fan").branch(1).state("B"),
            "the index names the second branch's StartAt"
        );
        assert_eq!(
            activity.spec.input,
            json!({"order": "a"}),
            "the branch starts from the input the state opened it with"
        );
        assert_eq!(
            activity.meta.owner,
            child.meta.reference(),
            "the step belongs to the child frame"
        );
    }

    /// A branch frame whose index is past the Parallel's branches cannot be resolved, so the frame is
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
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_flow_version(version.clone());
        txn.create_execution(run.clone());
        txn.create_fiber(root.clone());
        txn.create_activity(fan.clone());
        txn.create_fiber(child.clone());
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;

        let updated = reconcile_fiber_until_terminal(&child, &deps).await;
        let ExecutionState::Terminated { termination } = &updated.status.state else {
            panic!("the frame was terminated: {:?}", updated.status.state);
        };
        assert!(
            termination.reason.contains("Branches/2"),
            "the reason names the branch: {}",
            termination.reason
        );
    }

    /// The frame a Map-or-Parallel step opened: owned by the step, carrying its index.
    fn child_frame(
        run: &Execution,
        step: &Activity,
        index: u64,
        input: Value,
        start_at: Option<spica_asl::StatePath>,
    ) -> Fiber {
        let uid = ObjectUid::from(u128::from(9 + index));
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                ObjectName::generated_sequence(run.meta.name.base(), 9 + index),
                uid,
                100,
                FiberOwner::Activity(step.meta.reference()),
            ),
            spec: FiberSpec {
                execution: run.meta.reference(),
                input: Some(input),
                variables: Map::new(),
                index: Some(index),
                start_at,
                attempt: 0,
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
