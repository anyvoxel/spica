use async_trait::async_trait;
use serde_json::{Map, Value};
use tracing::{debug, info};

use spica_protocol::{
    ChangeKind, Event, Execution, ExecutionKind, ExecutionSpec, ExecutionState, ExecutionStatus,
    Fiber, FiberOwner, FiberSpec, FiberStatus, NoOwner, Object, ObjectKey, ObjectKind, ObjectMeta,
    ObjectName, ObjectRef, StopCause,
};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Reply, Task};

/// Answers Execution requests, and queues the work that converges the runs they produce.
pub struct ExecutionTaskDispatcher;

impl TaskDispatcher for ExecutionTaskDispatcher {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        match &event.object {
            Object::Execution(execution) if event.kind != ChangeKind::Deleted => {
                // Whether the run still has work — a stop to settle, a deletion in flight — is the
                // reconciler's to read from the row, so the dispatch does not repeat its state checks.
                queue.enqueue(Box::new(ExecutionReconciler {
                    key: execution.meta.key(),
                }));
            }
            // A removed run cannot be read.
            Object::Execution(_) => {}
            // The run is told what its frame reached, so a frame's change — and its removal, the last thing
            // a deletion waits for — is what the run reads.
            Object::Fiber(fiber) => {
                if let FiberOwner::Execution(owner) = &fiber.meta.owner {
                    queue.enqueue(Box::new(ExecutionReconciler {
                        key: ObjectKey::from(owner),
                    }));
                }
            }
            // A step belongs to the frame that activated it, not to the run.
            Object::Activity(_) | Object::Job(_) | Object::Flow(_) | Object::FlowVersion(_) => {}
        }
    }

    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool {
        match request {
            Request::CreateExecution {
                name,
                flow,
                version,
                input,
                reply,
            } => {
                queue.enqueue(Box::new(CreateExecution {
                    key: ObjectKey::new(ObjectKind::Execution, name.clone()),
                    flow: flow.clone(),
                    version: *version,
                    input: input.clone(),
                    reply: reply.clone(),
                }));
                true
            }
            Request::DeleteExecution { name, reply } => {
                queue.enqueue(Box::new(DeleteExecution {
                    key: ObjectKey::new(ObjectKind::Execution, name.clone()),
                    reply: reply.clone(),
                }));
                true
            }
            Request::CancelExecution { name, reply } => {
                queue.enqueue(Box::new(CancelExecution {
                    key: ObjectKey::new(ObjectKind::Execution, name.clone()),
                    reply: reply.clone(),
                }));
                true
            }
            // Another kind's request is not this dispatcher's to answer.
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::InternalWakeActivity { .. }
            | Request::ClaimJob { .. }
            | Request::CompleteJob { .. }
            | Request::FailJob { .. }
            | Request::InternalWakeJob { .. } => false,
        }
    }
}

/// Create the Execution a request asked for, pinned to the version it runs.
///
/// The version is resolved here rather than at the request so "latest" means the version the Flow names
/// when the create is decided, not when the caller happened to send it. A version the caller names
/// explicitly is read back for its uid, which is what makes the pin survive a recreated Flow.
struct CreateExecution {
    key: ObjectKey,
    flow: ObjectName,
    version: Option<u64>,
    input: Value,
    reply: Reply<Execution>,
}

#[async_trait]
impl Task for CreateExecution {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        if ctx.txn().get_execution(&self.key).await?.is_some() {
            // The name is taken, and a create may not take it over: an Execution is one run, so answering
            // with someone else's would hide that this request did nothing.
            let error = ExecutionError::AlreadyExists(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let flow_key = ObjectKey::new(ObjectKind::Flow, self.flow.clone());
        let version = match self.version {
            Some(version) => version,
            None => {
                // Only "latest" needs the Flow row: an explicit version names the flow it belongs to.
                let Some(flow) = ctx.txn().get_flow(&flow_key).await? else {
                    let error = ExecutionError::NotFound(flow_key.to_string());
                    let reply = self.reply.clone();
                    ctx.append_side_effect(move || reply.reject(error));
                    return Ok(());
                };
                flow.status.latest_version
            }
        };
        let version_key = ObjectKey::new(
            ObjectKind::FlowVersion,
            ObjectName::generated_version(self.flow.base(), version),
        );
        let Some(flow_version) = ctx.txn().get_flow_version(&version_key).await? else {
            // A run needs a definition to execute; a version that was never published cannot be one.
            let error = ExecutionError::NotFound(version_key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        let execution = Execution {
            meta: ObjectMeta::<ExecutionKind>::new(
                self.key.name.clone(),
                ctx.next_uid(),
                ctx.now(),
                NoOwner::new(),
            ),
            spec: ExecutionSpec {
                flow_version: flow_version.meta.reference(),
                input: self.input.clone(),
                stop: None,
            },
            status: ExecutionStatus {
                state: ExecutionState::Running,
            },
        };
        ctx.txn().create_execution(execution.clone());
        // The answer rides with the batch: only the job that appends it knows the write is durable, so the
        // caller hears "yes" no earlier than the log does — and hears with the row the entry carries.
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(execution));
        Ok(())
    }
}

/// Mark the Execution a request asked to delete.
///
/// The mark is the whole request: what leaves the projection is decided by the run's own reconciler, which
/// marks the frame it owns and removes itself only once nothing it owned is left. So the caller hears that
/// the deletion was accepted, and later sees the row disappear.
struct DeleteExecution {
    key: ObjectKey,
    reply: Reply<Execution>,
}

#[async_trait]
impl Task for DeleteExecution {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(mut execution) = ctx.txn().get_execution(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        if execution.meta.deletion_timestamp.is_some() {
            // Deleting is already in progress; asking again would only overwrite the mark's original time.
            let error = ExecutionError::InvalidRequest(format!(
                "the execution {} is already being deleted",
                self.key
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let now = ctx.now();
        execution.meta.deletion_timestamp = Some(now);
        execution.meta.updated_at = now;
        info!(execution = %self.key, "marked an execution for deletion");
        ctx.txn().update_execution(execution.clone()).await;
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(execution));
        Ok(())
    }
}

/// Record that the caller asked the Execution to stop.
///
/// The write is only the intent: `spec.stop` records the cause, and the run's own reconciler carries it out —
/// the cause is handed to the frame, no new state is activated, every running one is asked to stop the same
/// way, and the run ends `Cancelled` once nothing it owns is still running. So the caller hears that the
/// cancel was accepted, with the row that carries it, and keeps reading the run's state.
struct CancelExecution {
    key: ObjectKey,
    reply: Reply<Execution>,
}

#[async_trait]
impl Task for CancelExecution {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(mut execution) = ctx.txn().get_execution(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        let refusal = if execution.meta.deletion_timestamp.is_some() {
            Some(format!("the execution {} is being deleted", self.key))
        } else if execution.spec.stop.is_some() {
            // TODO：stop 的时候应该在某个情况下是支持 cancel 的？
            Some(format!("the execution {} is already stopping", self.key))
        } else if !matches!(execution.status.state, ExecutionState::Running) {
            Some(format!(
                "the execution {} has already reached {:?}",
                self.key, execution.status.state
            ))
        } else {
            None
        };
        if let Some(message) = refusal {
            // Nothing was written, so there is nothing to wait for: the refusal is settled at once.
            let error = ExecutionError::InvalidRequest(message);
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let now = ctx.now();
        execution.spec.stop = Some(StopCause::Cancel);
        execution.meta.updated_at = now;
        info!(execution = %self.key, "asked an execution to cancel");
        ctx.txn().update_execution(execution.clone()).await;
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(execution));
        Ok(())
    }
}

/// Reconciles an Execution: it opens the frame the run is made of and follows that frame's outcome into the
/// run's own state. The run never reads a definition or walks a state — moving through the definition is the
/// frame's work, and the run only owns the identity, the pinned version and the state a caller polls.
struct ExecutionReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for ExecutionReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(execution) = ctx.txn().get_execution(&self.key).await? else {
            return Ok(());
        };
        let fiber_key = ObjectKey::new(ObjectKind::Fiber, execution.meta.name.clone());
        let fiber = ctx.txn().get_fiber(&fiber_key).await?;
        // TODO(execution): the frame is adopted on its name alone, so one whose `spec.execution.uid` belongs
        // to an earlier incarnation would be followed and its outcome copied. A name can only be reused after
        // the old rows are gone, which the deletion order guarantees; if that ever changes, a foreign frame
        // must be treated as such here.
        // A marked run is finishing, whatever its state says: its job now is to leave.
        if execution.meta.deletion_timestamp.is_some() {
            return self.reconcile_deletion(ctx, execution, fiber).await;
        }
        // A stop decided for the run is carried out before its frame's outcome is followed: the callers
        // have already been told the run is stopping, and that is what its state has to show.
        if let Some(cause) = execution.spec.stop.clone() {
            return self.reconcile_stop(ctx, execution, fiber, cause).await;
        }
        let Some(fiber) = fiber else {
            return self.create_root_fiber(ctx, execution).await;
        };
        if fiber.meta.deletion_timestamp.is_some() {
            // The frame is on its way out, so copying its state would record an outcome the deletion is
            // about to take away.
            debug!(execution = %self.key, fiber = %fiber_key, "the occupying fiber is being deleted");
            return Ok(());
        }
        if fiber.status.state.is_terminal() {
            return self.update_state(ctx, execution, fiber.status.state).await;
        }
        Ok(())
    }
}

impl ExecutionReconciler {
    /// Carry out a stop on the run: hand the cause to the frame that is still running, or record the end
    /// the cause implies once there is nothing left to stop — the frame already ended, or was never opened.
    async fn reconcile_stop(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        execution: Execution,
        fiber: Option<Fiber>,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        if let Some(fiber) = fiber {
            if fiber.meta.deletion_timestamp.is_some() {
                // The frame is on its way out, so handing it a stop would write an outcome the deletion is
                // about to take away.
                debug!(
                    execution = %self.key,
                    fiber = %fiber.meta.key(),
                    "the occupying fiber is being deleted"
                );
                return Ok(());
            }
            if !fiber.status.state.is_terminal() {
                return self.start_to_stop_fiber(ctx, execution, fiber, cause).await;
            }
        } else if execution.status.state.is_terminal() {
            return Ok(());
        }
        // The cause decides the end, not the fiber's state: the stop was accepted while the run was still
        // running, so even a fiber that finished before the stop landed leaves the run cancelled — a caller
        // told the stop was accepted reads it as stopped.
        let state = match &cause {
            StopCause::Cancel => ExecutionState::Cancelled,
            StopCause::Terminate(termination) => ExecutionState::Terminated {
                termination: termination.clone(),
            },
        };
        self.update_state(ctx, execution, state).await
    }

    /// Create the frame a running run has not got yet.
    ///
    /// The request only wrote the run, so the frame is created by the run's own first look — and from then on
    /// every step of the definition is that frame's business.
    async fn create_root_fiber(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        execution: Execution,
    ) -> Result<(), ExecutionError> {
        if !matches!(execution.status.state, ExecutionState::Running) {
            // A finished run with no frame has no work left to open one for.
            return Ok(());
        }
        let execution_ref =
            ObjectRef::<ExecutionKind>::new(execution.meta.name.clone(), execution.meta.uid);
        info!(execution = %self.key, "opened the root fiber");
        let (uid, now) = (ctx.next_uid(), ctx.now());
        ctx.txn().create_fiber(Fiber {
            meta: ObjectMeta::new(
                execution.meta.name.clone(),
                uid,
                now,
                FiberOwner::Execution(execution_ref.clone()),
            ),
            spec: FiberSpec::root(execution_ref),
            status: FiberStatus {
                state: ExecutionState::Running,
                current_activity: None,
                variables: Map::new(),
            },
        });
        Ok(())
    }

    /// Hand the caller's or the engine's stop to the frame, which is the one that carries it out, and record
    /// on the run that a stop is under way. The frame's write comes first: a crash between the two replays
    /// the second half — the run is still `Running` with `spec.stop` set, and the next look writes the cause
    /// again (the frame's own cause makes that a no-op) and enters the stopping state.
    async fn start_to_stop_fiber(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut execution: Execution,
        mut fiber: Fiber,
        cause: StopCause,
    ) -> Result<(), ExecutionError> {
        if fiber.spec.stop.as_ref() != Some(&cause) {
            fiber.spec.stop = Some(cause.clone());
            fiber.meta.updated_at = ctx.now();
            info!(execution = %self.key, ?cause, "started stopping the root fiber");
            ctx.txn().update_fiber(fiber).await;
        }
        let stopping = match cause {
            StopCause::Cancel => ExecutionState::Cancelling,
            StopCause::Terminate(termination) => ExecutionState::Terminating { termination },
        };
        if !execution.status.state.is_terminal() && execution.status.state != stopping {
            info!(execution = %self.key, ?stopping, "an execution is stopping");
            execution.status.state = stopping;
            execution.meta.updated_at = ctx.now();
            ctx.txn().update_execution(execution).await;
        }
        Ok(())
    }

    /// Record the state the frame reached — or, when there is no frame, the state the stop itself implies —
    /// on the run. A run already in that state writes nothing, which is what keeps a repeated look — an
    /// apply, a restart — from appending a second completion.
    async fn update_state(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        mut execution: Execution,
        state: ExecutionState,
    ) -> Result<(), ExecutionError> {
        if execution.status.state == state {
            return Ok(());
        }
        info!(execution = %self.key, ?state, "an execution reached its outcome");
        execution.status.state = state;
        execution.meta.updated_at = ctx.now();
        ctx.txn().update_execution(execution).await;
        Ok(())
    }

    /// Converge a marked run towards deletion: mark the frame it owns, and remove the run itself once the
    /// frame is gone.
    ///
    /// The run never removes its frame. A marked Fiber is removed by the Fiber's own reconciler, and the
    /// `Deleted` event that follows is what brings this task back to look again. Both marks are on the log,
    /// so a crash on either side is settled by the replay raising that half again.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx<'_>,
        execution: Execution,
        fiber: Option<Fiber>,
    ) -> Result<(), ExecutionError> {
        let Some(mut fiber) = fiber else {
            info!(execution = %self.key, "an execution was removed");
            ctx.txn().delete_execution(execution).await;
            return Ok(());
        };
        if fiber.meta.deletion_timestamp.is_some() {
            // Its own reconciler will remove it; that event wakes this task to look again.
            debug!(execution = %self.key, "waiting for the marked fiber to be removed");
            return Ok(());
        }
        let now = ctx.now();
        fiber.meta.deletion_timestamp = Some(now);
        fiber.meta.updated_at = now;
        info!(execution = %self.key, "marked the root fiber for deletion");
        ctx.txn().update_fiber(fiber).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, json};

    use super::*;

    use crate::testing::{TestSeams, flow, handed_out, queue, stage_with_effects};
    use spica_protocol::{
        ActivityKind, Completion, FiberKind, Flow, FlowKind, FlowVersion, FlowVersionKind,
        ObjectUid, Termination,
    };

    /// A projection holding the rows a test starts from.
    async fn seeded(
        flows: Vec<Flow>,
        versions: Vec<FlowVersion>,
        executions: Vec<Execution>,
        fibers: Vec<Fiber>,
    ) -> TestSeams {
        let deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        for flow in flows {
            txn.create_flow(flow);
        }
        for version in versions {
            txn.create_flow_version(version);
        }
        for execution in executions {
            txn.create_execution(execution);
        }
        for fiber in fibers {
            txn.create_fiber(fiber);
        }
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;
        deps
    }

    fn flow_name(name: &str) -> ObjectName {
        ObjectName::new(name).expect("the fixture name is valid")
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

    fn execution_key(name: &str) -> ObjectKey {
        ObjectKey::new(ObjectKind::Execution, flow_name(name))
    }

    /// A version of `flow` owned by it, the shape a publish leaves behind.
    fn version_with(flow: &str, number: u64, definition: &str, now: i64) -> FlowVersion {
        let flow = flow_name(flow);
        FlowVersion::new(
            ObjectMeta::<FlowVersionKind>::new(
                ObjectName::generated_version(flow.base(), number),
                uid(&format!("uid-{flow}.v{number}")),
                now,
                ObjectRef::<FlowKind>::new(flow.clone(), uid(&format!("uid-{flow}"))),
            ),
            number,
            definition,
        )
        .expect("the fixture definition compiles")
    }

    fn version(flow: &str, number: u64, now: i64) -> FlowVersion {
        version_with(
            flow,
            number,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#,
            now,
        )
    }

    fn execution(name: &str, version: &FlowVersion, input: Value, now: i64) -> Execution {
        Execution {
            meta: ObjectMeta::<ExecutionKind>::new(
                flow_name(name),
                uid(&format!("uid-{name}")),
                now,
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
    fn fiber(run: &Execution) -> Fiber {
        let owner = ObjectRef::<ExecutionKind>::new(run.meta.name.clone(), run.meta.uid);
        Fiber {
            meta: ObjectMeta::<FiberKind>::new(
                run.meta.name.clone(),
                uid(&format!("uid-fiber-{}", run.meta.name)),
                run.meta.created_at,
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

    fn create(name: &str, flow: &str, version: Option<u64>) -> CreateExecution {
        let (reply, _answer) = Reply::channel();
        CreateExecution {
            key: execution_key(name),
            flow: flow_name(flow),
            version,
            input: json!({}),
            reply,
        }
    }

    fn reconcile(name: &str) -> ExecutionReconciler {
        ExecutionReconciler {
            key: execution_key(name),
        }
    }

    /// §5.3 supplementary constraint 1: the task reads what is there and stages exactly one row — the
    /// Execution, pinned to the version the Flow names at the moment the create is decided, and carrying the
    /// input the caller started it with.
    #[tokio::test]
    async fn creating_stages_one_execution_pinned_to_the_latest_version() {
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version("orders", 1, 100)],
            Vec::new(),
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: None,
                input: json!({"order": "a"}),
                reply,
            },
            &deps,
        )
        .await;

        assert!(
            matches!(
                answer.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "the task itself must not answer: the write is not durable yet"
        );

        let events = batch.events();
        assert_eq!(events.len(), 1, "a create is one entry");
        assert_eq!(events[0].kind, ChangeKind::Created);
        let Object::Execution(execution) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.meta.key(), execution_key("run-1"));
        assert_eq!(execution.status.state, ExecutionState::Running);
        assert_eq!(execution.spec.input, json!({"order": "a"}));
        assert_eq!(
            execution.spec.flow_version.name().as_str(),
            "orders.v1",
            "without a version, the create pins the one the flow names"
        );
        assert_eq!(
            execution.meta.owner,
            NoOwner::new(),
            "a run is not owned by the flow it runs"
        );

        // The answer is the row the entry carries, and it is only delivered once the job appends it.
        side_effects.flush();
        let answered = answer.try_recv().expect("the caller is answered");
        assert_eq!(answered.expect("the create was accepted"), *execution);
    }

    #[tokio::test]
    async fn an_explicit_version_is_the_one_pinned() {
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version("orders", 1, 100), version("orders", 2, 150)],
            Vec::new(),
            Vec::new(),
        )
        .await;

        let (batch, _) = stage_with_effects(&create("run-1", "orders", Some(1)), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(
            execution.spec.flow_version.name().as_str(),
            "orders.v1",
            "an explicit version is pinned even when a newer one exists"
        );
    }

    #[tokio::test]
    async fn creating_an_existing_execution_is_refused() {
        let version = version("orders", 1, 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version.clone()],
            vec![execution("run-1", &version, json!({}), 100)],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: None,
                input: json!({}),
                reply,
            },
            &deps,
        )
        .await;

        assert!(
            batch.events().is_empty(),
            "a refused create stages nothing: the name is taken"
        );
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::AlreadyExists(_)))
        ));
    }

    #[tokio::test]
    async fn an_absent_flow_is_refused() {
        let deps = seeded(Vec::new(), Vec::new(), Vec::new(), Vec::new()).await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("ghost"),
                version: None,
                input: json!({}),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused create stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::NotFound(_)))
        ));
    }

    #[tokio::test]
    async fn a_version_that_was_never_published_is_refused() {
        let deps = seeded(
            vec![flow("orders", 100)],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: Some(9),
                input: json!({}),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused create stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::NotFound(_)))
        ));
    }

    /// A run is nothing until its frame exists: the first look opens the root frame, owned by this run's
    /// incarnation, holding the root scope and pointing at no step yet.
    #[tokio::test]
    async fn a_running_execution_without_a_fiber_opens_its_root_fiber() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run.clone()],
            Vec::new(),
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "opening the frame is one entry");
        assert_eq!(events[0].kind, ChangeKind::Created);
        let Object::Fiber(fiber) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert_eq!(
            fiber.meta.key(),
            ObjectKey::new(ObjectKind::Fiber, run.meta.name.clone())
        );
        assert_eq!(fiber.spec.execution.name(), &run.meta.name);
        assert_eq!(fiber.spec.execution.uid(), run.meta.uid);
        assert_eq!(
            fiber.meta.owner,
            FiberOwner::Execution(ObjectRef::new(run.meta.name.clone(), run.meta.uid)),
            "the frame belongs to the run that opened it"
        );
        assert_eq!(fiber.status.state, ExecutionState::Running);
        assert_eq!(fiber.status.current_activity, None);
        assert!(fiber.status.variables.is_empty());
    }

    /// A run whose frame is still moving has nothing of its own to write: the frame's change brings the task
    /// back when there is something to read.
    #[tokio::test]
    async fn a_running_execution_with_a_running_fiber_waits() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run.clone()],
            vec![fiber(&run)],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "waiting is not a change the run records"
        );
    }

    /// The frame's result is the run's result: the run does not re-derive an outcome from its definition, it
    /// copies what the frame reached.
    #[tokio::test]
    async fn a_completed_fiber_completes_the_execution_with_its_output() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 3}),
        });
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the run's outcome is one entry");
        let Object::Execution(execution) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(
            execution.status.state,
            ExecutionState::Completed(Completion::Succeeded {
                output: json!({"total": 3}),
            })
        );
    }

    /// A frame that ended as a failure completes the run as that failure: the error and cause the frame
    /// carried are what the caller reads off the run.
    #[tokio::test]
    async fn a_failed_fiber_completes_the_execution_as_a_failure() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Failed {
            error: Some("ErrorA".to_string()),
            cause: Some("the response was invalid".to_string()),
        });
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(
            execution.status.state,
            ExecutionState::Completed(Completion::Failed {
                error: Some("ErrorA".to_string()),
                cause: Some("the response was invalid".to_string())
            })
        );
    }

    /// A stopped frame ends the run `Cancelled`: the frame is the one that knows nothing is still running.
    #[tokio::test]
    async fn a_cancelled_fiber_cancels_the_execution() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Cancelled;
        frame.spec.stop = Some(StopCause::Cancel);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.state, ExecutionState::Cancelled);
    }

    /// Terminal is terminal: a run that already recorded the frame's outcome must not append it again, or an
    /// apply that ran twice would double the log.
    #[tokio::test]
    async fn a_terminal_execution_stages_nothing() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status = ExecutionStatus {
            state: ExecutionState::Completed(Completion::Succeeded {
                output: json!({"total": 3}),
            }),
        };
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 3}),
        });
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a converged run must not append another entry"
        );
    }

    /// The caller's stop reaches the frame first, and the run records that the stop is under way — the frame
    /// is the one that asks the running step to stop. The caller's cause wins over one the frame chose.
    #[tokio::test]
    async fn cancelling_starts_stopping_the_fiber_and_enters_cancelling() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.stop = Some(StopCause::Cancel);
        let mut frame = fiber(&run);
        frame.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the state is a Task",
        )));
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the frame's flag and the run's state, one batch"
        );
        let Object::Fiber(fiber) = &events[0].object else {
            panic!("the frame's flag comes first");
        };
        assert_eq!(
            fiber.spec.stop,
            Some(StopCause::Cancel),
            "the frame is told to stop"
        );
        let Object::Execution(execution) = &events[1].object else {
            panic!("the run's state follows");
        };
        assert_eq!(execution.status.state, ExecutionState::Cancelling);
    }

    /// Once the frame already carries the flag, a repeated look writes nothing: the frame's own reconcile
    /// decides when the run has stopped.
    #[tokio::test]
    async fn a_cancelling_execution_waits_for_its_fiber() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.stop = Some(StopCause::Cancel);
        run.status.state = ExecutionState::Cancelling;
        let mut frame = fiber(&run);
        frame.spec.stop = Some(StopCause::Cancel);
        frame.status.state = ExecutionState::Cancelling;
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the stop is already recorded on both rows"
        );
    }

    /// A stop that reaches the run before its frame exists is the run's own end: there is nothing to hand
    /// the cause to, so waiting for a frame that will never be opened would leave the run running forever.
    #[tokio::test]
    async fn a_stop_with_no_frame_settles_the_run() {
        let version = version("orders", 1, 100);
        let mut cancelled = execution("run-1", &version, json!({}), 100);
        cancelled.spec.stop = Some(StopCause::Cancel);
        let mut terminated = execution("run-2", &version, json!({}), 100);
        terminated.spec.stop = Some(StopCause::Terminate(Termination::inconsistent(
            "the pinned version was recreated",
        )));
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![cancelled, terminated],
            Vec::new(),
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.state, ExecutionState::Cancelled);

        let (batch, _) = stage_with_effects(&reconcile("run-2"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(
            execution.status.state,
            ExecutionState::Terminated {
                termination: Termination::inconsistent("the pinned version was recreated")
            }
        );
    }

    /// A stop the engine decided reaches the frame with its cause and moves the run into `Terminating`, not
    /// `Cancelling`: the state tells a caller which decision is being carried out.
    #[tokio::test]
    async fn a_termination_starts_stopping_the_fiber_and_enters_terminating() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        let termination = Termination::inconsistent("the state is a Task");
        run.spec.stop = Some(StopCause::Terminate(termination.clone()));
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run.clone()],
            vec![fiber(&run)],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the frame's cause and the run's state");
        let Object::Fiber(fiber) = &events[0].object else {
            panic!("the frame's cause comes first");
        };
        assert_eq!(
            fiber.spec.stop,
            Some(StopCause::Terminate(termination.clone()))
        );
        let Object::Execution(execution) = &events[1].object else {
            panic!("the run's state follows");
        };
        assert_eq!(
            execution.status.state,
            ExecutionState::Terminating { termination }
        );
    }

    /// A marked run marks the frame it owns and stops there: removal belongs to the object itself, and the
    /// frame's removal is what wakes the run again.
    #[tokio::test]
    async fn a_marked_execution_marks_its_fiber() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        run.meta.deletion_timestamp = Some(200);
        let mut frame = fiber(&run);
        frame.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "marking the frame is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Fiber(fiber) = &events[0].object else {
            panic!("the entry carries the Fiber");
        };
        assert!(
            fiber.meta.deletion_timestamp.is_some(),
            "the frame is now marked for deletion"
        );
    }

    /// A frame that is already marked holds the run back: the frame's own removal is what wakes the run to
    /// remove itself.
    #[tokio::test]
    async fn a_marked_execution_waits_for_a_marked_fiber() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let mut frame = fiber(&run);
        frame.meta.deletion_timestamp = Some(150);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![frame],
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the frame is already on its way out"
        );
    }

    /// With no frame left, the run removes itself — the last entry of a deletion, after everything it owned
    /// is gone.
    #[tokio::test]
    async fn a_marked_execution_with_no_fiber_removes_itself() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;

        let (batch, _) = stage_with_effects(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
        let Object::Execution(removed) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(removed.meta.deletion_timestamp, Some(200));
    }

    /// A marked run raises its reconciler even after it ended: the state no longer says whether work is
    /// left, and removing the run is still work.
    #[test]
    fn a_marked_terminal_execution_raises_its_reconciler() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        run.meta.deletion_timestamp = Some(200);

        ExecutionTaskDispatcher.changed(&Event::modified(run.clone()), &queue);

        assert_eq!(handed_out(&runnable_tasks), Some(execution_key("run-1")));
    }

    /// The run's own removal raises nothing: it can no longer be read, and it owns nothing that could be.
    #[test]
    fn a_removed_execution_raises_nothing() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);

        ExecutionTaskDispatcher.changed(&Event::deleted(run), &queue);

        assert!(handed_out(&runnable_tasks).is_none());
    }

    /// A frame's change wakes the run that owns it, and a frame's removal does too — that event is how a
    /// marked run learns its frame is gone.
    #[test]
    fn a_fiber_event_wakes_its_execution() {
        let (enqueuer, runnable_tasks, _seams) = queue();
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let frame = fiber(&run);

        ExecutionTaskDispatcher.changed(&Event::modified(frame.clone()), &enqueuer);
        assert_eq!(handed_out(&runnable_tasks), Some(execution_key("run-1")));

        // The first job still holds the run, so the removal is asked of a scheduler that has nothing else
        // waiting on this object.
        let (second, second_jobs, _seams) = queue();
        ExecutionTaskDispatcher.changed(&Event::deleted(frame), &second);
        assert_eq!(handed_out(&second_jobs), Some(execution_key("run-1")));
    }

    /// A step's changes belong to the frame that activated it, so the run is not woken by them.
    #[test]
    fn an_activity_event_raises_no_execution() {
        use spica_protocol::{
            Activity, ActivitySpec, ActivityState, ActivityStatus, Continuation, Ending,
        };

        let (queue, runnable_tasks, _seams) = queue();
        let version = version_with(
            "orders",
            1,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#,
            100,
        );
        let state = spica_asl::StatePath::root().state("Init");
        let definition = version
            .spec
            .compiled
            .states
            .get(&state)
            .cloned()
            .expect("the fixture state is compiled");
        let run = execution("run-1", &version, json!({}), 100);
        let activity_uid = uid("uid-run-1-Init");
        let activity = Activity {
            meta: ObjectMeta::<ActivityKind>::new(
                ObjectName::generated_sequence(
                    run.meta.name.base(),
                    sequence("sequence-run-1-Init"),
                ),
                activity_uid,
                100,
                ObjectRef::<FiberKind>::new(run.meta.name.clone(), uid("uid-fiber-run-1")),
            ),
            spec: ActivitySpec {
                state,
                definition: Box::new(definition),
                input: json!({}),
                variables: Map::new(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Completed {
                    output: Value::Null,
                    continuation: Continuation::End(Ending::Succeed),
                    assigned: None,
                },
                wait_until: None,
            },
        };

        ExecutionTaskDispatcher.changed(&Event::modified(activity), &queue);

        assert!(
            handed_out(&runnable_tasks).is_none(),
            "the run does not own the step"
        );
    }

    #[test]
    fn a_cancelling_execution_raises_its_reconciler() {
        let (queue, runnable_tasks, _seams) = queue();
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status.state = ExecutionState::Cancelling;

        ExecutionTaskDispatcher.changed(&Event::modified(run), &queue);

        assert_eq!(handed_out(&runnable_tasks), Some(execution_key("run-1")));
    }

    /// Deleting marks the run and answers with the marked row; the rows disappear later.
    #[tokio::test]
    async fn deleting_marks_the_execution_and_answers_with_the_marked_row() {
        let version = version("orders", 1, 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version.clone()],
            vec![execution("run-1", &version, json!({}), 100)],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &DeleteExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert!(execution.meta.deletion_timestamp.is_some());
        side_effects.flush();
        let answered = answer.try_recv().expect("the caller is answered");
        assert_eq!(answered.expect("the delete was accepted"), *execution);
    }

    #[tokio::test]
    async fn deleting_an_already_marked_execution_is_refused() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(150);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &DeleteExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "the mark is not overwritten");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::InvalidRequest(_)))
        ));
    }

    #[tokio::test]
    async fn deleting_an_absent_execution_is_refused() {
        let deps = seeded(Vec::new(), Vec::new(), Vec::new(), Vec::new()).await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &DeleteExecution {
                key: execution_key("ghost"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused delete stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::NotFound(_)))
        ));
    }

    /// Cancelling records the intent on the run and answers with the row carrying it; carrying it out is the
    /// run's and the frame's own work.
    #[tokio::test]
    async fn cancelling_marks_the_spec_and_answers_with_the_marked_row() {
        let version = version("orders", 1, 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version.clone()],
            vec![execution("run-1", &version, json!({}), 100)],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(
            execution.spec.stop,
            Some(StopCause::Cancel),
            "the spec records the caller's wish"
        );
        assert_eq!(
            execution.status.state,
            ExecutionState::Running,
            "accepting a cancel is not carrying it out"
        );
        side_effects.flush();
        let answered = answer.try_recv().expect("the caller is answered");
        assert_eq!(answered.expect("the cancel was accepted"), *execution);
    }

    #[tokio::test]
    async fn cancelling_an_absent_execution_is_refused() {
        let deps = seeded(Vec::new(), Vec::new(), Vec::new(), Vec::new()).await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CancelExecution {
                key: execution_key("ghost"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused cancel stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::NotFound(_)))
        ));
    }

    #[tokio::test]
    async fn cancelling_a_terminal_execution_is_refused() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status.state = ExecutionState::Completed(Completion::Succeeded { output: json!({}) });
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused cancel stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::InvalidRequest(_)))
        ));
    }

    #[tokio::test]
    async fn cancelling_an_already_cancelling_execution_is_refused() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.stop = Some(StopCause::Cancel);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused cancel stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::InvalidRequest(_)))
        ));
    }

    #[tokio::test]
    async fn cancelling_an_execution_that_is_being_deleted_is_refused() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(150);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused cancel stages nothing");
        side_effects.flush();
        assert!(matches!(
            answer.try_recv(),
            Ok(Err(ExecutionError::InvalidRequest(_)))
        ));
    }
}
