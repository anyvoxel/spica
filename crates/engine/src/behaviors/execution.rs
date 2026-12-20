use std::collections::HashSet;

use async_trait::async_trait;
use serde_json::{Map, Value};
use spica_asl::StateMachine;
use tracing::{debug, info};

use spica_protocol::{
    Activity, ActivityPhase, ActivitySpec, ActivityStatus, ChangeKind, Event, Execution,
    ExecutionPhase, ExecutionSpec, ExecutionStatus, FlowVersion, Object, ObjectKey, ObjectKind,
    ObjectMeta, ObjectName, ObjectRef,
};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Reply, Task};

/// Answers Execution requests, and queues the work that advances the runs they produce.
pub struct ExecutionTaskDispatcher;

impl TaskDispatcher for ExecutionTaskDispatcher {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        match &event.object {
            Object::Execution(execution)
                if event.kind != ChangeKind::Deleted
                    && (execution.status.phase == ExecutionPhase::Running
                        || execution.status.phase == ExecutionPhase::Cancelling
                        || execution.meta.deletion_timestamp.is_some()) =>
            {
                // A run that was marked for deletion still has work: removing what it owns, and then
                // itself. Its terminal status no longer means there is nothing left to do. A cancelling
                // run likewise still has children to finish.
                queue.enqueue(Box::new(ExecutionReconciler {
                    key: execution.meta.key(),
                }));
            }
            // A terminal run has nothing left to advance, and a removed one cannot be read.
            Object::Execution(_) => {}
            // An Activity is a step of the run that owns it, so its outcome is read from there — and its
            // removal, in particular, is what tells the run its last child is gone.
            Object::Activity(activity) => {
                if let Some(owner) = &activity.meta.owner {
                    queue.enqueue(Box::new(ExecutionReconciler {
                        key: ObjectKey::new(owner.kind, owner.name.clone()),
                    }));
                }
            }
            Object::Flow(_) | Object::FlowVersion(_) => {}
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
            Request::CreateFlow { .. } | Request::PublishFlowVersion { .. } => false,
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

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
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
        let version_key = FlowVersion::key(&self.flow, version);
        let Some(flow_version) = ctx.txn().get_flow_version(&version_key).await? else {
            // A run needs a definition to execute; a version that was never published cannot be one.
            let error = ExecutionError::NotFound(version_key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        let execution = Execution {
            meta: ObjectMeta::new(self.key.clone(), ctx.next_uid(), ctx.now()),
            spec: ExecutionSpec {
                flow_version: ObjectRef {
                    kind: ObjectKind::FlowVersion,
                    name: flow_version.meta.name.clone(),
                    uid: flow_version.meta.uid.clone(),
                },
                input: self.input.clone(),
                cancel: false,
            },
            status: ExecutionStatus {
                phase: ExecutionPhase::Running,
                variables: Map::new(),
                output: None,
                reason: None,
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
/// marks the Activity it owns and removes itself only once nothing it owned is left. So the caller hears
/// that the deletion was accepted, and later sees the row disappear.
struct DeleteExecution {
    key: ObjectKey,
    reply: Reply<Execution>,
}

#[async_trait]
impl Task for DeleteExecution {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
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
        execution.meta.generation += 1;
        execution.meta.updated_at = now;
        info!(execution = %self.key, "marked an execution for deletion");
        ctx.txn().update_execution(execution.clone());
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(execution));
        Ok(())
    }
}

/// Record that the caller asked the Execution to stop.
///
/// The write is only the intent: `spec.cancel` says what the caller wants, and the run's own reconciler
/// carries it out — no new state is activated, the running one is asked to stop, and the run ends
/// `Cancelled` once nothing it owns is still running. So the caller hears that the cancel was accepted,
/// with the row that carries the flag, and keeps reading the run's phase.
struct CancelExecution {
    key: ObjectKey,
    reply: Reply<Execution>,
}

#[async_trait]
impl Task for CancelExecution {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(mut execution) = ctx.txn().get_execution(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        let refusal = if execution.meta.deletion_timestamp.is_some() {
            Some(format!("the execution {} is being deleted", self.key))
        } else if execution.spec.cancel {
            Some(format!(
                "the execution {} is already being cancelled",
                self.key
            ))
        } else if execution.status.phase != ExecutionPhase::Running {
            Some(format!(
                "the execution {} has already reached {:?}",
                self.key, execution.status.phase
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
        execution.spec.cancel = true;
        execution.meta.generation += 1;
        execution.meta.updated_at = now;
        info!(execution = %self.key, "asked an execution to cancel");
        ctx.txn().update_execution(execution.clone());
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(execution));
        Ok(())
    }
}

/// Reconciles an Execution: it walks from `StartAt` over the Activities the run owns, activating the first
/// state that has not run and following each completed state's transition to the next.
///
/// Activation is kept out of the request so a create stays one cheap write; the definition is read only
/// once the run exists, and anything unreadable fails the run rather than the request.
struct ExecutionReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for ExecutionReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(mut execution) = ctx.txn().get_execution(&self.key).await? else {
            return Ok(());
        };
        // A marked run is finishing, whatever its status says: its job now is to leave.
        if execution.meta.deletion_timestamp.is_some() {
            return self.reconcile_deletion(ctx, execution).await;
        }
        // A run the caller asked to stop stops activating and converges on its children reaching their end,
        // whether it is already `Cancelling` or the flag arrived while the run was still `Running`.
        if execution.spec.cancel {
            return self.reconcile_cancel(ctx, execution).await;
        }
        if execution.status.phase != ExecutionPhase::Running {
            return Ok(());
        }
        let version_key = ObjectKey::new(
            execution.spec.flow_version.kind,
            execution.spec.flow_version.name.clone(),
        );
        let Some(version) = ctx.txn().get_flow_version(&version_key).await? else {
            return self.mark_failed(
                ctx,
                execution,
                format!("the pinned version {version_key} no longer exists"),
            );
        };
        if version.meta.uid != execution.spec.flow_version.uid {
            return self.mark_failed(
                ctx,
                execution,
                format!(
                    "the pinned version {version_key} was recreated after this run was pinned to it"
                ),
            );
        }
        let machine: StateMachine = match serde_json::from_str(&version.spec.definition) {
            Ok(machine) => machine,
            Err(error) => {
                return self.mark_failed(
                    ctx,
                    execution,
                    format!("the definition of {version_key} is not a state machine: {error}"),
                );
            }
        };
        // TODO: `Activity::key` addresses an Activity by its state name, but a State may run more than once
        // (loops, retries, revisits), so `{execution}.{state}` will collide. The address needs a
        // per-activation identity — the predecessor's address or a sequence number — before non-linear
        // state machines reach here. Until then a revisit is a cycle: `Next` alone could never end it.
        // TODO: the walk re-derives where the run stands by starting at `StartAt` and reading every Activity
        // it owns, so the cost grows with the chain and the log records no position. The real model keeps
        // the run's current step on the Execution — the state it is entering, advanced as each Activity
        // completes — so a wake-up reads only the step it waits on, and a repeated state is the definition's
        // business rather than something the walk has to reject.
        let mut state = machine.start_at.clone();
        let mut input = execution.spec.input.clone();
        let mut variables = execution.status.variables.clone();
        let mut variables_changed = false;
        let mut visited = HashSet::new();
        loop {
            if !visited.insert(state.clone()) {
                return self.mark_failed(
                    ctx,
                    execution,
                    format!("the run returns to the state {state:?}, so it would never end"),
                );
            }
            let activity_key = Activity::key(&execution.meta.name, &state);
            let Some(activity) = ctx.txn().get_activity(&activity_key).await? else {
                // The walk reached a state no Activity has run yet: it becomes the next step, carrying the
                // output of the state that led here (or the run's own input, for `StartAt`), and a snapshot
                // of the variables the states it passed assigned.
                let now = ctx.now();
                let owner = ObjectRef {
                    kind: ObjectKind::Execution,
                    name: execution.meta.name.clone(),
                    uid: execution.meta.uid.clone(),
                };
                if variables_changed {
                    execution.status.variables = variables.clone();
                    execution.meta.generation += 1;
                    execution.meta.updated_at = now;
                    ctx.txn().update_execution(execution);
                }
                debug!(execution = %self.key, state = %state, "activated a state");
                let uid = ctx.next_uid();
                ctx.txn().create_activity(Activity {
                    meta: ObjectMeta::new(activity_key, uid, now).with_owner(owner),
                    spec: ActivitySpec {
                        state: state.clone(),
                        input,
                        variables,
                        cancel: false,
                    },
                    status: ActivityStatus {
                        phase: ActivityPhase::Running,
                        output: None,
                        next: None,
                        assigned: None,
                        reason: None,
                    },
                });
                return Ok(());
            };
            match activity.status.phase {
                // The Activity has not finished; its own change brings this task back. A cancelling one is
                // still stopping, so the run has nothing to read from it yet.
                ActivityPhase::Running | ActivityPhase::Cancelling => return Ok(()),
                ActivityPhase::Completed => {
                    // The state's assignments become part of the run's scope, so the state it goes to reads
                    // them. Merging is an overwrite, which makes re-walking a finished chain a no-op.
                    if let Some(assigned) = &activity.status.assigned
                        && !assigned.is_empty()
                    {
                        for (name, value) in assigned {
                            debug!(execution = %self.key, state = %state, variable = %name, "merged an assigned variable");
                            variables.insert(name.clone(), value.clone());
                        }
                        variables_changed = true;
                    }
                    let Some(next) = &activity.status.next else {
                        info!(execution = %self.key, "an execution completed");
                        execution.status = ExecutionStatus {
                            phase: ExecutionPhase::Completed,
                            variables,
                            output: activity.status.output.clone(),
                            reason: None,
                        };
                        execution.meta.generation += 1;
                        execution.meta.updated_at = ctx.now();
                        ctx.txn().update_execution(execution);
                        return Ok(());
                    };
                    input = activity.status.output.clone().unwrap_or_default();
                    debug!(execution = %self.key, from = %state, to = %next, "followed a state transition");
                    state = next.clone();
                }
                ActivityPhase::Failed => {
                    let reason = activity
                        .status
                        .reason
                        .clone()
                        .unwrap_or_else(|| "the activity failed".to_string());
                    return self.mark_failed(ctx, execution, reason);
                }
                // Unreachable while the run itself is not cancelling: a child only reaches this phase by its
                // own reconcile after the run marked it, and the run's flag routes above.
                ActivityPhase::Cancelled => return Ok(()),
            }
        }
    }
}

impl ExecutionReconciler {
    /// Converge a run the caller asked to stop: ask every Activity it owns that is still running to stop,
    /// and end the run once none of them are still running.
    ///
    /// The run never writes its children's phase itself. It records the request on the child's `spec`, the
    /// child's own reconcile records `Cancelled`, and the child's change is what wakes this task to look
    /// again — so both halves of the cancel are on the log, and a crash between them replays the half that
    /// is missing.
    async fn reconcile_cancel(
        &self,
        ctx: &mut ReconcileCtx,
        mut execution: Execution,
    ) -> Result<(), ExecutionError> {
        let owned: Vec<Activity> = ctx
            .txn()
            .list_activities()
            .await?
            .into_iter()
            .filter(|activity| {
                activity.meta.owner.as_ref().is_some_and(|owner| {
                    owner.kind == ObjectKind::Execution
                        && owner.name == execution.meta.name
                        && owner.uid == execution.meta.uid
                })
            })
            .collect();
        let running: Vec<Activity> = owned
            .into_iter()
            .filter(|activity| {
                activity.status.phase == ActivityPhase::Running
                    || activity.status.phase == ActivityPhase::Cancelling
            })
            .collect();
        if running.is_empty() {
            if execution.status.phase == ExecutionPhase::Running
                || execution.status.phase == ExecutionPhase::Cancelling
            {
                info!(execution = %self.key, "an execution was cancelled");
                execution.status = ExecutionStatus {
                    phase: ExecutionPhase::Cancelled,
                    variables: std::mem::take(&mut execution.status.variables),
                    output: None,
                    reason: None,
                };
                execution.meta.generation += 1;
                execution.meta.updated_at = ctx.now();
                ctx.txn().update_execution(execution);
            }
            return Ok(());
        }
        for mut activity in running {
            if activity.spec.cancel {
                // Its own reconcile will record the end; that event wakes this task to look again.
                debug!(execution = %self.key, activity = %activity.meta.key(), "waiting for a cancelled activity to stop");
                continue;
            }
            let now = ctx.now();
            activity.spec.cancel = true;
            activity.meta.generation += 1;
            activity.meta.updated_at = now;
            info!(execution = %self.key, activity = %activity.meta.key(), "asked an activity to cancel");
            ctx.txn().update_activity(activity);
        }
        if execution.status.phase == ExecutionPhase::Running {
            info!(execution = %self.key, "an execution is cancelling");
            execution.status.phase = ExecutionPhase::Cancelling;
            execution.meta.generation += 1;
            execution.meta.updated_at = ctx.now();
            ctx.txn().update_execution(execution);
        }
        Ok(())
    }

    /// Converge a marked run towards deletion: mark every Activity it owns, and remove the run itself once
    /// none are left.
    ///
    /// Ownership is read from the Activity's own `owner` reference rather than from the run's definition:
    /// what the run started is a fact about the child, and the pinned version has no say in whether the
    /// child can be found while the run is going away.
    ///
    /// The run never removes its children. A marked Activity is removed by the Activity's own reconciler,
    /// and the `Deleted` event that follows is what brings this task back to look again. Both marks are on
    /// the log, so a crash on either side is settled by the replay raising that half again.
    async fn reconcile_deletion(
        &self,
        ctx: &mut ReconcileCtx,
        execution: Execution,
    ) -> Result<(), ExecutionError> {
        let owned: Vec<Activity> = ctx
            .txn()
            .list_activities()
            .await?
            .into_iter()
            .filter(|activity| {
                activity.meta.owner.as_ref().is_some_and(|owner| {
                    owner.kind == ObjectKind::Execution
                        && owner.name == execution.meta.name
                        && owner.uid == execution.meta.uid
                })
            })
            .collect();
        if owned.is_empty() {
            info!(execution = %self.key, "an execution was removed");
            ctx.txn().delete_execution(execution);
            return Ok(());
        }
        for mut activity in owned {
            if activity.meta.deletion_timestamp.is_some() {
                // Its own reconciler will remove it; that event wakes this task to look again.
                debug!(execution = %self.key, activity = %activity.meta.key(), "waiting for a marked activity to be removed");
                continue;
            }
            let now = ctx.now();
            activity.meta.deletion_timestamp = Some(now);
            activity.meta.generation += 1;
            activity.meta.updated_at = now;
            info!(execution = %self.key, activity = %activity.meta.key(), "marked an activity for deletion");
            ctx.txn().update_activity(activity);
        }
        Ok(())
    }

    /// Record that the run cannot go on: it ends `Failed` and carries the reason.
    fn mark_failed(
        &self,
        ctx: &mut ReconcileCtx,
        mut execution: Execution,
        reason: String,
    ) -> Result<(), ExecutionError> {
        info!(execution = %self.key, %reason, "an execution failed");
        execution.status = ExecutionStatus {
            phase: ExecutionPhase::Failed,
            variables: std::mem::take(&mut execution.status.variables),
            output: None,
            reason: Some(reason),
        };
        execution.meta.generation += 1;
        execution.meta.updated_at = ctx.now();
        ctx.txn().update_execution(execution);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;

    use crate::runtime::SideEffects;
    use crate::runtime::deps::Deps;
    use crate::runtime::job::Job;
    use crate::runtime::scheduler::Scheduler;
    use crate::testing::flow;
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{Batch, ChangeKind, Flow, ObjectUid};
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;

    /// A Pass that ends the run.
    const PASS_END: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

    async fn stage(task: &dyn Task, deps: &Deps) -> (Batch, SideEffects) {
        let mut ctx = ReconcileCtx::new(deps);
        task.reconcile(&mut ctx)
            .await
            .expect("the reconcile succeeds");
        let side_effects = ctx.take_side_effects();
        (ctx.into_batch(), side_effects)
    }

    /// A projection holding the rows a test starts from.
    async fn seeded(
        flows: Vec<Flow>,
        versions: Vec<FlowVersion>,
        executions: Vec<Execution>,
        activities: Vec<Activity>,
    ) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        for flow in flows {
            txn.create_flow(flow);
        }
        for version in versions {
            txn.create_flow_version(version);
        }
        for execution in executions {
            txn.create_execution(execution);
        }
        for activity in activities {
            txn.create_activity(activity);
        }
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        Deps::new(storage)
    }

    fn flow_name(name: &str) -> ObjectName {
        ObjectName::new(name).expect("the fixture name is valid")
    }

    fn execution_key(name: &str) -> ObjectKey {
        ObjectKey::new(ObjectKind::Execution, flow_name(name))
    }

    /// A version of `flow` owned by it, the shape a publish leaves behind.
    fn version_with(flow: &str, number: u64, definition: &str, now: i64) -> FlowVersion {
        let flow = flow_name(flow);
        FlowVersion::new(
            ObjectMeta::new(
                FlowVersion::key(&flow, number),
                ObjectUid::new(format!("uid-{flow}.v{number}")),
                now,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Flow,
                name: flow.clone(),
                uid: ObjectUid::new(format!("uid-{flow}")),
            }),
            number,
            definition,
        )
    }

    fn version(flow: &str, number: u64, now: i64) -> FlowVersion {
        version_with(flow, number, "{}", now)
    }

    fn execution(name: &str, version: &FlowVersion, input: Value, now: i64) -> Execution {
        Execution {
            meta: ObjectMeta::new(
                execution_key(name),
                ObjectUid::new(format!("uid-{name}")),
                now,
            ),
            spec: ExecutionSpec {
                flow_version: ObjectRef {
                    kind: ObjectKind::FlowVersion,
                    name: version.meta.name.clone(),
                    uid: version.meta.uid.clone(),
                },
                input,
                cancel: false,
            },
            status: ExecutionStatus {
                phase: ExecutionPhase::Running,
                variables: Map::new(),
                output: None,
                reason: None,
            },
        }
    }

    fn activity(
        execution: &Execution,
        state: &str,
        phase: ActivityPhase,
        output: Option<Value>,
        reason: Option<&str>,
    ) -> Activity {
        Activity {
            meta: ObjectMeta::new(
                Activity::key(&execution.meta.name, state),
                ObjectUid::new(format!("uid-{}-{state}", execution.meta.name)),
                execution.meta.created_at,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Execution,
                name: execution.meta.name.clone(),
                uid: execution.meta.uid.clone(),
            }),
            spec: ActivitySpec {
                state: state.to_string(),
                input: execution.spec.input.clone(),
                variables: execution.status.variables.clone(),
                cancel: false,
            },
            status: ActivityStatus {
                phase,
                output,
                next: None,
                assigned: None,
                reason: reason.map(ToString::to_string),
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

        let (batch, side_effects) = stage(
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
        assert_eq!(execution.meta.generation, 1);
        assert!(!execution.meta.uid.as_str().is_empty(), "a uid was minted");
        assert_eq!(execution.spec.flow_version.kind, ObjectKind::FlowVersion);
        assert_eq!(execution.spec.flow_version.name.as_str(), "orders.v1");
        assert_eq!(
            execution.spec.flow_version.uid.as_str(),
            "uid-orders.v1",
            "the row pins the version's own incarnation"
        );
        assert_eq!(execution.status.phase, ExecutionPhase::Running);
        assert_eq!(execution.spec.input, json!({"order": "a"}));
        assert_eq!(execution.status.output, None);
        assert_eq!(execution.status.reason, None);

        side_effects.flush();
        let answered = answer
            .await
            .expect("the caller was answered")
            .expect("the write is durable");
        assert_eq!(
            &answered, execution,
            "the caller hears yes with the row the entry carries"
        );
    }

    /// An explicit version is the one pinned, even when the Flow has moved on: a caller re-running history
    /// is asking for that definition, not for the newest one.
    #[tokio::test]
    async fn an_explicit_version_is_the_one_pinned() {
        let mut orders = flow("orders", 100);
        orders.status.latest_version = 3;
        let deps = seeded(
            vec![orders],
            vec![
                version("orders", 1, 100),
                version("orders", 2, 100),
                version("orders", 3, 100),
            ],
            Vec::new(),
            Vec::new(),
        )
        .await;

        let (batch, _side_effects) = stage(&create("run-1", "orders", Some(2)), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.spec.flow_version.name.as_str(), "orders.v2");
        assert_eq!(execution.spec.flow_version.uid.as_str(), "uid-orders.v2");
    }

    /// A name that is taken is refused, not taken over: the caller hears which run it collided with, and
    /// nothing is staged.
    #[tokio::test]
    async fn creating_an_existing_execution_is_refused() {
        let version = version("orders", 1, 100);
        let existing = execution("run-1", &version, json!({}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![existing],
            Vec::new(),
        )
        .await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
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
            "a task that writes nothing must not append an entry"
        );
        side_effects.flush();
        let error = answer
            .await
            .expect("the task answered")
            .expect_err("the name is taken");
        assert!(matches!(error, ExecutionError::AlreadyExists(_)));
    }

    /// The Flow has to exist to resolve "latest" from it; a request naming one that was never created is
    /// refused, and nothing is staged.
    #[tokio::test]
    async fn an_absent_flow_is_refused() {
        let deps = seeded(Vec::new(), Vec::new(), Vec::new(), Vec::new()).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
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

        assert!(batch.events().is_empty(), "nothing to pin a run to");
        side_effects.flush();
        let error = answer
            .await
            .expect("the task answered")
            .expect_err("the flow does not exist");
        assert!(matches!(error, ExecutionError::NotFound(_)));
    }

    /// A version that was never published cannot be executed, whichever way it was named.
    #[tokio::test]
    async fn a_version_that_was_never_published_is_refused() {
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version("orders", 1, 100)],
            Vec::new(),
            Vec::new(),
        )
        .await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: Some(7),
                input: json!({}),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "nothing to pin a run to");
        side_effects.flush();
        let error = answer
            .await
            .expect("the task answered")
            .expect_err("the version does not exist");
        assert!(matches!(error, ExecutionError::NotFound(_)));
    }

    /// A run with nothing run yet activates its `StartAt` state: the Activity is created for it, owned by
    /// this incarnation, and started with the run's own input.
    #[tokio::test]
    async fn a_running_execution_activates_its_start_state_with_its_input() {
        let version = version_with("orders", 1, PASS_END, 100);
        let run = execution("run-1", &version, json!({"order": "a"}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run.clone()],
            Vec::new(),
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "activation is the Activity's entry");
        assert_eq!(events[0].kind, ChangeKind::Created);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            activity.meta.key(),
            Activity::key(&run.meta.name, "Init"),
            "the start state is the one activated"
        );
        assert_eq!(activity.spec.state, "Init");
        assert_eq!(activity.status.phase, ActivityPhase::Running);
        assert_eq!(activity.spec.input, json!({"order": "a"}));
        assert_eq!(activity.status.output, None);
        let owner = activity
            .meta
            .owner
            .as_ref()
            .expect("the activity names its run");
        assert_eq!(owner.kind, ObjectKind::Execution);
        assert_eq!(owner.name, run.meta.name);
        assert_eq!(owner.uid, run.meta.uid, "the owner is this incarnation");
    }

    /// A completed Activity ends the run, and its output becomes the run's output: the run reads the result
    /// back rather than deriving one.
    #[tokio::test]
    async fn a_completed_activity_completes_the_run_with_its_output() {
        let version = version_with("orders", 1, PASS_END, 100);
        let run = execution("run-1", &version, json!({"order": "a"}), 100);
        let done = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({"total": 3})),
            None,
        );
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![done],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the run's outcome is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Execution(execution) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Completed);
        assert_eq!(execution.status.output, Some(json!({"total": 3})));
        assert_eq!(execution.status.reason, None);
        assert_eq!(execution.meta.generation, 2, "the completion moved it once");
    }

    /// A completed Activity that names `Next` does not end the run: the walk activates that state, started
    /// with what the completed state produced.
    #[tokio::test]
    async fn a_completed_activity_with_next_activates_the_next_state_with_its_output() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version_with("orders", 1, definition, 100);
        let run = execution("run-1", &version, json!({"order": "a"}), 100);
        let mut done = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({"order": "a"})),
            None,
        );
        done.status.next = Some("After".to_string());
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run.clone()],
            vec![done],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "activating the next state is one entry");
        assert_eq!(events[0].kind, ChangeKind::Created);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(
            activity.meta.key(),
            Activity::key(&run.meta.name, "After"),
            "the next state is the one activated"
        );
        assert_eq!(activity.spec.state, "After");
        assert_eq!(
            activity.spec.input,
            json!({"order": "a"}),
            "the next state receives the previous output"
        );
        assert_eq!(activity.status.phase, ActivityPhase::Running);
    }

    /// What a completed state assigned joins the run's scope before the next state is activated, and both
    /// writes ride the same batch: the child's snapshot cannot outlive a crash that lost the run's scope.
    #[tokio::test]
    async fn an_assignment_is_merged_into_the_run_before_the_next_state_activates() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version_with("orders", 1, definition, 100);
        let run = execution("run-1", &version, json!({"order": "a"}), 100);
        let mut done = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({"order": "a"})),
            None,
        );
        done.status.next = Some("After".to_string());
        let mut assigned = Map::new();
        assigned.insert("memo".to_string(), json!("a-memo"));
        done.status.assigned = Some(assigned);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run.clone()],
            vec![done],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the run's scope and the next state are written together"
        );
        let Object::Execution(execution) = &events[0].object else {
            panic!("the first entry carries the Execution");
        };
        assert_eq!(
            execution.status.variables.get("memo"),
            Some(&json!("a-memo")),
            "the run keeps what the state assigned"
        );
        let Object::Activity(activity) = &events[1].object else {
            panic!("the second entry carries the Activity");
        };
        assert_eq!(activity.spec.state, "After");
        assert_eq!(
            activity.spec.variables.get("memo"),
            Some(&json!("a-memo")),
            "the next state enters with the merged scope"
        );
    }

    /// The walk reads the whole completed chain in one look: two finished Activities lead straight to the
    /// run's outcome, without staging an intermediate activation.
    #[tokio::test]
    async fn a_completed_chain_completes_the_run_with_the_last_output() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version_with("orders", 1, definition, 100);
        let run = execution("run-1", &version, json!({"order": "a"}), 100);
        let mut init = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({"order": "a"})),
            None,
        );
        init.status.next = Some("After".to_string());
        let after = activity(
            &run,
            "After",
            ActivityPhase::Completed,
            Some(json!({"memo": "a-done"})),
            None,
        );
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![init, after],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the run's outcome is one entry");
        let Object::Execution(execution) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Completed);
        assert_eq!(execution.status.output, Some(json!({"memo": "a-done"})));
    }

    /// A definition whose `Next` leads back to a state the walk already visited could never end, so the run
    /// fails instead of activating states forever.
    #[tokio::test]
    async fn a_run_that_returns_to_a_state_fails() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","Next":"Init"}
        }}"#;
        let version = version_with("orders", 1, definition, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let mut init = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({})),
            None,
        );
        init.status.next = Some("After".to_string());
        let mut after = activity(
            &run,
            "After",
            ActivityPhase::Completed,
            Some(json!({})),
            None,
        );
        after.status.next = Some("Init".to_string());
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![init, after],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Failed);
        let reason = execution
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("returns to the state"),
            "the reason says the run would never end: {reason}"
        );
    }

    /// A failed Activity fails the run with the same reason, so the caller learns why through the row it
    /// polls.
    #[tokio::test]
    async fn a_failed_activity_fails_the_run_with_the_same_reason() {
        let version = version_with("orders", 1, PASS_END, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let done = activity(
            &run,
            "Init",
            ActivityPhase::Failed,
            None,
            Some("the state is a Task"),
        );
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![done],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Failed);
        assert_eq!(
            execution.status.reason.as_deref(),
            Some("the state is a Task")
        );
        assert_eq!(execution.status.output, None);
    }

    /// An Activity that is still running means the run has nothing to write: waiting is not a change.
    #[tokio::test]
    async fn a_running_activity_leaves_the_run_alone() {
        let version = version_with("orders", 1, PASS_END, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let waiting = activity(&run, "Init", ActivityPhase::Running, None, None);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![waiting],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a waiting run must not append an entry"
        );
    }

    /// A run that already ended is never advanced again, however often its change comes back around.
    #[tokio::test]
    async fn a_terminal_run_stages_nothing() {
        let version = version_with("orders", 1, PASS_END, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status = ExecutionStatus {
            phase: ExecutionPhase::Completed,
            variables: Map::new(),
            output: Some(json!({"total": 3})),
            reason: None,
        };
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a terminal run must not append an entry"
        );
    }

    /// A definition that does not parse cannot even name a `StartAt`, so the run fails without an Activity.
    #[tokio::test]
    async fn a_definition_that_does_not_parse_fails_the_run() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "the failure is the run's entry");
        let Object::Execution(execution) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Failed);
        let reason = execution
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("not a state machine"),
            "the reason says what was read: {reason}"
        );
    }

    /// The uid in the reference is what keeps a recreated version from being followed: the name still
    /// resolves, but it is not the incarnation this run was pinned to.
    #[tokio::test]
    async fn a_pinned_version_that_was_recreated_fails_the_run() {
        let version = version_with("orders", 1, PASS_END, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.flow_version.uid = ObjectUid::new("uid-stale");
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let Object::Execution(execution) = &batch.events()[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Failed);
        let reason = execution
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("recreated"),
            "the reason names the stale pin: {reason}"
        );
    }

    /// A delete request stages exactly one change — the mark — and answers with the row it staged. What
    /// leaves the projection is the run's reconciler's business, after the caller has already been answered.
    #[tokio::test]
    async fn deleting_marks_the_execution_and_answers_with_the_marked_row() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &DeleteExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "a delete is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Execution(marked) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        let marked_at = marked
            .meta
            .deletion_timestamp
            .expect("the row carries the mark");
        assert_eq!(marked.meta.generation, 2, "the mark moved it once");
        assert_eq!(marked.meta.updated_at, marked_at);
        assert_eq!(
            marked.status.phase,
            ExecutionPhase::Running,
            "the mark is the only change"
        );

        side_effects.flush();
        let answered = answer
            .await
            .expect("the caller was answered")
            .expect("the mark is durable");
        assert_eq!(
            &answered, marked,
            "the caller hears yes with the marked row"
        );
    }

    /// A run that is already being deleted is refused: asking again would only move a mark that is already
    /// doing its work.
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
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &DeleteExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refusal writes nothing");
        side_effects.flush();
        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("the run is already being deleted");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    }

    /// There is nothing to mark when the run does not exist, and nothing is written.
    #[tokio::test]
    async fn deleting_an_absent_execution_is_refused() {
        let deps = seeded(Vec::new(), Vec::new(), Vec::new(), Vec::new()).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &DeleteExecution {
                key: execution_key("ghost"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refusal writes nothing");
        side_effects.flush();
        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("there is nothing to delete");
        assert!(matches!(error, ExecutionError::NotFound(_)));
    }

    /// A marked run marks the Activity it owns and stops there, even when the run already ended: removal
    /// belongs to the object itself, and the Activity's removal is what wakes the run again.
    #[tokio::test]
    async fn a_marked_execution_marks_the_activity_it_owns() {
        let version = version_with("orders", 1, PASS_END, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status = ExecutionStatus {
            phase: ExecutionPhase::Completed,
            variables: Map::new(),
            output: Some(json!({})),
            reason: None,
        };
        run.meta.deletion_timestamp = Some(200);
        let done = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({})),
            None,
        );
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![done],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "marking the child is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(activity.meta.deletion_timestamp.is_some());
        assert_eq!(activity.meta.generation, 2, "the mark moved it once");
    }

    /// A child that is already marked holds the run back: the child's own removal is what wakes the run to
    /// remove itself.
    #[tokio::test]
    async fn a_marked_execution_waits_for_a_marked_activity() {
        let version = version_with("orders", 1, PASS_END, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let mut waiting = activity(&run, "Init", ActivityPhase::Running, None, None);
        waiting.meta.deletion_timestamp = Some(150);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![waiting],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the child is already on its way out"
        );
    }

    /// With nothing left that the run owns, the run removes itself — the last entry of a deletion.
    #[tokio::test]
    async fn a_marked_execution_with_no_activity_removes_itself() {
        let version = version_with("orders", 1, PASS_END, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
        let Object::Execution(removed) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(removed.meta.deletion_timestamp, Some(200));
    }

    /// An Activity that belongs to another incarnation is not this run's to wait for: it lets the run
    /// remove itself without touching a row it never owned.
    #[tokio::test]
    async fn a_marked_execution_removes_itself_when_nothing_owned_is_left() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let mut foreign = activity(&run, "Init", ActivityPhase::Running, None, None);
        foreign
            .meta
            .owner
            .as_mut()
            .expect("the fixture names an owner")
            .uid = ObjectUid::new("uid-other");
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            vec![foreign],
        )
        .await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
    }

    /// A marked run whose pinned version is gone still removes itself: deletion is not a run outcome, so it
    /// must not fail the run on the way out.
    #[tokio::test]
    async fn a_marked_execution_whose_version_is_gone_removes_itself() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let deps = seeded(Vec::new(), Vec::new(), vec![run], Vec::new()).await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, ChangeKind::Deleted);
    }

    /// Ownership is read from the Activity itself, so a run can still find and mark its child when the
    /// pinned version no longer names it.
    #[tokio::test]
    async fn a_marked_execution_marks_its_activity_without_reading_the_version() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.meta.deletion_timestamp = Some(200);
        let waiting = activity(&run, "Init", ActivityPhase::Running, None, None);
        let deps = seeded(Vec::new(), Vec::new(), vec![run], vec![waiting]).await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "marking the child is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(marked) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert!(marked.meta.deletion_timestamp.is_some());
    }

    /// A marked run raises its reconciler even after it ended: the status no longer says whether work is
    /// left, and removing the run is still work.
    #[test]
    fn a_marked_terminal_execution_raises_its_reconciler() {
        let (queue, jobs) = queue();
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status.phase = ExecutionPhase::Completed;
        run.meta.deletion_timestamp = Some(200);

        ExecutionTaskDispatcher.changed(&Event::modified(run), &queue);

        assert_eq!(queued(&jobs), Some(execution_key("run-1")));
    }

    /// The run's own removal raises nothing: it can no longer be read, and it owns nothing that could be.
    #[test]
    fn a_removed_execution_raises_nothing() {
        let (queue, jobs) = queue();
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);

        ExecutionTaskDispatcher.changed(&Event::deleted(run), &queue);

        assert!(queued(&jobs).is_none());
    }

    /// An Activity's removal wakes the run that owned it — the event through which a marked run learns its
    /// last child is gone.
    #[test]
    fn a_removed_activity_wakes_its_execution() {
        let (queue, jobs) = queue();
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let done = activity(&run, "Init", ActivityPhase::Completed, None, None);

        ExecutionTaskDispatcher.changed(&Event::deleted(done), &queue);

        assert_eq!(queued(&jobs), Some(execution_key("run-1")));
    }

    /// A cancel request stages exactly one change — the flag on the spec — and answers with the row it
    /// staged. Stopping the run is the run's own reconcile, after the caller has already been answered.
    #[tokio::test]
    async fn cancelling_marks_the_spec_and_answers_with_the_marked_row() {
        let version = version("orders", 1, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "a cancel is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Execution(marked) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert!(marked.spec.cancel, "the spec carries the caller's intent");
        assert_eq!(
            marked.status.phase,
            ExecutionPhase::Running,
            "the run has not moved yet"
        );
        assert_eq!(marked.meta.generation, 2, "the flag moved it once");

        side_effects.flush();
        let answered = answer
            .await
            .expect("the caller was answered")
            .expect("the flag is durable");
        assert_eq!(
            &answered, marked,
            "the caller hears yes with the marked row"
        );
    }

    /// There is nothing to cancel when the run does not exist, and nothing is written.
    #[tokio::test]
    async fn cancelling_an_absent_execution_is_refused() {
        let deps = seeded(Vec::new(), Vec::new(), Vec::new(), Vec::new()).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CancelExecution {
                key: execution_key("ghost"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refusal writes nothing");
        side_effects.flush();
        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("there is nothing to cancel");
        assert!(matches!(error, ExecutionError::NotFound(_)));
    }

    /// A run that already reached its end has nothing to stop, and saying so is better than marking a
    /// terminal row as if it could still move.
    #[tokio::test]
    async fn cancelling_a_terminal_execution_is_refused() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status = ExecutionStatus {
            phase: ExecutionPhase::Completed,
            variables: Map::new(),
            output: Some(json!({})),
            reason: None,
        };
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refusal writes nothing");
        side_effects.flush();
        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("the run has already finished");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    }

    /// Asking twice moves nothing: the first request already recorded the intent, and a second write would
    /// only make the caller think something new happened.
    #[tokio::test]
    async fn cancelling_an_already_cancelling_execution_is_refused() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.cancel = true;
        let deps = seeded(
            vec![flow("orders", 100)],
            vec![version],
            vec![run],
            Vec::new(),
        )
        .await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refusal writes nothing");
        side_effects.flush();
        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("the cancel was already requested");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    }

    /// A run being deleted leaves; cancelling it would write an intent nobody carries out.
    #[tokio::test]
    async fn cancelling_an_execution_that_is_being_deleted_is_refused() {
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
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CancelExecution {
                key: execution_key("run-1"),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refusal writes nothing");
        side_effects.flush();
        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("the run is being deleted");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    }

    /// A cancelling run enters `Cancelling` and, in the same batch, marks the child that is still running:
    /// the run never writes the child's phase, so the mark is the whole of its request.
    #[tokio::test]
    async fn a_cancelling_run_marks_the_running_activity_and_enters_cancelling() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.cancel = true;
        let running = activity(&run, "Init", ActivityPhase::Running, None, None);
        let deps = seeded(Vec::new(), Vec::new(), vec![run], vec![running]).await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(
            events.len(),
            2,
            "the child's mark and the run's phase, one batch"
        );
        let Object::Activity(marked) = &events[0].object else {
            panic!("the activity comes first");
        };
        assert!(marked.spec.cancel, "the child is asked to stop");
        assert_eq!(
            marked.status.phase,
            ActivityPhase::Running,
            "the child ends itself"
        );
        let Object::Execution(execution) = &events[1].object else {
            panic!("the run's phase follows");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Cancelling);
        assert_eq!(execution.meta.generation, 2, "the phase moved it once");
    }

    /// With nothing still running, the run ends `Cancelled` — that is the whole process's last step.
    #[tokio::test]
    async fn a_cancelling_run_with_no_running_activity_ends_cancelled() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.cancel = true;
        run.status.phase = ExecutionPhase::Cancelling;
        let done = activity(
            &run,
            "Init",
            ActivityPhase::Completed,
            Some(json!({})),
            None,
        );
        let deps = seeded(Vec::new(), Vec::new(), vec![run], vec![done]).await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "ending the run is one entry");
        let Object::Execution(execution) = &events[0].object else {
            panic!("the entry carries the Execution");
        };
        assert_eq!(execution.status.phase, ExecutionPhase::Cancelled);
        assert_eq!(
            execution.status.output, None,
            "a cancelled run produced nothing"
        );
        assert_eq!(execution.meta.generation, 2, "the end moved it once");
    }

    /// A child that was already asked to stop holds the run back: the child's own end is what wakes the run
    /// to finish, so the run must not move a second time.
    #[tokio::test]
    async fn a_cancelling_run_waits_for_a_marked_activity() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.cancel = true;
        run.status.phase = ExecutionPhase::Cancelling;
        let mut waiting = activity(&run, "Init", ActivityPhase::Running, None, None);
        waiting.spec.cancel = true;
        let deps = seeded(Vec::new(), Vec::new(), vec![run], vec![waiting]).await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the child is already on its way out"
        );
    }

    /// A child that accepted the stop but has not recorded its end is still stopping, so the run must not
    /// end before it: `Cancelling` is not an end.
    #[tokio::test]
    async fn a_cancelling_run_waits_for_a_cancelling_activity() {
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.spec.cancel = true;
        run.status.phase = ExecutionPhase::Cancelling;
        let mut stopping = activity(&run, "Init", ActivityPhase::Cancelling, None, None);
        stopping.spec.cancel = true;
        let deps = seeded(Vec::new(), Vec::new(), vec![run], vec![stopping]).await;

        let (batch, _side_effects) = stage(&reconcile("run-1"), &deps).await;

        assert!(
            batch.events().is_empty(),
            "the run ends only once its child has recorded an end"
        );
    }

    /// A cancelling run raises its reconciler: its children still have to reach their end.
    #[test]
    fn a_cancelling_execution_raises_its_reconciler() {
        let (queue, jobs) = queue();
        let version = version("orders", 1, 100);
        let mut run = execution("run-1", &version, json!({}), 100);
        run.status.phase = ExecutionPhase::Cancelling;

        ExecutionTaskDispatcher.changed(&Event::modified(run), &queue);

        assert_eq!(queued(&jobs), Some(execution_key("run-1")));
    }
}
