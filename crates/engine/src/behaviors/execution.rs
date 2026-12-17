use async_trait::async_trait;
use serde_json::Value;
use spica_asl::StateMachine;
use tracing::{debug, info};

use spica_protocol::{
    Activity, ActivityStatus, ChangeKind, Event, Execution, ExecutionStatus, FlowVersion, Object,
    ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef,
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
                    && (execution.status == ExecutionStatus::Running
                        || execution.meta.deletion_timestamp.is_some()) =>
            {
                // A run that was marked for deletion still has work: removing what it owns, and then
                // itself. Its terminal status no longer means there is nothing left to do.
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
                flow.latest_version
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
            flow_version: ObjectRef {
                kind: ObjectKind::FlowVersion,
                name: flow_version.meta.name.clone(),
                uid: flow_version.meta.uid.clone(),
            },
            status: ExecutionStatus::Running,
            input: self.input.clone(),
            output: None,
            reason: None,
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

/// Reconciles an Execution: it starts the `StartAt` state if nothing has run yet, otherwise writes the
/// outcome of the Activity that state became back into the run.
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
        if execution.status != ExecutionStatus::Running {
            return Ok(());
        }
        let version_key = ObjectKey::new(
            execution.flow_version.kind,
            execution.flow_version.name.clone(),
        );
        let Some(version) = ctx.txn().get_flow_version(&version_key).await? else {
            return self.mark_failed(
                ctx,
                execution,
                format!("the pinned version {version_key} no longer exists"),
            );
        };
        if version.meta.uid != execution.flow_version.uid {
            return self.mark_failed(
                ctx,
                execution,
                format!(
                    "the pinned version {version_key} was recreated after this run was pinned to it"
                ),
            );
        }
        let machine: StateMachine = match serde_json::from_str(&version.definition) {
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
        // state machines reach here.
        let activity_key = Activity::key(&execution.meta.name, &machine.start_at);
        let Some(activity) = ctx.txn().get_activity(&activity_key).await? else {
            // Nothing has run yet: the `StartAt` state becomes the run's first Activity, carrying the input
            // the run was started with.
            debug!(execution = %self.key, "activated the start state");
            let now = ctx.now();
            let uid = ctx.next_uid();
            ctx.txn().create_activity(Activity {
                meta: ObjectMeta::new(activity_key, uid, now).with_owner(ObjectRef {
                    kind: ObjectKind::Execution,
                    name: execution.meta.name.clone(),
                    uid: execution.meta.uid.clone(),
                }),
                state: machine.start_at,
                status: ActivityStatus::Running,
                input: execution.input.clone(),
                output: None,
                reason: None,
            });
            return Ok(());
        };
        match activity.status {
            // The Activity has not finished; its own change brings this task back.
            ActivityStatus::Running => Ok(()),
            ActivityStatus::Completed => {
                info!(execution = %self.key, "an execution completed");
                execution.status = ExecutionStatus::Completed;
                execution.output = activity.output.clone();
                execution.meta.generation += 1;
                execution.meta.updated_at = ctx.now();
                ctx.txn().update_execution(execution);
                Ok(())
            }
            ActivityStatus::Failed => {
                let reason = activity
                    .reason
                    .clone()
                    .unwrap_or_else(|| "the activity failed".to_string());
                self.mark_failed(ctx, execution, reason)
            }
        }
    }
}

impl ExecutionReconciler {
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
        execution.status = ExecutionStatus::Failed;
        execution.reason = Some(reason);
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

    /// A Pass that ends the run, the only definition shape this stage can run.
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
            flow_version: ObjectRef {
                kind: ObjectKind::FlowVersion,
                name: version.meta.name.clone(),
                uid: version.meta.uid.clone(),
            },
            status: ExecutionStatus::Running,
            input,
            output: None,
            reason: None,
        }
    }

    fn activity(
        execution: &Execution,
        state: &str,
        status: ActivityStatus,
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
            state: state.to_string(),
            status,
            input: execution.input.clone(),
            output,
            reason: reason.map(ToString::to_string),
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
        assert_eq!(execution.flow_version.kind, ObjectKind::FlowVersion);
        assert_eq!(execution.flow_version.name.as_str(), "orders.v1");
        assert_eq!(
            execution.flow_version.uid.as_str(),
            "uid-orders.v1",
            "the row pins the version's own incarnation"
        );
        assert_eq!(execution.status, ExecutionStatus::Running);
        assert_eq!(execution.input, json!({"order": "a"}));
        assert_eq!(execution.output, None);
        assert_eq!(execution.reason, None);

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
        orders.latest_version = 3;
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
        assert_eq!(execution.flow_version.name.as_str(), "orders.v2");
        assert_eq!(execution.flow_version.uid.as_str(), "uid-orders.v2");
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
        assert_eq!(activity.state, "Init");
        assert_eq!(activity.status, ActivityStatus::Running);
        assert_eq!(activity.input, json!({"order": "a"}));
        assert_eq!(activity.output, None);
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
            ActivityStatus::Completed,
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
        assert_eq!(execution.status, ExecutionStatus::Completed);
        assert_eq!(execution.output, Some(json!({"total": 3})));
        assert_eq!(execution.reason, None);
        assert_eq!(execution.meta.generation, 2, "the completion moved it once");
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
            ActivityStatus::Failed,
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
        assert_eq!(execution.status, ExecutionStatus::Failed);
        assert_eq!(execution.reason.as_deref(), Some("the state is a Task"));
        assert_eq!(execution.output, None);
    }

    /// An Activity that is still running means the run has nothing to write: waiting is not a change.
    #[tokio::test]
    async fn a_running_activity_leaves_the_run_alone() {
        let version = version_with("orders", 1, PASS_END, 100);
        let run = execution("run-1", &version, json!({}), 100);
        let waiting = activity(&run, "Init", ActivityStatus::Running, None, None);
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
        run.status = ExecutionStatus::Completed;
        run.output = Some(json!({"total": 3}));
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
        assert_eq!(execution.status, ExecutionStatus::Failed);
        let reason = execution.reason.as_deref().expect("a failure says why");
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
        run.flow_version.uid = ObjectUid::new("uid-stale");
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
        assert_eq!(execution.status, ExecutionStatus::Failed);
        let reason = execution.reason.as_deref().expect("a failure says why");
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
            marked.status,
            ExecutionStatus::Running,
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
        run.status = ExecutionStatus::Completed;
        run.meta.deletion_timestamp = Some(200);
        let done = activity(
            &run,
            "Init",
            ActivityStatus::Completed,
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
        let mut waiting = activity(&run, "Init", ActivityStatus::Running, None, None);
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
        let mut foreign = activity(&run, "Init", ActivityStatus::Running, None, None);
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
        let waiting = activity(&run, "Init", ActivityStatus::Running, None, None);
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
        run.status = ExecutionStatus::Completed;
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
        let done = activity(&run, "Init", ActivityStatus::Completed, None, None);

        ExecutionTaskDispatcher.changed(&Event::deleted(done), &queue);

        assert_eq!(queued(&jobs), Some(execution_key("run-1")));
    }
}
