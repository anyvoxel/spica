use async_trait::async_trait;
use serde_json::Value;
use spica_asl::{State, StateMachine};
use tracing::{debug, info};

use spica_protocol::{
    Activity, ActivityPhase, ActivityStatus, ChangeKind, Event, Object, ObjectKey,
};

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
                    && (activity.status.phase == ActivityPhase::Running
                        || activity.status.phase == ActivityPhase::Cancelling
                        || activity.meta.deletion_timestamp.is_some()) =>
            {
                // A marked Activity still has work even when it is terminal: removing itself. An Activity
                // that is cancelling has its end still to record.
                queue.enqueue(Box::new(ActivityReconciler {
                    key: activity.meta.key(),
                }));
            }
            // A terminal Activity has nothing left to run: its outcome is the run's to read. A removed one
            // cannot be read at all.
            Object::Activity(_) => {}
            Object::Flow(_) | Object::FlowVersion(_) | Object::Execution(_) => {}
        }
    }

    fn requested(&self, request: &Request, _queue: &Enqueuer) -> bool {
        match request {
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::CreateExecution { .. }
            | Request::DeleteExecution { .. }
            | Request::CancelExecution { .. } => false,
        }
    }
}

/// Reconciles an Activity: it runs the Activity's state to its end.
///
/// The validation lives here rather than in the Execution that activated the state: whether a state can be
/// executed is a property of the state, and the Execution only needs its name to address the Activity.
struct ActivityReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for ActivityReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(mut activity) = ctx.txn().get_activity(&self.key).await? else {
            return Ok(());
        };
        // A marked Activity's job is to leave: it does not need its owner to still be readable, and a
        // terminal one is removed just the same.
        if activity.meta.deletion_timestamp.is_some() {
            info!(activity = %self.key, "an activity was removed");
            ctx.txn().delete_activity(activity);
            return Ok(());
        }
        if activity.status.phase == ActivityPhase::Cancelling {
            // Nothing runs outside this reconcile yet — a Pass ends within the look that starts it — so an
            // Activity that is stopping has nothing left to wait for: the next look records its end. A step
            // with work of its own will instead record the end when that work reports back.
            info!(activity = %self.key, "an activity was cancelled");
            activity.status = ActivityStatus {
                phase: ActivityPhase::Cancelled,
                output: None,
                reason: None,
            };
            activity.meta.generation += 1;
            activity.meta.updated_at = ctx.now();
            ctx.txn().update_activity(activity);
            return Ok(());
        }
        if activity.status.phase != ActivityPhase::Running {
            return Ok(());
        }
        if activity.spec.cancel {
            // The owning run asked this Activity to stop. Accepting is the Activity's own write: the run
            // never writes a child's phase, and this entry is what keeps the stop moving — the next look
            // records the end.
            info!(activity = %self.key, "an activity is cancelling");
            activity.status = ActivityStatus {
                phase: ActivityPhase::Cancelling,
                output: None,
                reason: None,
            };
            activity.meta.generation += 1;
            activity.meta.updated_at = ctx.now();
            ctx.txn().update_activity(activity);
            return Ok(());
        }
        let Some(owner) = activity.meta.owner.clone() else {
            return self.mark_failed(ctx, activity, "the activity names no execution".to_string());
        };
        let execution_key = ObjectKey::new(owner.kind, owner.name);
        let Some(execution) = ctx.txn().get_execution(&execution_key).await? else {
            return self.mark_failed(
                ctx,
                activity,
                format!("the execution {execution_key} no longer exists"),
            );
        };
        if execution.meta.uid != owner.uid {
            return self.mark_failed(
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
            return self.mark_failed(
                ctx,
                activity,
                format!("the pinned version {version_key} no longer exists"),
            );
        };
        if version.meta.uid != execution.spec.flow_version.uid {
            return self.mark_failed(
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
                return self.mark_failed(
                    ctx,
                    activity,
                    format!("the definition of {version_key} is not a state machine: {error}"),
                );
            }
        };
        let Some(state) = machine.states.get(&activity.spec.state) else {
            let reason = format!("the state {:?} is not defined", activity.spec.state);
            return self.mark_failed(ctx, activity, reason);
        };
        let State::Pass(pass) = state else {
            let reason = format!(
                "the state {:?} is a {}, but only Pass is supported",
                activity.spec.state,
                state_type(state)
            );
            return self.mark_failed(ctx, activity, reason);
        };
        if pass.next.is_some() || pass.end != Some(true) {
            let reason = format!(
                "the state {:?} must be a terminal Pass: Next is not supported and End must be true",
                activity.spec.state
            );
            return self.mark_failed(ctx, activity, reason);
        }
        if pass.assign.is_some() {
            let reason = format!(
                "the state {:?} assigns variables, which is not supported yet",
                activity.spec.state
            );
            return self.mark_failed(ctx, activity, reason);
        }
        if pass.output.as_ref().is_some_and(contains_expression) {
            let reason = format!(
                "the Output of {:?} is a JSONata expression, which is not supported yet",
                activity.spec.state
            );
            return self.mark_failed(ctx, activity, reason);
        }
        debug!(activity = %self.key, "an activity completed");
        activity.status = ActivityStatus {
            phase: ActivityPhase::Completed,
            output: Some(
                pass.output
                    .clone()
                    .unwrap_or_else(|| activity.spec.input.clone()),
            ),
            reason: None,
        };
        activity.meta.generation += 1;
        activity.meta.updated_at = ctx.now();
        ctx.txn().update_activity(activity);
        Ok(())
    }
}

impl ActivityReconciler {
    /// Record that the state cannot run: the Activity ends `Failed` and carries the reason.
    ///
    /// Every unsupported shape lands here rather than in an error: a definition the engine cannot run is a
    /// fact about the run, not a fault of the engine.
    fn mark_failed(
        &self,
        ctx: &mut ReconcileCtx,
        mut activity: Activity,
        reason: String,
    ) -> Result<(), ExecutionError> {
        info!(activity = %self.key, %reason, "an activity failed");
        activity.status = ActivityStatus {
            phase: ActivityPhase::Failed,
            output: None,
            reason: Some(reason),
        };
        activity.meta.generation += 1;
        activity.meta.updated_at = ctx.now();
        ctx.txn().update_activity(activity);
        Ok(())
    }
}

/// The ASL name of a state's type, for a failure message about a state the engine cannot run.
fn state_type(state: &State) -> &'static str {
    match state {
        State::Pass(_) => "Pass",
        State::Wait(_) => "Wait",
        State::Succeed(_) => "Succeed",
        State::Fail(_) => "Fail",
        State::Task(_) => "Task",
        State::Choice(_) => "Choice",
        State::Parallel(_) => "Parallel",
        State::Map(_) => "Map",
    }
}

/// Whether a value contains a JSONata expression. In ASL any string wrapped in `{% %}` is one, and a
/// `Pass` may carry one anywhere inside its `Output`, so the whole value has to be walked.
fn contains_expression(value: &Value) -> bool {
    match value {
        Value::String(text) => {
            let text = text.trim();
            text.len() >= 4 && text.starts_with("{%") && text.ends_with("%}")
        }
        Value::Array(values) => values.iter().any(contains_expression),
        Value::Object(fields) => fields.values().any(contains_expression),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;

    use crate::runtime::deps::Deps;
    use crate::runtime::job::Job;
    use crate::runtime::scheduler::Scheduler;
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{
        ActivitySpec, Batch, ChangeKind, Execution, ExecutionPhase, ExecutionSpec, ExecutionStatus,
        FlowVersion, ObjectKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
    };
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;

    /// A Pass with a literal output, the only definition shape this stage can run.
    const PASS_OUTPUT: &str =
        r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Output":{"total":3},"End":true}}}"#;

    /// A Pass that passes its input through.
    const PASS_THROUGH: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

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
                cancel: false,
            },
            status: ExecutionStatus {
                phase: ExecutionPhase::Running,
                output: None,
                reason: None,
            },
        }
    }

    fn activity(execution: &Execution, state: &str) -> Activity {
        Activity {
            meta: ObjectMeta::new(
                Activity::key(&execution.meta.name, state),
                ObjectUid::new(format!("uid-run-1-{state}")),
                100,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Execution,
                name: execution.meta.name.clone(),
                uid: execution.meta.uid.clone(),
            }),
            spec: ActivitySpec {
                state: state.to_string(),
                input: execution.spec.input.clone(),
                cancel: false,
            },
            status: ActivityStatus {
                phase: ActivityPhase::Running,
                output: None,
                reason: None,
            },
        }
    }

    /// A projection holding one version, one run and the Activity to advance.
    async fn seeded(version: &FlowVersion, execution: &Execution, activity: &Activity) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow_version(version.clone());
        txn.create_execution(execution.clone());
        txn.create_activity(activity.clone());
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        Deps::new(storage)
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

    /// A Pass's literal `Output` is the state's output; the input it was started with is not consulted.
    #[tokio::test]
    async fn a_literal_output_completes_the_activity_with_it() {
        let version = version("orders", PASS_OUTPUT);
        let run = execution(&version, json!({"order": "a"}));
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "an activity's step is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Completed);
        assert_eq!(activity.status.output, Some(json!({"total": 3})));
        assert_eq!(activity.status.reason, None);
        assert_eq!(activity.meta.generation, 2, "the completion moved it once");
    }

    /// A Pass without an `Output` hands its input on unchanged, which is what makes a run end with the
    /// input it started from.
    #[tokio::test]
    async fn a_pass_without_an_output_passes_the_input_through() {
        let version = version("orders", PASS_THROUGH);
        let run = execution(&version, json!({"order": "a"}));
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Completed);
        assert_eq!(activity.status.output, Some(json!({"order": "a"})));
    }

    /// A state the engine cannot run fails the Activity with a reason naming it, so the failure reaches the
    /// caller through the run rather than through a hung activity.
    #[tokio::test]
    async fn a_state_that_is_not_a_pass_fails_the_activity() {
        let definition =
            r#"{"StartAt":"Work","States":{"Work":{"Type":"Task","Resource":"arn","End":true}}}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Work");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        let reason = activity
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("Task"),
            "the reason names the type: {reason}"
        );
    }

    /// A Pass with `Next` is not a terminal state, and this stage only runs a single state.
    #[tokio::test]
    async fn a_pass_with_a_next_state_is_unsupported() {
        let definition = r#"{"StartAt":"Init","States":{
            "Init":{"Type":"Pass","Next":"After"},
            "After":{"Type":"Pass","End":true}
        }}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        let reason = activity
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("terminal Pass"),
            "the reason names the supported shape: {reason}"
        );
    }

    /// `Assign` writes variables the engine does not model yet.
    #[tokio::test]
    async fn an_assign_is_not_supported_yet() {
        let definition =
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Assign":{"x":1},"End":true}}}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        let reason = activity
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("assigns"),
            "the reason names Assign: {reason}"
        );
    }

    /// A JSONata `Output` is recognised anywhere in the value, not only at its top level.
    #[tokio::test]
    async fn a_jsonata_output_is_not_supported_yet() {
        let definition = r#"{"StartAt":"Init","States":{"Init":{
            "Type":"Pass",
            "Output":{"nested":["{% $states.input %}" ]},
            "End":true
        }}}"#;
        let version = version("orders", definition);
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        let reason = activity
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("JSONata"),
            "the reason names the expression: {reason}"
        );
    }

    /// The Activity names its state, but the definition does not have to contain it: activation and
    /// execution read the definition separately, and the mismatch fails the Activity.
    #[tokio::test]
    async fn an_undefined_state_fails_the_activity() {
        let version = version("orders", PASS_THROUGH);
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Ghost");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        let reason = activity
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("Ghost"),
            "the reason names the state: {reason}"
        );
    }

    /// A definition that does not parse cannot be run, and the reason carries the parser's message.
    #[tokio::test]
    async fn a_definition_that_does_not_parse_fails_the_activity() {
        let version = version("orders", "{}");
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let Object::Activity(activity) = &batch.events()[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        let reason = activity
            .status
            .reason
            .as_deref()
            .expect("a failure says why");
        assert!(
            reason.contains("not a state machine"),
            "the reason says what was read: {reason}"
        );
    }

    /// A terminal Activity is never advanced again: re-running a step would overwrite its recorded outcome.
    #[tokio::test]
    async fn a_terminal_activity_stages_nothing() {
        let version = version("orders", PASS_THROUGH);
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.status = ActivityStatus {
            phase: ActivityPhase::Completed,
            output: Some(json!({"done": true})),
            reason: None,
        };
        let deps = seeded(&version, &run, &activity).await;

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
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.status.phase = ActivityPhase::Completed;
        activity.meta.deletion_timestamp = Some(200);
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "removing itself is one entry");
        assert_eq!(events[0].kind, ChangeKind::Deleted);
        let Object::Activity(removed) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(removed.meta.deletion_timestamp, Some(200));
    }

    /// A run being deleted stops its step: running it would only write an outcome nobody will read, and the
    /// run's mark is about to reach this Activity anyway.
    #[tokio::test]
    async fn an_activity_whose_run_is_being_deleted_stages_nothing() {
        let version = version("orders", PASS_OUTPUT);
        let mut run = execution(&version, json!({}));
        run.meta.deletion_timestamp = Some(200);
        let activity = activity(&run, "Init");
        let deps = seeded(&version, &run, &activity).await;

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
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.status.phase = ActivityPhase::Completed;
        activity.meta.deletion_timestamp = Some(200);

        ActivityTaskDispatcher.changed(&Event::modified(activity.clone()), &queue);

        assert_eq!(queued(&jobs), Some(activity.meta.key()));
    }

    /// A cancelling Activity raises its reconciler: someone has to record the end it is heading for.
    #[test]
    fn a_cancelling_activity_raises_its_reconciler() {
        let (queue, jobs) = queue();
        let version = version("orders", PASS_THROUGH);
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.spec.cancel = true;
        activity.status.phase = ActivityPhase::Cancelling;

        ActivityTaskDispatcher.changed(&Event::modified(activity.clone()), &queue);

        assert_eq!(queued(&jobs), Some(activity.meta.key()));
    }

    /// An Activity's own removal raises nothing: the row is gone, so there is nothing to reconcile.
    #[test]
    fn a_removed_activity_raises_nothing() {
        let (queue, jobs) = queue();
        let version = version("orders", PASS_THROUGH);
        let run = execution(&version, json!({}));
        let activity = activity(&run, "Init");

        ActivityTaskDispatcher.changed(&Event::deleted(activity), &queue);

        assert!(queued(&jobs).is_none());
    }

    /// The owning run asked this Activity to stop: accepting is the Activity's own write, and the run reads
    /// that entry to know the stop is under way.
    #[tokio::test]
    async fn a_marked_activity_enters_cancelling() {
        let version = version("orders", PASS_OUTPUT);
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.spec.cancel = true;
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "accepting the stop is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Cancelling);
        assert_eq!(
            activity.status.output, None,
            "a stopping state produced nothing"
        );
        assert_eq!(activity.meta.generation, 2, "the stop moved it once");
    }

    /// With nothing outside the reconcile to wait for, the next look records the end — the step a longer
    /// running Activity will spend waiting for its work to acknowledge the stop.
    #[tokio::test]
    async fn a_cancelling_activity_records_the_cancelled_phase() {
        let version = version("orders", PASS_OUTPUT);
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.spec.cancel = true;
        activity.status.phase = ActivityPhase::Cancelling;
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        let events = batch.events();
        assert_eq!(events.len(), 1, "recording the end is one entry");
        assert_eq!(events[0].kind, ChangeKind::Modified);
        let Object::Activity(activity) = &events[0].object else {
            panic!("the entry carries the Activity");
        };
        assert_eq!(activity.status.phase, ActivityPhase::Cancelled);
        assert_eq!(
            activity.status.output, None,
            "a cancelled state produced nothing"
        );
        assert_eq!(activity.meta.generation, 2, "the end moved it once");
    }

    /// A cancel mark does not revive a finished Activity: its recorded outcome is the truth.
    #[tokio::test]
    async fn a_cancelled_terminal_activity_stages_nothing() {
        let version = version("orders", PASS_OUTPUT);
        let run = execution(&version, json!({}));
        let mut activity = activity(&run, "Init");
        activity.status = ActivityStatus {
            phase: ActivityPhase::Completed,
            output: Some(json!({"total": 3})),
            reason: None,
        };
        activity.spec.cancel = true;
        let deps = seeded(&version, &run, &activity).await;

        let batch = stage(&reconcile(activity.meta.key()), &deps).await;

        assert!(
            batch.events().is_empty(),
            "a finished Activity must not be cancelled afterwards"
        );
    }
}
