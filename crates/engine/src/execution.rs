use async_trait::async_trait;

use crate::error::ExecutionError;
use crate::flow_version::FlowVersion;
use crate::object::{ObjectKey, ObjectKind, ObjectMeta, ObjectName, ObjectRef};
use crate::reconcile::Reconciler;
use crate::request::Request;
use crate::runtime::{Enqueuer, ReconcileCtx, Reply, Task};
use crate::types::Event;

/// One run of one FlowVersion (§5.2).
///
/// The row refers to the version, not to the flow: a version's owner already names its Flow and pins that
/// incarnation, so storing the flow here too would give two places to disagree about which definition this
/// run executes.
// TODO(execution): a run has no lifecycle yet — status, input/output, cancellation and deletion are all
// absent, so a create only records which definition the run would execute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Execution {
    pub meta: ObjectMeta,
    pub flow_version: ObjectRef,
}

/// Answers Execution requests, and maintains the Executions they produce.
pub struct ExecutionReconciler;

impl Reconciler for ExecutionReconciler {
    fn changed(&self, _event: &Event, _queue: &Enqueuer) {
        // An Execution has no desired state to converge on yet: its only write is the create that made it,
        // and nothing else about a run exists for a change to drive.
    }

    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool {
        match request {
            Request::CreateExecution {
                name,
                flow,
                version,
                reply,
            } => {
                queue.enqueue(Box::new(CreateExecution {
                    key: ObjectKey::new(ObjectKind::Execution, name.clone()),
                    flow: flow.clone(),
                    version: *version,
                    reply: reply.clone(),
                }));
                true
            }
            // Another kind's request is not this reconciler's to answer.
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
    reply: Reply<Execution>,
}

#[async_trait]
impl Task for CreateExecution {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        if ctx.get_execution(&self.key).await?.is_some() {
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
                let Some(flow) = ctx.get_flow(&flow_key).await? else {
                    let error = ExecutionError::NotFound(flow_key.to_string());
                    let reply = self.reply.clone();
                    ctx.append_side_effect(move || reply.reject(error));
                    return Ok(());
                };
                flow.latest_version
            }
        };
        let version_key = FlowVersion::key(&self.flow, version);
        let Some(flow_version) = ctx.get_flow_version(&version_key).await? else {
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
        };
        ctx.create_execution(execution.clone());
        // The answer rides with the batch: only the job that appends it knows the write is durable, so the
        // caller hears "yes" no earlier than the log does — and hears with the row the entry carries.
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(execution));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    use crate::deps::Deps;
    use crate::flow::Flow;
    use crate::object::{Object, ObjectUid};
    use crate::runtime::SideEffects;
    use crate::storage::{InMemoryStorage, Storage};
    use crate::testing::flow;
    use crate::types::{Batch, ChangeKind};

    async fn stage(task: &dyn Task, deps: &Deps) -> (Batch, SideEffects) {
        let mut ctx = ReconcileCtx::new(deps);
        task.reconcile(&mut ctx)
            .await
            .expect("the reconcile succeeds");
        let side_effects = ctx.take_side_effects();
        (ctx.into_batch(), side_effects)
    }

    /// A projection holding the rows a test starts from.
    async fn seeded(flows: Vec<Flow>, versions: Vec<FlowVersion>) -> Deps {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        for flow in flows {
            txn.create_flow(flow);
        }
        for version in versions {
            txn.create_flow_version(version);
        }
        txn.advance(0);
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
    fn version(flow: &str, version: u64, now: i64) -> FlowVersion {
        let flow = flow_name(flow);
        FlowVersion::new(
            ObjectMeta::new(
                FlowVersion::key(&flow, version),
                ObjectUid::new(format!("uid-{flow}.v{version}")),
                now,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Flow,
                name: flow.clone(),
                uid: ObjectUid::new(format!("uid-{flow}")),
            }),
            version,
            "{}".to_string(),
        )
    }

    fn create(name: &str, flow: &str, version: Option<u64>) -> CreateExecution {
        let (reply, _answer) = Reply::channel();
        CreateExecution {
            key: execution_key(name),
            flow: flow_name(flow),
            version,
            reply,
        }
    }

    /// §5.3 supplementary constraint 1: the task reads what is there and stages exactly one row — the
    /// Execution, pinned to the version the Flow names at the moment the create is decided.
    #[tokio::test]
    async fn creating_stages_one_execution_pinned_to_the_latest_version() {
        let deps = seeded(vec![flow("orders", 100)], vec![version("orders", 1, 100)]).await;
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: None,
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
        let deps = seeded(vec![flow("orders", 100)], vec![version("orders", 1, 100)]).await;
        let existing = Execution {
            meta: ObjectMeta::new(execution_key("run-1"), ObjectUid::new("uid-run-1"), 100),
            flow_version: ObjectRef {
                kind: ObjectKind::FlowVersion,
                name: ObjectName::derived("orders.v1"),
                uid: ObjectUid::new("uid-orders.v1"),
            },
        };
        let storage = Arc::clone(&deps.storage);
        let mut txn = storage.begin();
        txn.create_execution(existing);
        txn.advance(0);
        txn.commit().await.expect("the write succeeds");
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: None,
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
        let deps = seeded(Vec::new(), Vec::new()).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("ghost"),
                version: None,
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
        let deps = seeded(vec![flow("orders", 100)], vec![version("orders", 1, 100)]).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateExecution {
                key: execution_key("run-1"),
                flow: flow_name("orders"),
                version: Some(7),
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
}
