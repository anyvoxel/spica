use async_trait::async_trait;

use spica_protocol::{
    Event, Flow, FlowSpec, FlowStatus, FlowVersion, ObjectKey, ObjectKind, ObjectMeta, ObjectName,
    ObjectRef,
};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Reply, Task};

/// Answers Flow requests, and queues the work that maintains Flows and their versions.
pub struct FlowTaskDispatcher;

impl TaskDispatcher for FlowTaskDispatcher {
    fn changed(&self, _event: &Event, _queue: &Enqueuer) {
        // A Flow has no desired state to converge on: every write to one is already decided by the task
        // that made it, so a change raises no work of its own.
    }

    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool {
        match request {
            Request::CreateFlow {
                name,
                definition,
                reply,
            } => {
                queue.enqueue(Box::new(CreateFlow {
                    key: ObjectKey::new(ObjectKind::Flow, name.clone()),
                    definition: definition.clone(),
                    reply: reply.clone(),
                }));
                true
            }
            Request::PublishFlowVersion {
                flow,
                definition,
                reply,
            } => {
                queue.enqueue(Box::new(PublishFlowVersion {
                    key: ObjectKey::new(ObjectKind::Flow, flow.clone()),
                    definition: definition.clone(),
                    reply: reply.clone(),
                }));
                true
            }
            // Another kind's request is not this dispatcher's to answer.
            Request::CreateExecution { .. }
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

/// Create the Flow a request asked for, together with its first version, or find it already there.
///
/// Idempotence comes from reconcile rather than from a check at the request: two requests for one name
/// queue two tasks, the scheduler runs them one after the other, and the second reads back the first's
/// flow and writes nothing — so a retried or duplicated request creates one object and one entry.
struct CreateFlow {
    key: ObjectKey,
    definition: String,
    reply: Reply<Flow>,
}

#[async_trait]
impl Task for CreateFlow {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        if ctx.txn().get_flow(&self.key).await?.is_some() {
            // The name is taken, and a create may not take it over: say which one it is so the caller can
            // publish to it instead. The refusal is a side effect because only the job knows the reconcile
            // settled — nothing was written, so it settles the moment the task returns.
            let error = ExecutionError::AlreadyExists(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let now = ctx.now();
        let flow = Flow {
            meta: ObjectMeta::new(self.key.clone(), ctx.next_uid(), now),
            spec: FlowSpec {},
            status: FlowStatus { latest_version: 1 },
        };
        // The version is built from the flow it belongs to, so the owner it names is this incarnation.
        let version = match FlowVersion::new(
            ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::FlowVersion,
                    ObjectName::generated_version(self.key.name.base(), 1),
                ),
                ctx.next_uid(),
                now,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Flow,
                name: self.key.name.clone(),
                uid: flow.meta.uid,
            }),
            1,
            self.definition.clone(),
        ) {
            Ok(version) => version,
            Err(error) => {
                tracing::warn!(flow = %self.key, %error, "refused to create a flow with an invalid definition");
                let reply = self.reply.clone();
                ctx.append_side_effect(move || reply.reject(error));
                return Ok(());
            }
        };
        ctx.txn().create_flow(flow.clone());
        ctx.txn().create_flow_version(version);
        // The answer rides with the batch: only the job that appends it knows the write is durable, so the
        // caller hears "yes" no earlier than the log does — and hears with the row the entry carries.
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(flow));
        Ok(())
    }
}

/// Publish a new version of an existing Flow.
///
/// The task targets the Flow's key, not the version's: the scheduler runs one task per object at a time,
/// so publishes for one flow serialize and `latest_version + 1` cannot race with another publish.
struct PublishFlowVersion {
    key: ObjectKey,
    definition: String,
    reply: Reply<FlowVersion>,
}

#[async_trait]
impl Task for PublishFlowVersion {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(mut flow) = ctx.txn().get_flow(&self.key).await? else {
            // A version needs a flow to point at. None existing means the caller named a flow that was
            // never created (or is gone), which publishing cannot repair — only a create can.
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        let version = flow.status.latest_version + 1;
        // One batch shares one timestamp: the version and the pointer it moves describe one publish.
        let now = ctx.now();
        let next = match FlowVersion::new(
            ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::FlowVersion,
                    ObjectName::generated_version(flow.meta.name.base(), version),
                ),
                ctx.next_uid(),
                now,
            )
            .with_owner(ObjectRef {
                kind: ObjectKind::Flow,
                name: flow.meta.name.clone(),
                uid: flow.meta.uid,
            }),
            version,
            self.definition.clone(),
        ) {
            Ok(next) => next,
            Err(error) => {
                tracing::warn!(flow = %self.key, %error, "refused to publish an invalid definition");
                let reply = self.reply.clone();
                ctx.append_side_effect(move || reply.reject(error));
                return Ok(());
            }
        };
        flow.status.latest_version = version;
        flow.meta.generation += 1;
        flow.meta.updated_at = now;
        ctx.txn().create_flow_version(next.clone());
        ctx.txn().update_flow(flow);
        // The answer rides with the batch: only the job that appends it knows the write is durable, so the
        // caller hears "yes" no earlier than the log does — and hears with the version row it appended.
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(next));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    use crate::runtime::SideEffects;
    use crate::runtime::deps::Deps;
    use crate::testing::{flow, flow_key};
    use spica_protocol::flow_version::fnv1a_64;
    use spica_protocol::{Batch, ChangeKind, Object, ObjectUid};
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;

    const PASS: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

    async fn stage(task: &dyn Task, deps: &Deps) -> (Batch, SideEffects) {
        let mut ctx = ReconcileCtx::new(deps);
        task.reconcile(&mut ctx)
            .await
            .expect("the reconcile succeeds");
        let side_effects = ctx.take_side_effects();
        (ctx.into_batch(), side_effects)
    }

    /// §5.3 supplementary constraint 1: the task reads what is there before deciding, so an absent Flow is
    /// created with a fresh incarnation of its own — and its first version in the same batch, so the
    /// pointer never names a version that does not exist.
    ///
    /// The answer is a side effect rather than a return value: only the job that appends knows the write
    /// is durable, so the task stages the answer and lets the job settle it.
    #[tokio::test]
    async fn creating_an_absent_flow_stages_the_flow_and_its_first_version() {
        let deps = Deps::new(Arc::new(InMemoryStorage::default()));
        let (reply, mut answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateFlow {
                key: flow_key("orders"),
                definition: PASS.to_string(),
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
        assert_eq!(events.len(), 2, "the flow and v1, one batch");
        assert!(events.iter().all(|event| event.kind == ChangeKind::Created));

        let Object::Flow(flow) = &events[0].object else {
            panic!("the flow comes first");
        };
        assert_eq!(flow.meta.key(), flow_key("orders"));
        assert_eq!(flow.meta.generation, 1, "the first incarnation");
        assert_ne!(flow.meta.uid, ObjectUid::from(0u128), "a uid was minted");
        assert_eq!(
            flow.status.latest_version, 1,
            "a flow always names a version"
        );
        assert_eq!(
            flow.meta.created_at, flow.meta.updated_at,
            "a fresh object has not been updated since it was created"
        );

        let Object::FlowVersion(version) = &events[1].object else {
            panic!("v1 follows its flow");
        };
        assert_eq!(
            version.meta.key(),
            ObjectKey::new(
                ObjectKind::FlowVersion,
                ObjectName::generated_version(flow.meta.name.base(), 1)
            )
        );
        assert_eq!(version.spec.version, 1);
        assert_eq!(version.spec.definition, PASS);
        assert_eq!(version.spec.checksum, fnv1a_64(PASS));
        let owner = version.meta.owner.as_ref().expect("v1 belongs to its flow");
        assert_eq!(owner.kind, ObjectKind::Flow);
        assert_eq!(owner.name, flow.meta.name);
        assert_eq!(owner.uid, flow.meta.uid, "the owner is this incarnation");

        side_effects.flush();
        let answered = answer
            .await
            .expect("the caller was answered")
            .expect("the write is durable");
        assert_eq!(
            &answered, flow,
            "the caller hears yes with the row the entry carries"
        );
        assert_eq!(
            answered.status.latest_version, 1,
            "the answer names its first version"
        );
    }

    /// A name that is taken is refused, not taken over: the caller hears which object it collided with,
    /// and nothing is staged — not even a second version.
    #[tokio::test]
    async fn creating_an_existing_flow_is_refused() {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow(flow("orders", 100));
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        let deps = Deps::new(storage);
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &CreateFlow {
                key: flow_key("orders"),
                definition: "{\"StartAt\":\"Init\",\"States\":{}}".to_string(),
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

    /// A publish is one batch: the version is appended and the pointer moves together, so no reader sees a
    /// flow naming a version that is not there.
    #[tokio::test]
    async fn publishing_stages_a_new_version_and_moves_the_pointer_together() {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow(flow("orders", 100));
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        let deps = Deps::new(storage);
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &PublishFlowVersion {
                key: flow_key("orders"),
                definition: r#"{"StartAt":"After","States":{"After":{"Type":"Succeed"}}}"#
                    .to_string(),
                reply,
            },
            &deps,
        )
        .await;

        let events = batch.events();
        assert_eq!(events.len(), 2, "the version and the pointer, one batch");

        let Object::FlowVersion(version) = &events[0].object else {
            panic!("the version comes first");
        };
        assert_eq!(version.spec.version, 2);
        assert_eq!(
            version.spec.definition,
            r#"{"StartAt":"After","States":{"After":{"Type":"Succeed"}}}"#
        );
        assert_eq!(
            version.spec.checksum,
            fnv1a_64(r#"{"StartAt":"After","States":{"After":{"Type":"Succeed"}}}"#)
        );
        assert_eq!(version.meta.name.as_str(), "orders.v2");
        let owner = version.meta.owner.as_ref().expect("v2 belongs to its flow");
        assert_eq!(owner.kind, ObjectKind::Flow);
        assert_eq!(owner.name.as_str(), "orders");

        assert_eq!(events[1].kind, ChangeKind::Modified);
        let Object::Flow(flow) = &events[1].object else {
            panic!("the pointer update follows its version");
        };
        assert_eq!(
            owner.uid, flow.meta.uid,
            "the owner is the existing incarnation"
        );
        assert_eq!(flow.status.latest_version, 2);
        assert_eq!(flow.meta.generation, 2, "the pointer moved once");
        assert!(
            flow.meta.updated_at > flow.meta.created_at,
            "the update time moved with the generation"
        );

        side_effects.flush();
        let answered = answer
            .await
            .expect("the caller was answered")
            .expect("the write is durable");
        assert_eq!(
            &answered, version,
            "the caller hears yes with the version row the entry carries"
        );
        assert_eq!(
            answered.spec.version, 2,
            "the answer names the version just appended"
        );
    }

    /// A publish names a flow, not a version: if there is no flow, there is nothing to attach a version to,
    /// and the task refuses rather than inventing one.
    #[tokio::test]
    async fn publishing_to_an_absent_flow_is_refused() {
        let deps = Deps::new(Arc::new(InMemoryStorage::default()));
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage(
            &PublishFlowVersion {
                key: flow_key("orders"),
                definition: PASS.to_string(),
                reply,
            },
            &deps,
        )
        .await;

        assert!(
            batch.events().is_empty(),
            "publishing to nothing must not append an entry"
        );
        side_effects.flush();
        let error = answer
            .await
            .expect("the task answered")
            .expect_err("the flow does not exist");
        assert!(matches!(error, ExecutionError::NotFound(_)));
    }

    /// An invalid definition is refused before anything is staged, for creation and publishing alike.
    #[tokio::test]
    async fn creating_or_publishing_an_invalid_definition_is_refused() {
        let storage: Arc<dyn Storage> = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_flow(flow("orders", 100));
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");

        for invalid in [
            "{}",
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Next":"Ghost"}}}"#,
        ] {
            let deps = Deps::new(Arc::clone(&storage));
            let (reply, answer) = Reply::channel();
            let (batch, side_effects) = stage(
                &PublishFlowVersion {
                    key: flow_key("orders"),
                    definition: invalid.to_string(),
                    reply,
                },
                &deps,
            )
            .await;

            assert!(
                batch.events().is_empty(),
                "a refused publish writes nothing"
            );
            side_effects.flush();
            let error = answer
                .await
                .expect("the task answered")
                .expect_err("the invalid definition is refused");
            assert!(matches!(error, ExecutionError::InvalidRequest(_)));
        }

        let deps = Deps::new(Arc::new(InMemoryStorage::default()));
        let (reply, answer) = Reply::channel();
        let (batch, side_effects) = stage(
            &CreateFlow {
                key: flow_key("orders"),
                definition: "{}".to_string(),
                reply,
            },
            &deps,
        )
        .await;

        assert!(batch.events().is_empty(), "a refused create writes nothing");
        side_effects.flush();
        assert!(
            matches!(
                answer.await.expect("the task answered"),
                Err(ExecutionError::InvalidRequest(_))
            ),
            "an invalid definition refuses the create"
        );
    }
}
