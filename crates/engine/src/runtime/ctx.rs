use std::sync::Arc;

use crate::deps::{Clock, Deps, IdGenerator};
use crate::error::ExecutionError;
use crate::execution::Execution;
use crate::flow::Flow;
use crate::flow_version::FlowVersion;
use crate::object::{ObjectKey, ObjectUid};
use crate::runtime::SideEffects;
use crate::storage::Txn;
use crate::types::Batch;

/// One reconcile's session over its own writes, plus the two inputs it cannot derive from the projection.
///
/// A staged write is invisible to everything else — it reaches the projection only once the batch it
/// belongs to has been appended and folded back out of the log — but the reconcile that made it reads it
/// back. That is what lets a task decide a step, write it, and keep deciding on top of what it wrote,
/// without the engine having to write anything twice.
///
/// The session is a transaction, and the executor drops it: the projection is written by folding the
/// entry back out of the log, never by the code that decided the change. So a reconcile stages through the
/// same calls the applier commits with, which is what keeps the two halves of a batch the same batch.
pub struct ReconcileCtx {
    txn: Box<dyn Txn>,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGenerator>,
    side_effects: SideEffects,
}

impl ReconcileCtx {
    pub(crate) fn new(deps: &Deps) -> Self {
        Self {
            txn: deps.storage.begin(),
            clock: Arc::clone(&deps.clock),
            ids: Arc::clone(&deps.ids),
            side_effects: SideEffects::default(),
        }
    }

    /// Read a Flow: what this reconcile has written to it, or else the projection's row.
    pub async fn get_flow(&mut self, key: &ObjectKey) -> Result<Option<Flow>, ExecutionError> {
        self.txn.get_flow(key).await
    }

    /// Read a FlowVersion: what this reconcile has written, or else the projection's row.
    pub async fn get_flow_version(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        self.txn.get_flow_version(key).await
    }

    /// Read an Execution: what this reconcile has written, or else the projection's row.
    pub async fn get_execution(
        &mut self,
        key: &ObjectKey,
    ) -> Result<Option<Execution>, ExecutionError> {
        self.txn.get_execution(key).await
    }

    /// Stage a Flow that did not exist. Creating and updating are told apart here rather than guessed
    /// at fold time, because only the caller knows which one it is doing.
    pub fn create_flow(&mut self, flow: Flow) {
        self.txn.create_flow(flow);
    }

    /// Stage a change to a Flow that exists.
    pub fn update_flow(&mut self, flow: Flow) {
        self.txn.update_flow(flow);
    }

    /// Stage a FlowVersion that did not exist.
    pub fn create_flow_version(&mut self, version: FlowVersion) {
        self.txn.create_flow_version(version);
    }

    /// Stage an Execution that did not exist.
    pub fn create_execution(&mut self, execution: Execution) {
        self.txn.create_execution(execution);
    }

    /// Unix seconds at the moment the reconcile reads it: what a task stamps a change with.
    pub fn now(&self) -> i64 {
        self.clock.now()
    }

    /// Mint the uid for an object this reconcile creates: what tells one incarnation from the next.
    pub fn next_uid(&self) -> ObjectUid {
        self.ids.next_uid()
    }

    /// Append an action to run once this reconcile's outcome is settled.
    ///
    /// The task cannot know whether its write survives — the job that appends does — so anything that must
    /// wait for that answer rides with the session: the job runs these after the entry is durable, or right
    /// away when the reconcile staged nothing, and drops them when the reconcile failed.
    pub fn append_side_effect(&mut self, effect: impl FnOnce() + Send + 'static) {
        self.side_effects.append(Box::new(effect));
    }

    /// The actions waiting on this reconcile, for the job to settle along with the batch.
    pub(crate) fn take_side_effects(&mut self) -> SideEffects {
        std::mem::take(&mut self.side_effects)
    }

    pub(crate) fn into_batch(self) -> Batch {
        self.txn.into_batch()
    }
}
