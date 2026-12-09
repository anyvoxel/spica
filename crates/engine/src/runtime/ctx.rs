use crate::counter::Counter;
use crate::deps::Deps;
use crate::error::ExecutionError;
use crate::storage::Txn;
use crate::types::Batch;

/// One reconcile's session over its own writes.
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
}

impl ReconcileCtx {
    pub(crate) fn new(deps: &Deps) -> Self {
        Self {
            txn: deps.storage.begin(),
        }
    }

    /// Read an object: what this reconcile has written to it, or else the projection's row.
    pub async fn get(&mut self, name: &str) -> Result<Option<Counter>, ExecutionError> {
        self.txn.get(name).await
    }

    /// Stage an object that did not exist. Creating and updating are told apart here rather than guessed
    /// at fold time, because only the caller knows which one it is doing.
    pub fn create(&mut self, counter: Counter) {
        self.txn.create(counter);
    }

    /// Stage a change to an object that exists.
    pub fn update(&mut self, counter: Counter) {
        self.txn.update(counter);
    }

    pub(crate) fn into_batch(self) -> Batch {
        self.txn.into_batch()
    }
}
