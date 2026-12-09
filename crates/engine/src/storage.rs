use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;

use crate::counter::Counter;
use crate::error::ExecutionError;
use crate::types::{Batch, Event};

/// The projection: object rows folded from the log. It is a cache and never the authority (§5.1), so
/// it may be dropped and rebuilt from the log at any time.
#[async_trait]
pub trait Storage: Send + Sync {
    async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError>;

    /// Every object row. The restart scan walks them to synthesize a round of Created events (§5.3).
    async fn list(&self) -> Result<Vec<Counter>, ExecutionError>;

    /// The last log position folded into these rows. Positions count from 1, so 0 means nothing has been
    /// folded yet.
    ///
    /// It belongs to the projection rather than to the reader because it has to move with the rows: a
    /// cursor that ran ahead of what was folded would skip those entries forever.
    async fn cursor(&self) -> Result<u64, ExecutionError>;

    /// Open a transaction. What it stages is readable to whoever holds it, and reaches everyone else only
    /// once it commits — which is what makes one batch's effect all-or-nothing.
    fn begin(&self) -> Box<dyn Txn>;
}

/// One batch's staged change, applied atomically by [`commit`](Txn::commit).
///
/// A transaction is also a reconcile's session: what it stages is readable back to whoever holds it, as it
/// is staged, and reaches everyone else only once it commits. The applier holds one for the projection,
/// and a reconcile holds one for the writes it is deciding on — same calls, same answer to "what has this
/// batch changed so far".
#[async_trait]
pub trait Txn: Send {
    /// Stage an object that did not exist.
    fn create(&mut self, counter: Counter);

    /// Stage a change to an object that exists.
    fn update(&mut self, counter: Counter);

    /// Read a row: what this transaction has staged, or else what is already committed. Seeing its own
    /// writes is what lets a reconcile decide a step, stage it, and keep deciding on top of it.
    async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError>;

    /// Record that the entry at `position` was folded. Committing the rows without this would leave a
    /// projection that could not say how far it had got.
    fn advance(&mut self, position: u64);

    /// The events staged so far, in the order they were staged.
    fn into_batch(self: Box<Self>) -> Batch;

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError>;
}

/// An in-process projection. Rows sit behind a shared map so a transaction can stage writes and fold
/// them in under the same lock when it commits.
#[derive(Default)]
pub struct InMemoryStorage {
    counters: Arc<Mutex<HashMap<String, Counter>>>,
    cursor: Arc<Mutex<u64>>,
}

#[async_trait]
impl Storage for InMemoryStorage {
    async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError> {
        let rows: MutexGuard<'_, HashMap<String, Counter>> = self
            .counters
            .lock()
            .expect("the projection lock is never poisoned");
        Ok(rows.get(name).cloned())
    }

    async fn list(&self) -> Result<Vec<Counter>, ExecutionError> {
        let rows = self
            .counters
            .lock()
            .expect("the projection lock is never poisoned");
        Ok(rows.values().cloned().collect())
    }

    async fn cursor(&self) -> Result<u64, ExecutionError> {
        Ok(*self
            .cursor
            .lock()
            .expect("the cursor lock is never poisoned"))
    }

    fn begin(&self) -> Box<dyn Txn> {
        Box::new(InMemoryTxn {
            counters: Arc::clone(&self.counters),
            cursor: Arc::clone(&self.cursor),
            position: *self
                .cursor
                .lock()
                .expect("the cursor lock is never poisoned"),
            events: Vec::new(),
        })
    }
}

/// A transaction over [`InMemoryStorage`]: events are buffered and applied on commit.
struct InMemoryTxn {
    counters: Arc<Mutex<HashMap<String, Counter>>>,
    cursor: Arc<Mutex<u64>>,
    position: u64,
    events: Vec<Event>,
}

#[async_trait]
impl Txn for InMemoryTxn {
    fn create(&mut self, counter: Counter) {
        self.events.push(Event::created(counter));
    }

    fn update(&mut self, counter: Counter) {
        self.events.push(Event::modified(counter));
    }

    async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError> {
        // Last staged write wins, so a row this transaction wrote twice reads back as it will be.
        if let Some(event) = self
            .events
            .iter()
            .rev()
            .find(|event| event.counter.name == name)
        {
            return Ok(Some(event.counter.clone()));
        }
        let rows = self
            .counters
            .lock()
            .expect("the projection lock is never poisoned");
        Ok(rows.get(name).cloned())
    }

    fn advance(&mut self, position: u64) {
        self.position = position;
    }

    fn into_batch(self: Box<Self>) -> Batch {
        Batch::new(self.events)
    }

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError> {
        // Both moves land before either guard is dropped, so no reader finds the rows without the position
        // they came from.
        let mut rows = self
            .counters
            .lock()
            .expect("the projection lock is never poisoned");
        for event in self.events {
            rows.insert(event.counter.name.clone(), event.counter);
        }
        *self
            .cursor
            .lock()
            .expect("the cursor lock is never poisoned") = self.position;
        Ok(())
    }
}
