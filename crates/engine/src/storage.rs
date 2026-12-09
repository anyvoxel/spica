use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;

use crate::counter::Counter;
use crate::error::ExecutionError;

/// The projection: object rows folded from the log. It is a cache and never the authority (§5.1), so
/// it may be dropped and rebuilt from the log at any time.
#[async_trait]
pub trait Storage: Send + Sync {
    async fn get(&self, name: &str) -> Result<Option<Counter>, ExecutionError>;

    /// Every object row. The restart scan walks them to synthesize a round of Created events (§5.3).
    async fn list(&self) -> Result<Vec<Counter>, ExecutionError>;

    /// Open a transaction. Rows staged through it become readable only once it commits, which is what
    /// makes one batch's effect all-or-nothing.
    fn begin(&self) -> Box<dyn Txn>;
}

/// One batch's staged writes, applied atomically by [`commit`](Txn::commit).
#[async_trait]
pub trait Txn: Send {
    fn put(&mut self, counter: Counter);

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError>;
}

/// An in-process projection. Rows sit behind a shared map so a transaction can stage writes and fold
/// them in under the same lock when it commits.
#[derive(Default)]
pub struct InMemoryStorage {
    counters: Arc<Mutex<HashMap<String, Counter>>>,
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

    fn begin(&self) -> Box<dyn Txn> {
        Box::new(InMemoryTxn {
            counters: Arc::clone(&self.counters),
            writes: Vec::new(),
        })
    }
}

/// A transaction over [`InMemoryStorage`]: writes are buffered and applied on commit.
struct InMemoryTxn {
    counters: Arc<Mutex<HashMap<String, Counter>>>,
    writes: Vec<Counter>,
}

#[async_trait]
impl Txn for InMemoryTxn {
    fn put(&mut self, counter: Counter) {
        self.writes.push(counter);
    }

    async fn commit(self: Box<Self>) -> Result<(), ExecutionError> {
        let mut rows = self
            .counters
            .lock()
            .expect("the projection lock is never poisoned");
        for counter in self.writes {
            rows.insert(counter.name.clone(), counter);
        }
        Ok(())
    }
}
