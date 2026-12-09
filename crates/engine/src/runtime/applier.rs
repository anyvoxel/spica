use std::sync::Arc;

use tokio::sync::Mutex;
use tracing::{debug, info};

use crate::error::ExecutionError;
use crate::logstream::LogStream;
use crate::runtime::informer::Informer;
use crate::storage::Storage;
use crate::types::{Batch, Event};

/// What a task writes through: the events a reconcile wants applied, and nothing else.
///
/// Deliberately not the chain's `EventApplier`. There is no transaction and no log here, so a task
/// cannot commit even by accident — committing is the chain's decision, taken after the reconcile
/// returns, because a boundary drawn inside the code that decides could make half a decision durable.
#[derive(Default)]
pub struct StagedEvents {
    events: Vec<Event>,
}

impl StagedEvents {
    pub fn apply(&mut self, event: Event) {
        self.events.push(event);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub(crate) fn into_events(self) -> Vec<Event> {
        self.events
    }
}

/// The chain's write path: the only thing that makes a reconcile durable, and the only thing that then
/// tells the reconcilers about it (§5.3 item 1).
///
/// It appends the entry before committing the rows. A crash in between leaves an entry whose effect the
/// next startup re-applies; the other order could leave a row that no entry records, which is state the
/// log cannot explain.
pub(crate) struct EventApplier {
    logstream: Arc<dyn LogStream>,
    storage: Arc<dyn Storage>,
    informer: Arc<Informer>,
    cursor: Mutex<u64>,
}

impl EventApplier {
    pub(crate) fn new(
        logstream: Arc<dyn LogStream>,
        storage: Arc<dyn Storage>,
        informer: Arc<Informer>,
    ) -> Self {
        Self {
            logstream,
            storage,
            informer,
            cursor: Mutex::new(1),
        }
    }

    /// Fold the whole log into the projection, and leave the cursor at its end.
    ///
    /// §5.3 item 3 recovers the object view by replaying and only then synthesizes events for the
    /// reconcilers, so the entries folded here are deliberately not delivered onwards: they already
    /// happened, and re-delivering them would replay history instead of resuming it.
    pub(crate) async fn replay(&self) -> Result<(), ExecutionError> {
        let mut cursor = self.cursor.lock().await;
        let mut entries = 0;
        while let Some((position, batch)) = self.logstream.stream_read(*cursor).await? {
            let mut txn = self.storage.begin();
            for event in batch.events() {
                txn.put(event.counter.clone());
            }
            txn.commit().await?;
            *cursor = position + 1;
            entries += 1;
        }
        info!(entries, "replayed the log into the projection");
        Ok(())
    }

    /// Append the batch, commit its rows, then let the chain see it.
    pub(crate) async fn commit(&self, events: Vec<Event>) -> Result<(), ExecutionError> {
        let mut txn = self.storage.begin();
        for event in &events {
            txn.put(event.counter.clone());
        }
        let batch = Batch::new(events);
        let position = self.logstream.append(&batch).await?;
        txn.commit().await?;
        debug!(position, events = batch.events().len(), "committed a batch");
        self.follow().await
    }

    /// Deliver everything the log holds past the cursor, in order.
    ///
    /// Reading back what was just appended is what makes the log — rather than a value carried in
    /// memory — the thing the engine reacts to, so a live commit and a restart reach the reconcilers by
    /// one route. Concurrent commits each call this; the cursor lock keeps every entry delivered exactly
    /// once and in log order.
    async fn follow(&self) -> Result<(), ExecutionError> {
        let mut cursor = self.cursor.lock().await;
        while let Some((position, batch)) = self.logstream.stream_read(*cursor).await? {
            self.informer.broadcast(&batch);
            *cursor = position + 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::counter::{Counter, CounterReconciler};
    use crate::logstream::InMemoryLogStream;
    use crate::runtime::queue::Queue;
    use crate::storage::InMemoryStorage;

    /// A commit is visible three ways at once — in the log, in the projection, and to a reconciler — and
    /// the last of those comes off the log rather than out of the commit call.
    #[tokio::test]
    async fn a_commit_lands_in_the_log_the_projection_and_the_queue() {
        let logstream = Arc::new(InMemoryLogStream::default());
        let storage = Arc::new(InMemoryStorage::default());
        // The queue is shared with the informer, so it is a plain `std` lock rather than the async one
        // this module uses for the cursor.
        let queue = Arc::new(std::sync::Mutex::new(Queue::default()));
        let informer = Arc::new(Informer::new(
            vec![Arc::new(CounterReconciler)],
            Arc::clone(&queue),
            Arc::new(tokio::sync::Notify::new()),
        ));
        let applier = EventApplier::new(logstream.clone(), storage.clone(), informer);
        let created = Counter {
            name: "c".to_string(),
            value: 0,
            max: 1,
        };

        applier
            .commit(vec![Event::created(created.clone())])
            .await
            .expect("the commit succeeds");

        assert!(
            logstream
                .stream_read(1)
                .await
                .expect("the read succeeds")
                .is_some(),
            "the entry is at position 1"
        );
        assert_eq!(
            storage.get("c").await.expect("the read succeeds"),
            Some(created)
        );
        let task = queue
            .lock()
            .expect("the queue lock is never poisoned")
            .pull(|_| true)
            .expect("the change reached the reconciler");
        assert_eq!(task.name(), "c");
    }
}
