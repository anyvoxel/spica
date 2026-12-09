use std::sync::Mutex;

use async_trait::async_trait;

use crate::error::ExecutionError;
use crate::types::Batch;

/// The append-only, ordered log stream: the single source of truth. Any state must be rebuildable from
/// it, and no state change may bypass it (§5.1).
///
/// A position is an entry's id. The stream assigns it, counting from 1, so concurrent writers can never
/// choose the same one.
#[async_trait]
pub trait LogStream: Send + Sync {
    /// Append one batch as a single entry, returning the position it landed at. All-or-nothing: on
    /// failure the stream is unchanged.
    async fn append(&self, batch: &Batch) -> Result<u64, ExecutionError>;

    /// Read the entry at `position`, or `None` once the stream has nothing there. Reading is
    /// position-based, so a reader owns its cursor and can resume wherever it stopped — which is what
    /// lets a crash and a restart pick the log up again.
    async fn stream_read(&self, position: u64) -> Result<Option<(u64, Batch)>, ExecutionError>;
}

/// An in-process stream holding the whole history in memory.
#[derive(Default)]
pub struct InMemoryLogStream {
    entries: Mutex<Vec<Batch>>,
}

#[async_trait]
impl LogStream for InMemoryLogStream {
    async fn append(&self, batch: &Batch) -> Result<u64, ExecutionError> {
        let mut entries = self.entries.lock().expect("the log lock is never poisoned");
        entries.push(batch.clone());
        Ok(entries.len() as u64)
    }

    async fn stream_read(&self, position: u64) -> Result<Option<(u64, Batch)>, ExecutionError> {
        let entries = self.entries.lock().expect("the log lock is never poisoned");
        // Positions count from 1, so there is nothing at 0 to hand back.
        let Some(index) = position.checked_sub(1).map(|index| index as usize) else {
            return Ok(None);
        };
        Ok(entries.get(index).cloned().map(|batch| (position, batch)))
    }
}
