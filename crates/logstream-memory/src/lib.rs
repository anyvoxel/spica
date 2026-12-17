//! An in-process [`LogStream`] holding the whole history in memory.

use std::sync::Mutex;

use async_trait::async_trait;

use spica_logstream::LogStream;
use spica_protocol::{Batch, ExecutionError};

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
