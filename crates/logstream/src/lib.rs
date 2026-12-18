//! The log's contract: append one batch as one entry, read entries back by position.
//!
//! It is an API crate so a durable log can be dropped in without the engine learning its type; the engine
//! only ever appends and streams.

use async_trait::async_trait;

use spica_protocol::{Batch, ExecutionError};

/// The append-only, ordered log stream: the single source of truth. Any state must be rebuildable from
/// it, and no state change may bypass it (§5.1).
///
/// A position is an entry's id. The stream assigns it, counting from 1, so concurrent writers can never
/// choose the same one.
#[async_trait]
pub trait LogStream: Send + Sync {
    /// Append one batch as a single entry, returning the position it landed at. All-or-nothing: on
    /// failure the stream is unchanged.
    ///
    /// Every call appends, with no deduplication: a caller that retries after losing the answer gets a
    /// second entry, so the guarantee is at-least-once and deciding to publish something once is the
    /// caller's concern.
    async fn append(&self, batch: &Batch) -> Result<u64, ExecutionError>;

    /// Read the entry at `position`, or `None` once the stream has nothing there. Reading is
    /// position-based, so a reader owns its cursor and can resume wherever it stopped — which is what
    /// lets a crash and a restart pick the log up again.
    async fn stream_read(&self, position: u64) -> Result<Option<(u64, Batch)>, ExecutionError>;
}
