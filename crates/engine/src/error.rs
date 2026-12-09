use thiserror::Error;

/// Every failure on the chain folds into one error: with a single log, projection and reconciler in
/// this process, a caller has nothing to tell apart.
#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("the log is unavailable: {0}")]
    Log(String),
    #[error("the projection is unavailable: {0}")]
    Storage(String),
    /// The runtime task is gone, so a request can no longer be queued.
    #[error("the engine runtime has stopped")]
    Stopped,
}
