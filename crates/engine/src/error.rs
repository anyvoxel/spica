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

/// The end of the road for a failure the chain cannot carry on past: the log would not take a write, or
/// would not give one back, so the projection can no longer be trusted to explain it.
///
/// Serving on from a projection that no longer folds the log is worse than not serving at all, so the
/// process goes down instead.
// TODO(durability): a real log backend should retry here, and step down to a follower when the error
// says another node holds the log, rather than taking the whole process with it.
pub(crate) fn fatal(error: &ExecutionError, context: &str) -> ! {
    tracing::error!(%error, "{context}");
    std::process::exit(1)
}
