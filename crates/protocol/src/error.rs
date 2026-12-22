use thiserror::Error;

/// Every failure on the chain folds into one error: with a single log and projection per engine, a caller
/// has nothing to tell apart.
#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("the log is unavailable: {0}")]
    Log(String),
    #[error("the projection is unavailable: {0}")]
    Storage(String),
    /// The runtime task is gone, so a request can no longer be queued.
    #[error("the engine runtime has stopped")]
    Stopped,
    /// A request was refused before it could enter the chain: nothing was appended for it, and
    /// nothing will be.
    #[error("the request is invalid: {0}")]
    InvalidRequest(String),
    /// The object a request names is already there, so the request was refused and nothing was
    /// appended for it.
    #[error("the object {0} already exists")]
    AlreadyExists(String),
    /// The object a request names is not there, so the request was refused and nothing was appended
    /// for it.
    #[error("the object {0} does not exist")]
    NotFound(String),
}

impl From<spica_logstream::LogError> for ExecutionError {
    fn from(error: spica_logstream::LogError) -> Self {
        Self::Log(error.to_string())
    }
}
