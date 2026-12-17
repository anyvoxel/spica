pub use spica_protocol::ExecutionError;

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
