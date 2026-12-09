use async_channel::Receiver;
use tokio::sync::watch;
use tracing::debug;

use crate::runtime::job::Job;

/// One slot in the executor pool: take a job, run it, take the next.
///
/// It holds nothing else — no objects, no log, no projection — because everything a task takes to run
/// arrives bound into the job it is handed. §5.3 asks for exactly this: the executor carries out work it
/// does not have to understand, and how many of these there are decides only how much runs at once.
pub(crate) struct Worker {
    jobs: Receiver<Job>,
}

impl Worker {
    pub(crate) fn new(jobs: Receiver<Job>) -> Self {
        Self { jobs }
    }

    /// Take jobs until the runtime stops. One at a time: a slot that ran several at once would be several
    /// slots.
    pub(crate) async fn run(self, mut stopping: watch::Receiver<bool>) {
        loop {
            let job = tokio::select! {
                _ = stopping.changed() => break,
                handed_out = self.jobs.recv() => match handed_out {
                    // The queue is closed, so nothing will ever be handed out again.
                    Err(_) => break,
                    Ok(job) => job,
                },
            };
            // Name it here, because nothing else ties a slot to what occupies it: a job that hangs has said
            // nothing of its own yet, and this is the only line that says which slot went quiet.
            debug!(name = job.name(), "took a job");
            job.run().await;
        }
    }
}
