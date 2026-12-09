use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tracing::{debug, error};

use crate::deps::Deps;
use crate::error::fatal;
use crate::logstream::LogStream;
use crate::runtime::Task;
use crate::runtime::ctx::ReconcileCtx;
use crate::runtime::scheduler::Scheduler;

/// One task bound with everything it takes to carry it out: the reconcile, the append, and giving the object
/// back — right away when it wrote nothing, otherwise once the entry it wrote is visible.
///
/// An executor runs one of these knowing none of that, which is what lets §5.3's "the executor does not
/// understand the task's type" hold to the end of the chain: what reaches it is a future, not work.
pub(crate) struct Job {
    /// The object it runs for: this runtime's own bookkeeping, and what its logs name.
    name: String,
    run: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl Job {
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Carry it out. It takes `self` because the future *is* the job: once run, nothing of it is left.
    pub(crate) async fn run(self) {
        self.run.await
    }
}

/// Bind a dispatched task into a job.
///
/// The object is already occupied when this is called — taking it and deciding to run the task are one step
/// under the scheduler's lock — so all that is left to say here is when it comes back.
pub(crate) fn bind(
    deps: &Deps,
    logstream: &Arc<dyn LogStream>,
    scheduler: &Arc<Scheduler>,
    task: Box<dyn Task>,
) -> Job {
    let name = task.name().to_string();
    let held = name.clone();
    let deps = deps.clone();
    let logstream = Arc::clone(logstream);
    let scheduler = Arc::clone(scheduler);
    Job {
        name,
        run: Box::pin(async move {
            let mut ctx = ReconcileCtx::new(&deps);
            if let Err(error) = task.reconcile(&mut ctx).await {
                // Not fatal, and not a lost cause either: the change that raised this task is still on the
                // log, so the next change to the object raises it again. The object goes back rather than
                // staying occupied by a task that wrote nothing.
                error!(name = held, %error, "the reconcile failed");
                scheduler.release(&held);
                return;
            }

            // Taking the batch out drops the session's transaction uncommitted, by design: the applier is
            // what writes the projection, from the entry this append produces.
            let batch = ctx.into_batch();
            if batch.events().is_empty() {
                // A settle keeps raising tasks — a counter at its max produces one per change — and none of
                // them may append an entry that changes nothing, or the chain would feed itself an unbounded
                // tail of empty entries. Nothing was written, so the object is free again.
                debug!(name = held, "nothing to write");
                scheduler.release(&held);
                return;
            }

            match logstream.append(&batch).await {
                Ok(position) => {
                    debug!(
                        name = held,
                        position,
                        events = batch.events().len(),
                        "appended a batch"
                    );
                    // Durable, but not yet visible: the object stays held until the applier applies this entry.
                    scheduler.appended(position, &held);
                }
                Err(error) => fatal(&error, "appending to the log failed"),
            }
        }),
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;

    use super::*;

    use crate::counter::{AdvanceCounter, Counter};
    use crate::error::ExecutionError;
    use crate::logstream::InMemoryLogStream;
    use crate::storage::{InMemoryStorage, Storage};

    fn counter(value: u64, max: u64) -> Counter {
        Counter {
            name: "c".to_string(),
            value,
            max,
        }
    }

    /// A projection holding the rows a test starts from.
    async fn storage(counters: Vec<Counter>) -> Arc<InMemoryStorage> {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        for counter in counters {
            txn.create(counter);
        }
        txn.advance(0);
        txn.commit().await.expect("the write succeeds");
        storage
    }

    fn advance(name: &str) -> Box<dyn Task> {
        Box::new(AdvanceCounter {
            name: name.to_string(),
        })
    }

    /// A task that cannot get through, for the settle rule no reconciler in v1 produces on its own.
    struct Failing;

    #[async_trait]
    impl Task for Failing {
        fn name(&self) -> &str {
            "c"
        }

        async fn reconcile(&self, _ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
            Err(ExecutionError::Storage(
                "the projection is gone".to_string(),
            ))
        }
    }

    /// §5.3 supplementary constraint 3: a job appends what its task staged, and the object stays held past
    /// the append — durable is not yet visible — until the applier has applied that entry.
    #[tokio::test]
    async fn a_job_that_wrote_appends_and_keeps_its_object_until_the_entry_is_applied() {
        let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
        let deps = Deps::new(storage(vec![counter(0, 2)]).await);
        let (scheduler, jobs) = Scheduler::new(deps.clone(), Arc::clone(&logstream));

        scheduler.push(advance("c"));
        let job = jobs.try_recv().expect("the object was free");
        assert_eq!(job.name(), "c", "the job runs for the object it holds");
        job.run().await;

        let (position, entry) = logstream
            .stream_read(1)
            .await
            .expect("the read succeeds")
            .expect("the job appended an entry");
        assert_eq!(position, 1, "the entry landed at the log's first position");
        assert_eq!(
            entry.events()[0].counter,
            counter(1, 2),
            "the entry carries what the reconcile staged"
        );

        scheduler.push(advance("c"));
        assert!(
            jobs.try_recv().is_err(),
            "durable but not yet visible still holds the object"
        );

        scheduler.applied(position);
        assert_eq!(
            jobs.try_recv()
                .expect("the object is free once its change is visible")
                .name(),
            "c"
        );
    }

    /// A job that wrote nothing gives the object back, or it would hold it for good: the change that raised
    /// it is still on the log, so it comes round again — and until then no other task for that object may
    /// be blocked behind a task that is already done.
    #[tokio::test]
    async fn a_reconcile_that_failed_appends_nothing_and_gives_the_object_back() {
        let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
        let deps = Deps::new(storage(vec![counter(0, 2)]).await);
        let (scheduler, jobs) = Scheduler::new(deps.clone(), Arc::clone(&logstream));

        scheduler.push(Box::new(Failing));
        jobs.try_recv().expect("the object was free").run().await;

        assert!(
            logstream
                .stream_read(1)
                .await
                .expect("the read succeeds")
                .is_none(),
            "a reconcile that failed wrote nothing"
        );
        scheduler.push(advance("c"));
        assert_eq!(jobs.try_recv().expect("the object went back").name(), "c");
    }

    /// The same settle rule from the other side: a task with nothing to stage — a counter at its max — must
    /// not append an entry that changes nothing.
    #[tokio::test]
    async fn a_reconcile_with_nothing_to_stage_appends_nothing_and_gives_the_object_back() {
        let logstream: Arc<dyn LogStream> = Arc::new(InMemoryLogStream::default());
        let deps = Deps::new(storage(vec![counter(2, 2)]).await);
        let (scheduler, jobs) = Scheduler::new(deps.clone(), Arc::clone(&logstream));

        scheduler.push(advance("c"));
        jobs.try_recv().expect("the object was free").run().await;

        assert!(
            logstream
                .stream_read(1)
                .await
                .expect("the read succeeds")
                .is_none(),
            "a counter that arrived has nothing to write"
        );
        scheduler.push(advance("c"));
        assert_eq!(jobs.try_recv().expect("the object went back").name(), "c");
    }
}
