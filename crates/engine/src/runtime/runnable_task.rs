use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tracing::{debug, error};

use spica_logstream::LogStream;
use spica_protocol::{ObjectKey, encode_batch};

use crate::error::fatal;
use crate::runtime::Task;
use crate::runtime::committer::Conflict;
use crate::runtime::ctx::ReconcileCtx;
use crate::runtime::deps::Deps;
use crate::runtime::scheduler::Scheduler;

/// One task bound with everything it takes to carry it out: the reconcile, the append, and giving the object
/// back — right away when it wrote nothing, otherwise once the entry it wrote is visible.
///
/// An executor runs one of these knowing none of that, which is what lets §5.3's "the executor does not
/// understand the task's type" hold to the end of the chain: what reaches it is a future, not work.
pub(crate) struct RunnableTask {
    /// The object it runs for: this runtime's own bookkeeping, and what its logs name.
    key: ObjectKey,
    run: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl RunnableTask {
    pub(crate) fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Carry it out. It takes `self` because the future *is* the runnable task: once run, nothing of it is left.
    pub(crate) async fn run(self) {
        self.run.await
    }
}

/// Bind a dispatched task into a runnable task.
///
/// The object is already occupied when this is called — taking it and deciding to run the task are one step
/// under the scheduler's lock — so all that is left to say here is when it comes back.
pub(crate) fn bind<L: LogStream + ?Sized + 'static>(
    deps: &Deps,
    logstream: &Arc<L>,
    scheduler: &Arc<Scheduler<L>>,
    task: Box<dyn Task>,
) -> RunnableTask {
    let key = task.key().clone();
    let held = key.clone();
    let deps = deps.clone();
    let logstream = Arc::clone(logstream);
    // Weak, because a runnable task waits in the queue the scheduler owns: a strong handle would close a cycle that
    // keeps the whole runtime alive after the engine holding it is gone. The controller outlives every runnable task it
    // dispatches, so upgrade only fails once nothing is left to give the object back to.
    let scheduler = Arc::downgrade(scheduler);
    RunnableTask {
        key,
        run: Box::pin(async move {
            const MAX_RETRIES: usize = 8;
            let mut retries = 0usize;
            loop {
                let mut ctx = match ReconcileCtx::new(&deps) {
                    Ok(ctx) => ctx,
                    Err(error) => {
                        error!(key = %held, %error, "opening a reconcile session failed");
                        if let Some(scheduler) = scheduler.upgrade() {
                            scheduler.release(&held);
                        }
                        return;
                    }
                };
                if let Err(error) = task.reconcile(&mut ctx).await {
                    // Not fatal, and not a lost cause either: the change that raised this task is still on the
                    // log, so the next change to the object raises it again. The object goes back rather than
                    // staying occupied by a task that wrote nothing — and the side effects go unrun, because
                    // nothing they were waiting for was settled.
                    error!(key = %held, %error, "the reconcile failed");
                    if let Some(scheduler) = scheduler.upgrade() {
                        scheduler.release(&held);
                    }
                    return;
                }

                // The batch's records share one creation time, taken from the engine clock rather than from
                // the objects the events describe.
                let created_at = ctx.now();
                let side_effects = ctx.take_side_effects();
                let (batch, active) = ctx.finish();
                if batch.events().is_empty() {
                    // A task that finds nothing left to do must not append an entry that changes nothing, or the
                    // chain would feed itself an unbounded tail of empty entries. Nothing had to become durable,
                    // so whatever was waiting on this reconcile is settled now — a refusal is answered this way,
                    // since a refused request writes no entry at all.
                    debug!(key = %held, "nothing to write");
                    side_effects.flush();
                    if let Some(scheduler) = scheduler.upgrade() {
                        scheduler.release(&held);
                    }
                    return;
                }

                let reservation = match deps
                    .committer
                    .clone()
                    .reserve(active.expect("a reconcile context is always tracked"))
                    .await
                {
                    Ok(reservation) => reservation,
                    Err(conflict) => {
                        if !retry_or_release(
                            &deps,
                            &scheduler,
                            &held,
                            &conflict,
                            &mut retries,
                            MAX_RETRIES,
                        )
                        .await
                        {
                            return;
                        }
                        continue;
                    }
                };

                let records = match encode_batch(&batch, created_at) {
                    Ok(records) => records,
                    Err(error) => fatal(
                        &crate::error::ExecutionError::Log(error.to_string()),
                        "encoding a batch for the log failed",
                    ),
                };
                let range = match logstream.append_batch(records).await {
                    Ok(range) => range,
                    Err(error) => fatal(&error.into(), "appending to the log failed"),
                };
                reservation.commit(range.last());
                debug!(
                    key = %held,
                    first_lsn = %range.first(),
                    last_lsn = %range.last(),
                    events = batch.events().len(),
                    "appended a batch"
                );
                // The write is durable now, so this is the first moment a side effect may run.
                side_effects.flush();
                // Durable, but not yet visible: the object stays held until the applier applies the
                // batch's last LSN.
                if let Some(scheduler) = scheduler.upgrade() {
                    scheduler.appended(range.last(), &held);
                }
                return;
            }
        }),
    }
}

async fn retry_or_release<L: LogStream + ?Sized + 'static>(
    deps: &Deps,
    scheduler: &std::sync::Weak<Scheduler<L>>,
    held: &ObjectKey,
    conflict: &Conflict,
    retries: &mut usize,
    max_retries: usize,
) -> bool {
    *retries += 1;
    if *retries > max_retries {
        error!(
            key = %held,
            conflict = %conflict.key,
            retry_after = %conflict.retry_after,
            retries = *retries - 1,
            "reconcile retries exhausted"
        );
        if let Some(scheduler) = scheduler.upgrade() {
            scheduler.release(held);
        }
        return false;
    }
    debug!(
        key = %held,
        conflict = %conflict.key,
        retry_after = %conflict.retry_after,
        retry = *retries,
        "commit conflicted; waiting for the projection before retrying"
    );
    deps.committer.wait_for_applied(conflict.retry_after).await;
    true
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use super::*;

    use crate::error::ExecutionError;
    use crate::runtime::Reply;
    use crate::testing::{NoopTask, TestSeams, flow, flow_key, handed_out};
    use spica_logstream::{Lsn, ReadEnd};
    use spica_protocol::{Flow, Object, decode_event};
    use spica_storage::{ReadSet, WriteSet};

    async fn read_event(logstream: &Arc<dyn LogStream>, lsn: u64) -> Option<Object> {
        let lsn = Lsn::new(lsn);
        let mut reader = logstream
            .read_stream(lsn, ReadEnd::Inclusive(lsn))
            .await
            .expect("the read opens");
        reader
            .next()
            .await
            .expect("the read succeeds")
            .map(|entry| {
                decode_event(&entry.record)
                    .expect("the event decodes")
                    .object
            })
    }

    /// A task that stages one update: the shape any task's write takes.
    struct Stages {
        key: ObjectKey,
        flow: Flow,
    }

    #[async_trait]
    impl Task for Stages {
        fn key(&self) -> &ObjectKey {
            &self.key
        }

        async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
            ctx.txn().update_flow(self.flow.clone()).await;
            Ok(())
        }
    }

    /// A task that cannot get through.
    struct Fails(ObjectKey);

    #[async_trait]
    impl Task for Fails {
        fn key(&self) -> &ObjectKey {
            &self.0
        }

        async fn reconcile(&self, _ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
            Err(ExecutionError::Storage(
                "the projection is gone".to_string(),
            ))
        }
    }

    /// What a caller-facing task decides, and how its caller hears about it.
    enum Answer {
        Accept,
        Refuse,
        /// Stages acceptance and then fails: nothing becomes durable, so the side effect must not run.
        FailAfterAccept,
    }

    /// A task that answers a caller through a side effect, the way a dispatcher answering a request does.
    struct ForCaller {
        key: ObjectKey,
        flow: Option<Flow>,
        answer: Answer,
        reply: Reply<Flow>,
    }

    #[async_trait]
    impl Task for ForCaller {
        fn key(&self) -> &ObjectKey {
            &self.key
        }

        async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
            let reply = self.reply.clone();
            match self.answer {
                Answer::Accept => {
                    if let Some(flow) = &self.flow {
                        ctx.txn().update_flow(flow.clone()).await;
                    }
                    ctx.append_side_effect(move || reply.accept(answered()));
                    Ok(())
                }
                Answer::Refuse => {
                    ctx.append_side_effect(move || {
                        reply.reject(ExecutionError::InvalidRequest("nothing to do".to_string()))
                    });
                    Ok(())
                }
                Answer::FailAfterAccept => {
                    ctx.append_side_effect(move || reply.accept(answered()));
                    Err(ExecutionError::Storage(
                        "the projection is gone".to_string(),
                    ))
                }
            }
        }
    }

    /// The seams a test runs on, holding the rows it starts from.
    async fn seams(flows: Vec<Flow>) -> TestSeams {
        let seams = TestSeams::open();
        let storage = seams.storage();
        let mut txn = crate::testing::txn(&storage);
        for flow in flows {
            txn.create_flow(flow);
        }
        let batch = txn.into_batch();
        crate::testing::apply_events(&seams.storage(), batch.events()).await;
        seams
    }

    /// The row a `ForCaller` accepts with: what the payload holds only matters to `Reply`, so the fixture
    /// supplies a Flow rather than deriving one.
    fn answered() -> Flow {
        flow("c", 100)
    }

    /// Stages an update and counts attempts and accepted side effects, so a retry proves it reran the
    /// reconcile but only flushed its side effect once.
    struct CountedAccept {
        key: ObjectKey,
        flow: Flow,
        attempts: Arc<AtomicUsize>,
        accepted: Arc<AtomicUsize>,
        reply: Reply<Flow>,
    }

    #[async_trait]
    impl Task for CountedAccept {
        fn key(&self) -> &ObjectKey {
            &self.key
        }

        async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            ctx.txn().update_flow(self.flow.clone()).await;
            let reply = self.reply.clone();
            let accepted = Arc::clone(&self.accepted);
            ctx.append_side_effect(move || {
                accepted.fetch_add(1, Ordering::SeqCst);
                reply.accept(answered());
            });
            Ok(())
        }
    }

    /// §5.3 supplementary constraint 3: a runnable task appends what its task staged, and the object stays held past
    /// the append — durable is not yet visible — until the applier has applied that entry.
    #[tokio::test]
    async fn a_runnable_task_that_wrote_appends_and_keeps_its_object_until_the_entry_is_applied() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));
        let staged = flow("c", 100);

        scheduler.push(Box::new(Stages {
            key: flow_key("c"),
            flow: staged.clone(),
        }));
        let runnable = runnable_tasks.try_recv().expect("the object was free");
        assert_eq!(
            runnable.key(),
            &flow_key("c"),
            "the runnable task runs for the object it holds"
        );
        runnable.run().await;

        assert_eq!(
            read_event(&logstream, 1).await,
            Some(Object::from(staged)),
            "the entry carries what the reconcile staged"
        );

        scheduler.push(Box::new(NoopTask::new(flow_key("c"))));
        assert!(
            runnable_tasks.try_recv().is_err(),
            "durable but not yet visible still holds the object"
        );

        scheduler.applied(Lsn::new(1));
        assert_eq!(
            handed_out(&runnable_tasks).expect("the object is free once its change is visible"),
            flow_key("c")
        );
    }

    /// A runnable task that wrote nothing gives the object back, or it would hold it for good: the change that raised
    /// it is still on the log, so it comes round again — and until then no other task for that object may
    /// be blocked behind a task that is already done.
    #[tokio::test]
    async fn a_reconcile_that_failed_appends_nothing_and_gives_the_object_back() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));

        scheduler.push(Box::new(Fails(flow_key("c"))));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;

        assert!(
            read_event(&logstream, 1).await.is_none(),
            "a reconcile that failed wrote nothing"
        );
        scheduler.push(Box::new(NoopTask::new(flow_key("c"))));
        assert_eq!(
            handed_out(&runnable_tasks).expect("the object went back"),
            flow_key("c")
        );
    }

    /// The same rule from the other side: a task with nothing to stage must not append an entry that changes
    /// nothing.
    #[tokio::test]
    async fn a_reconcile_with_nothing_to_stage_appends_nothing_and_gives_the_object_back() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));

        scheduler.push(Box::new(NoopTask::new(flow_key("c"))));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;

        assert!(
            read_event(&logstream, 1).await.is_none(),
            "a task that staged nothing wrote nothing"
        );
        scheduler.push(Box::new(NoopTask::new(flow_key("c"))));
        assert_eq!(
            handed_out(&runnable_tasks).expect("the object went back"),
            flow_key("c")
        );
    }

    /// The caller hears "yes" only after the entry its task staged is on the log — never before.
    #[tokio::test]
    async fn a_runnable_task_runs_its_side_effects_once_the_entry_is_appended() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));
        let (reply, answer) = Reply::channel();

        scheduler.push(Box::new(ForCaller {
            key: flow_key("c"),
            flow: Some(flow("c", 100)),
            answer: Answer::Accept,
            reply,
        }));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;

        assert_eq!(
            answer
                .await
                .expect("the caller was answered")
                .expect("the write is durable"),
            answered(),
            "the entry is durable, so the write is accepted with the row it left"
        );
    }

    /// A refusal writes no entry, so there is no append to wait for: the side effects settle as soon as the
    /// reconcile is known to have written nothing.
    #[tokio::test]
    async fn a_refused_request_is_answered_even_though_nothing_is_appended() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));
        let (reply, answer) = Reply::channel();

        scheduler.push(Box::new(ForCaller {
            key: flow_key("c"),
            flow: None,
            answer: Answer::Refuse,
            reply,
        }));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;

        let error = answer
            .await
            .expect("the caller was answered")
            .expect_err("the request was refused");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
    }

    /// A reconcile that failed settles nothing, so nothing it staged runs — not even an answer. The caller
    /// sees the channel close, which is the same failure every abandoned path reports.
    #[tokio::test]
    async fn a_failed_reconcile_runs_no_side_effect() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));
        let (reply, answer) = Reply::channel();

        scheduler.push(Box::new(ForCaller {
            key: flow_key("c"),
            flow: None,
            answer: Answer::FailAfterAccept,
            reply,
        }));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;

        assert!(answer.await.is_err(), "the staged acceptance never ran");
    }

    /// A conflict waits until the projection reaches the committing LSN, then retries on a new snapshot
    /// and flushes side effects once.
    #[tokio::test]
    async fn a_conflicted_reconcile_retries_after_the_projection_becomes_visible() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));
        let committer = deps.committer.clone();
        let mut writes = WriteSet::default();
        writes.record(flow_key("c"));
        let mut seed = committer.track(Lsn::new(0));
        seed.set_sets(ReadSet::default(), writes);
        committer
            .clone()
            .reserve(seed)
            .await
            .expect("the seed reserves")
            .commit(Lsn::new(1));
        let attempts = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (reply, answer) = Reply::channel();
        let updater = tokio::spawn({
            let committer = Arc::clone(&committer);
            let storage = deps.storage();
            let attempts = Arc::clone(&attempts);
            async move {
                while attempts.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
                storage
                    .commit(Vec::new(), 1, 0)
                    .await
                    .expect("the projection advances");
                committer.applied(Lsn::new(1));
            }
        });
        scheduler.push(Box::new(CountedAccept {
            key: flow_key("c"),
            flow: flow("c", 100),
            attempts: Arc::clone(&attempts),
            accepted: Arc::clone(&accepted),
            reply,
        }));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;
        updater.await.expect("the updater finishes");

        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "the reconcile ran again on a fresh snapshot"
        );
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "only the successful attempt ran its side effect"
        );
        assert_eq!(
            answer
                .await
                .expect("the caller was answered")
                .expect("the retried write is durable"),
            answered()
        );
        assert_eq!(
            read_event(&logstream, 1).await,
            Some(Object::from(flow("c", 100)))
        );
    }

    /// An object whose conflicts never clear is released after bounded retries, and no attempt's side
    /// effects run.
    #[tokio::test]
    async fn an_exhausted_conflict_retry_releases_the_object_without_side_effects() {
        let deps = seams(vec![flow("c", 0)]).await;
        let logstream = deps.logstream();
        let (scheduler, runnable_tasks) = Scheduler::new(deps.deps(), Arc::clone(&logstream));
        let committer = deps.committer.clone();
        let pin = committer.track(Lsn::new(0));
        let mut writes = WriteSet::default();
        writes.record(flow_key("c"));
        let mut seed = committer.track(Lsn::new(0));
        seed.set_sets(ReadSet::default(), writes);
        committer
            .clone()
            .reserve(seed)
            .await
            .expect("the seed reserves")
            .commit(Lsn::new(1));
        committer.applied(Lsn::new(1));
        let (reply, answer) = Reply::channel();

        scheduler.push(Box::new(ForCaller {
            key: flow_key("c"),
            flow: Some(flow("c", 100)),
            answer: Answer::Accept,
            reply,
        }));
        runnable_tasks
            .try_recv()
            .expect("the object was free")
            .run()
            .await;

        assert!(answer.await.is_err(), "conflicted side effects never ran");
        assert!(
            read_event(&logstream, 1).await.is_none(),
            "no conflicted entry reached the log"
        );
        scheduler.push(Box::new(NoopTask::new(flow_key("c"))));
        assert_eq!(
            handed_out(&runnable_tasks).expect("the object went back"),
            flow_key("c")
        );
        drop(pin);
    }
}
