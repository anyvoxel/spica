use async_trait::async_trait;
use serde_json::Value;
use tracing::{debug, info};

use spica_protocol::{
    ChangeKind, Event, Job, JobClaim, JobState, Object, ObjectKey, ObjectKind, StopCause,
};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Reply, Task};

/// Answers the requests that run and settle Jobs, and queues the work that keeps their lease current.
///
/// A Job is its own writer: `StopObject` and `DeleteObject` asked by the step that owns it are intents that
/// this dispatcher turns into a look at the Job's key, and only that look writes the row. That is what keeps
/// a stop, a claim and a settlement serialized by one key.
pub struct JobTaskDispatcher;

impl TaskDispatcher for JobTaskDispatcher {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        match &event.object {
            Object::Job(job)
                if event.kind != ChangeKind::Deleted && !job.status.state.is_terminal() =>
            {
                // A pending job has a worker to find; a claimed one has a lease that can run out. Both are
                // the Job's own work, and the leased row is what brings it back when the lease ends.
                queue.enqueue(Box::new(JobReconciler {
                    key: job.meta.key(),
                    action: JobAction::Converge,
                }));
            }
            // A terminal job recorded its outcome; only a request can move it now. A removed one cannot be
            // read at all.
            Object::Job(_) => {}
            // Jobs are the leaves of the object tree: nothing below them raises their work.
            Object::Flow(_)
            | Object::FlowVersion(_)
            | Object::Execution(_)
            | Object::Fiber(_)
            | Object::Activity(_) => {}
        }
    }

    fn requested(&self, request: &Request, queue: &Enqueuer) -> bool {
        match request {
            Request::ClaimJob {
                job,
                worker,
                lease_seconds,
                reply,
            } => {
                queue.enqueue(Box::new(JobReconciler {
                    key: job.clone(),
                    action: JobAction::Claim {
                        worker: worker.clone(),
                        lease_seconds: *lease_seconds,
                        reply: reply.clone(),
                    },
                }));
                true
            }
            Request::CompleteJob {
                job,
                worker,
                output,
                reply,
            } => {
                queue.enqueue(Box::new(JobReconciler {
                    key: job.clone(),
                    action: JobAction::Complete {
                        worker: worker.clone(),
                        output: output.clone(),
                        reply: reply.clone(),
                    },
                }));
                true
            }
            Request::FailJob {
                job,
                worker,
                error,
                cause,
                reply,
            } => {
                queue.enqueue(Box::new(JobReconciler {
                    key: job.clone(),
                    action: JobAction::Fail {
                        worker: worker.clone(),
                        error: error.clone(),
                        cause: cause.clone(),
                        reply: reply.clone(),
                    },
                }));
                true
            }
            Request::WakeJob { job } => {
                queue.enqueue(Box::new(JobReconciler {
                    key: job.clone(),
                    action: JobAction::Converge,
                }));
                true
            }
            // The owning step never writes the Job's row: it asks for the change by key, and the look at that
            // key is what makes the write. A target of another kind is not this dispatcher's to answer.
            Request::StopObject { key, cause } if key.kind == ObjectKind::Job => {
                queue.enqueue(Box::new(JobReconciler {
                    key: key.clone(),
                    action: JobAction::Stop(cause.clone()),
                }));
                true
            }
            Request::DeleteObject { key } if key.kind == ObjectKind::Job => {
                queue.enqueue(Box::new(JobReconciler {
                    key: key.clone(),
                    action: JobAction::Delete,
                }));
                true
            }
            // Another kind's request is not this dispatcher's to answer.
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::CreateExecution { .. }
            | Request::DeleteExecution { .. }
            | Request::CancelExecution { .. }
            | Request::WakeActivity { .. }
            | Request::StopObject { .. }
            | Request::DeleteObject { .. } => false,
        }
    }
}

/// One look at a Job, carrying whatever the arrival asked for. Converge is the look a change or a due lease
/// raises; the rest are the intents that reach the Job's only writer through its key.
struct JobReconciler {
    key: ObjectKey,
    action: JobAction,
}

enum JobAction {
    /// Re-read the row: release a lease that ran out, or re-arm the wake that will.
    Converge,
    /// End the job before any worker settles it.
    Stop(StopCause),
    /// Remove the job: it has no children, so the request and its effect are one entry.
    Delete,
    Claim {
        worker: String,
        lease_seconds: i64,
        reply: Reply<Job>,
    },
    Complete {
        worker: String,
        output: Value,
        reply: Reply<Job>,
    },
    Fail {
        worker: String,
        error: String,
        cause: Option<String>,
        reply: Reply<Job>,
    },
}

#[async_trait]
impl Task for JobReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx) -> Result<(), ExecutionError> {
        let Some(job) = ctx.txn().get_job(&self.key).await? else {
            // An intent aimed at a job that is gone cannot be settled on a row that no longer exists: the
            // caller — a worker, or a step whose job is already removed — hears that it is absent.
            self.refuse(ctx, ExecutionError::NotFound(self.key.to_string()));
            return Ok(());
        };
        match &self.action {
            JobAction::Converge => Self::converge(ctx, job),
            JobAction::Stop(cause) => Self::stop(ctx, job, cause.clone()),
            JobAction::Delete => Self::delete(ctx, job),
            JobAction::Claim {
                worker,
                lease_seconds,
                reply,
            } => Self::claim(ctx, job, worker, *lease_seconds, reply),
            JobAction::Complete {
                worker,
                output,
                reply,
            } => Self::complete(ctx, job, worker, output.clone(), reply),
            JobAction::Fail {
                worker,
                error,
                cause,
                reply,
            } => Self::fail(ctx, job, worker, error.clone(), cause.clone(), reply),
        }
    }
}

impl JobReconciler {
    /// A claimed job whose lease is still running hands its deadline to the timer, so the release happens
    /// even if no worker ever reports back; one whose lease ran out becomes claimable again. Registering on
    /// every look re-arms the in-memory timer after a restart, since the claimed row is the durable record of
    /// when the release is due.
    fn converge(ctx: &mut ReconcileCtx, mut job: Job) -> Result<(), ExecutionError> {
        let JobState::Running { claim } = &job.status.state else {
            // A pending job waits for a worker to claim it; a terminal one recorded its outcome.
            return Ok(());
        };
        let now = ctx.now();
        if now < claim.lease_until {
            ctx.schedule_job_wakeup(job.meta.key(), claim.lease_until);
            debug!(job = %job.meta.key(), worker = %claim.worker, lease_until = claim.lease_until, "a job is claimed");
            return Ok(());
        }
        info!(job = %job.meta.key(), worker = %claim.worker, "the lease of a claimed job ran out");
        job.enter_pending(now);
        ctx.txn().update_job(job);
        Ok(())
    }

    /// Accept the claim, or name why it cannot be: a live lease belongs to another worker, and a settled job
    /// has no work left to take.
    fn claim(
        ctx: &mut ReconcileCtx,
        mut job: Job,
        worker: &str,
        lease_seconds: i64,
        reply: &Reply<Job>,
    ) -> Result<(), ExecutionError> {
        let now = ctx.now();
        let claimable = match &job.status.state {
            JobState::Pending => true,
            // A lease that ran out is a release the look has not written yet; the claim may take it over
            // directly rather than waiting for the releasing look.
            JobState::Running { claim } => claim.lease_until <= now,
            _ => false,
        };
        if !claimable {
            return refuse(
                ctx,
                reply,
                ExecutionError::InvalidRequest(format!(
                    "the job {} cannot be claimed in state {:?}",
                    job.meta.key(),
                    job.status.state
                )),
            );
        }
        let Some(lease_until) = positive_deadline(now, lease_seconds) else {
            return refuse(
                ctx,
                reply,
                ExecutionError::InvalidRequest(format!(
                    "the lease of {lease_seconds} seconds is not a positive duration the clock can hold"
                )),
            );
        };
        info!(job = %job.meta.key(), worker = %worker, lease_until, "a job was claimed");
        job.enter_running(
            JobClaim {
                worker: worker.to_string(),
                lease_until,
            },
            now,
        );
        ctx.txn().update_job(job.clone());
        let reply = reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }

    fn complete(
        ctx: &mut ReconcileCtx,
        mut job: Job,
        worker: &str,
        output: Value,
        reply: &Reply<Job>,
    ) -> Result<(), ExecutionError> {
        if let Err(error) = settlement_refusal(&job, worker, ctx.now()) {
            return refuse(ctx, reply, error);
        }
        info!(job = %job.meta.key(), worker = %worker, "a job completed");
        job.enter_completed(output, ctx.now());
        ctx.txn().update_job(job.clone());
        let reply = reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }

    fn fail(
        ctx: &mut ReconcileCtx,
        mut job: Job,
        worker: &str,
        error: String,
        cause: Option<String>,
        reply: &Reply<Job>,
    ) -> Result<(), ExecutionError> {
        if let Err(error) = settlement_refusal(&job, worker, ctx.now()) {
            return refuse(ctx, reply, error);
        }
        info!(job = %job.meta.key(), worker = %worker, %error, "a job failed");
        job.enter_failed(error, cause, ctx.now());
        ctx.txn().update_job(job.clone());
        let reply = reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }

    /// End a job before a worker settles it. A job that already recorded an outcome keeps it: the stop has
    /// nothing left to end.
    fn stop(ctx: &mut ReconcileCtx, mut job: Job, cause: StopCause) -> Result<(), ExecutionError> {
        if job.status.state.is_terminal() {
            debug!(job = %job.meta.key(), "a settled job keeps its outcome");
            return Ok(());
        }
        info!(job = %job.meta.key(), ?cause, "a job was stopped");
        let now = ctx.now();
        match cause {
            StopCause::Cancel => job.enter_cancelled(now),
            StopCause::Terminate(termination) => job.enter_terminated(termination, now),
        }
        ctx.txn().update_job(job);
        Ok(())
    }

    /// A Job owns nothing, so its removal is one entry: there is no child to wait for.
    fn delete(ctx: &mut ReconcileCtx, job: Job) -> Result<(), ExecutionError> {
        info!(job = %job.meta.key(), "a job was removed");
        ctx.txn().delete_job(job);
        Ok(())
    }

    /// Tell the caller the intent was refused. An internal intent has no caller: nothing was written, and
    /// the parent keeps re-deriving it until the job is there or the parent is gone.
    fn refuse(&self, ctx: &mut ReconcileCtx, error: ExecutionError) {
        match &self.action {
            JobAction::Claim { reply, .. }
            | JobAction::Complete { reply, .. }
            | JobAction::Fail { reply, .. } => {
                let reply = reply.clone();
                ctx.append_side_effect(move || reply.reject(error));
            }
            JobAction::Converge | JobAction::Stop(_) | JobAction::Delete => {}
        }
    }
}

/// Settle a request on its own answer: the refusal is a side effect, so it is delivered the moment the job is
/// known to have written nothing.
fn refuse(
    ctx: &mut ReconcileCtx,
    reply: &Reply<Job>,
    error: ExecutionError,
) -> Result<(), ExecutionError> {
    let reply = reply.clone();
    ctx.append_side_effect(move || reply.reject(error));
    Ok(())
}

/// Whether `worker` may settle `job` now. A settlement is fenced by the claim: the same worker, and reported
/// before the lease ends. A worker whose lease ran out cannot overwrite the outcome of the one that took the
/// work over.
fn settlement_refusal(job: &Job, worker: &str, now: i64) -> Result<(), ExecutionError> {
    match &job.status.state {
        JobState::Running { claim } if claim.worker != worker => {
            Err(ExecutionError::InvalidRequest(format!(
                "the job {} is claimed by {}, not by {worker}",
                job.meta.key(),
                claim.worker
            )))
        }
        JobState::Running { claim } if now >= claim.lease_until => {
            Err(ExecutionError::InvalidRequest(format!(
                "the lease held by {worker} on the job {} ended at {}",
                job.meta.key(),
                claim.lease_until
            )))
        }
        JobState::Running { .. } => Ok(()),
        state => Err(ExecutionError::InvalidRequest(format!(
            "the job {} is not claimed; it is {state:?}",
            job.meta.key()
        ))),
    }
}

/// The instant `lease_seconds` from `now`, if a positive duration fits the clock.
fn positive_deadline(now: i64, lease_seconds: i64) -> Option<i64> {
    if lease_seconds <= 0 {
        return None;
    }
    now.checked_add(lease_seconds)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::time::Duration;

    use serde_json::json;
    use tokio::sync::{mpsc, watch};

    use super::*;

    use crate::runtime::SideEffects;
    use crate::runtime::deps::{Clock, Deps};
    use crate::runtime::runnable_task::RunnableTask;
    use crate::runtime::scheduler::Scheduler;
    use spica_logstream_memory::InMemoryLogStream;
    use spica_protocol::{
        Batch, JobSpec, JobStatus, ObjectMeta, ObjectName, ObjectUid, Termination,
    };
    use spica_storage::Storage;
    use spica_storage_memory::InMemoryStorage;
    use spica_timer::Timer;

    struct FixedClock(AtomicI64);

    impl Clock for FixedClock {
        fn now(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn job_row(state: JobState) -> Job {
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");
        Job {
            meta: ObjectMeta::new(
                ObjectKey::new(
                    ObjectKind::Job,
                    ObjectName::generated_sequence(execution.base(), 7),
                ),
                ObjectUid::from(7u128),
                100,
            ),
            spec: JobSpec {
                resource: "arn:aws:states:::lambda:invoke".to_string(),
                arguments: json!({"order": "a"}),
            },
            status: JobStatus { state },
        }
    }

    fn running(worker: &str, lease_until: i64) -> JobState {
        JobState::Running {
            claim: JobClaim {
                worker: worker.to_string(),
                lease_until,
            },
        }
    }

    fn reconciler(job: &Job, action: JobAction) -> JobReconciler {
        JobReconciler {
            key: job.meta.key(),
            action,
        }
    }

    async fn seeded(job: Job, now: i64) -> (Deps, Arc<FixedClock>) {
        let storage = Arc::new(InMemoryStorage::default());
        let mut txn = storage.begin();
        txn.create_job(job);
        txn.set_cursor(0);
        txn.commit().await.expect("the write succeeds");
        let mut deps = Deps::new(storage);
        let fixed = Arc::new(FixedClock(AtomicI64::new(now)));
        let clock: Arc<dyn Clock> = fixed.clone();
        deps.clock = Arc::clone(&clock);
        deps.timer = Arc::new(Timer::new(clock));
        (deps, fixed)
    }

    async fn stage_with_effects(task: &JobReconciler, deps: &Deps) -> (Batch, SideEffects) {
        let mut ctx = ReconcileCtx::new(deps);
        task.reconcile(&mut ctx)
            .await
            .expect("the reconcile succeeds");
        let side_effects = ctx.take_side_effects();
        (ctx.into_batch(), side_effects)
    }

    async fn stage(task: &JobReconciler, deps: &Deps) -> Batch {
        stage_with_effects(task, deps).await.0
    }

    /// The row one entry wrote, panicking unless the batch holds exactly one Job event.
    fn written(batch: &Batch) -> (&ChangeKind, &Job) {
        let events = batch.events();
        assert_eq!(events.len(), 1, "the look writes exactly one entry");
        let Object::Job(job) = &events[0].object else {
            panic!("the entry carries the Job");
        };
        (&events[0].kind, job)
    }

    /// An enqueuer over seams nothing here reaches through, plus the queue the work it raises lands in.
    fn queue() -> (Enqueuer, async_channel::Receiver<RunnableTask>) {
        let (scheduler, runnable_tasks) = Scheduler::new(
            Deps::new(Arc::new(InMemoryStorage::default())),
            Arc::new(InMemoryLogStream::default()),
        );
        (Enqueuer::new(scheduler), runnable_tasks)
    }

    fn queued(runnable_tasks: &async_channel::Receiver<RunnableTask>) -> Option<ObjectKey> {
        runnable_tasks
            .try_recv()
            .ok()
            .map(|runnable| runnable.key().clone())
    }

    /// A claim writes the Running state and answers the worker with the row it wrote.
    #[tokio::test]
    async fn a_claim_moves_a_pending_job_to_running_and_answers_with_it() {
        let job = job_row(JobState::Pending);
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &reconciler(
                &job,
                JobAction::Claim {
                    worker: "workers-a".to_string(),
                    lease_seconds: 30,
                    reply,
                },
            ),
            &deps,
        )
        .await;
        side_effects.flush();

        let (kind, claimed) = written(&batch);
        assert_eq!(*kind, ChangeKind::Modified);
        assert_eq!(claimed.status.state, running("workers-a", 130));
        assert_eq!(claimed.meta.generation, 2, "the claim moved the revision");
        assert_eq!(
            answer
                .await
                .expect("the answer arrived")
                .expect("the claim is durable"),
            claimed.clone(),
            "the worker hears what its claim left on the log"
        );
    }

    /// A live lease belongs to its holder: another worker's claim is refused and writes nothing.
    #[tokio::test]
    async fn a_claim_is_refused_while_another_worker_holds_a_live_lease() {
        let job = job_row(running("workers-a", 130));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &reconciler(
                &job,
                JobAction::Claim {
                    worker: "workers-b".to_string(),
                    lease_seconds: 30,
                    reply,
                },
            ),
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty(), "a refused claim writes nothing");
        assert!(matches!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the claim is refused"),
            ExecutionError::InvalidRequest(_)
        ));
    }

    /// A lease that ran out makes the job claimable again, and a claim can take it over without waiting for
    /// the releasing look to write first.
    #[tokio::test]
    async fn an_expired_lease_can_be_taken_over_directly() {
        let job = job_row(running("workers-a", 100));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &reconciler(
                &job,
                JobAction::Claim {
                    worker: "workers-b".to_string(),
                    lease_seconds: 30,
                    reply,
                },
            ),
            &deps,
        )
        .await;
        side_effects.flush();

        let (_, claimed) = written(&batch);
        assert_eq!(claimed.status.state, running("workers-b", 130));
        assert!(answer.await.expect("the answer arrived").is_ok());
    }

    /// The releasing look turns a lapsed claim back into a pending job.
    #[tokio::test]
    async fn converge_releases_a_lease_that_ran_out() {
        let job = job_row(running("workers-a", 100));
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(&reconciler(&job, JobAction::Converge), &deps).await;

        let (_, released) = written(&batch);
        assert_eq!(released.status.state, JobState::Pending);
    }

    /// A live lease is handed to the timer, and the due wake-up names the job: that is what releases work
    /// abandoned by a worker that stopped reporting.
    #[tokio::test]
    async fn a_live_lease_registers_its_release_with_the_timer() {
        let job = job_row(running("workers-a", 130));
        let (mut deps, clock) = seeded(job.clone(), 100).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let (stop, stopping) = watch::channel(false);
        let timer = Arc::clone(&deps.timer);
        let running = tokio::spawn(timer.run(stopping));

        let (batch, side_effects) =
            stage_with_effects(&reconciler(&job, JobAction::Converge), &deps).await;
        assert!(
            batch.events().is_empty(),
            "a claimed job writes nothing on a look"
        );
        side_effects.flush();

        clock.0.store(130, Ordering::SeqCst);
        let key = job.meta.key();
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::WakeJob { job } if job == key),
            "the due wake names the claimed job"
        );

        let _ = stop.send(true);
        running.await.expect("the timer loop stops cleanly");
    }

    /// The claiming worker's completion records the output it reported.
    #[tokio::test]
    async fn the_claiming_worker_completes_the_job_with_its_output() {
        let job = job_row(running("workers-a", 130));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &reconciler(
                &job,
                JobAction::Complete {
                    worker: "workers-a".to_string(),
                    output: json!({"total": 3}),
                    reply,
                },
            ),
            &deps,
        )
        .await;
        side_effects.flush();

        let (_, completed) = written(&batch);
        assert_eq!(
            completed.status.state,
            JobState::Completed {
                output: json!({"total": 3})
            }
        );
        assert!(answer.await.expect("the answer arrived").is_ok());
    }

    /// A settlement after the lease ended is refused: the work went back to the pool, and the row must not
    /// record an outcome for a worker that may no longer have been running it.
    #[tokio::test]
    async fn a_settlement_after_the_lease_ended_is_refused() {
        let job = job_row(running("workers-a", 100));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &reconciler(
                &job,
                JobAction::Fail {
                    worker: "workers-a".to_string(),
                    error: "States.TaskFailed".to_string(),
                    cause: None,
                    reply,
                },
            ),
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty());
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the settlement is refused")
                .to_string()
                .contains("ended at")
        );
    }

    /// A worker that does not hold the claim cannot settle the job.
    #[tokio::test]
    async fn a_settlement_from_another_worker_is_refused() {
        let job = job_row(running("workers-a", 130));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &reconciler(
                &job,
                JobAction::Complete {
                    worker: "workers-b".to_string(),
                    output: json!(null),
                    reply,
                },
            ),
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty());
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the settlement is refused")
                .to_string()
                .contains("workers-a")
        );
    }

    /// A stop ends an open job as cancelled, and leaves a settled one exactly as it recorded it.
    #[tokio::test]
    async fn stop_cancels_an_open_job_and_keeps_a_settled_one() {
        let job = job_row(running("workers-a", 130));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let batch = stage(&reconciler(&job, JobAction::Stop(StopCause::Cancel)), &deps).await;
        let (_, cancelled) = written(&batch);
        assert_eq!(cancelled.status.state, JobState::Cancelled);

        let settled = job_row(JobState::Completed {
            output: json!({"total": 3}),
        });
        let (deps, _clock) = seeded(settled.clone(), 100).await;
        let (batch, side_effects) = stage_with_effects(
            &reconciler(&settled, JobAction::Stop(StopCause::Cancel)),
            &deps,
        )
        .await;
        side_effects.flush();
        assert!(
            batch.events().is_empty(),
            "a settled job keeps the outcome it already wrote"
        );
    }

    /// Ending a run terminates its jobs with the cause the run settled on, which the owning step reads.
    #[tokio::test]
    async fn a_terminated_job_carries_the_termination() {
        let job = job_row(JobState::Pending);
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(
            &reconciler(
                &job,
                JobAction::Stop(StopCause::Terminate(Termination::inconsistent(
                    "the definition is not runnable",
                ))),
            ),
            &deps,
        )
        .await;

        let (_, terminated) = written(&batch);
        assert_eq!(
            terminated.status.state,
            JobState::Terminated {
                termination: Termination::inconsistent("the definition is not runnable")
            }
        );
    }

    /// A job owns nothing, so its removal is one entry: no mark, no waiting for children.
    #[tokio::test]
    async fn delete_removes_the_row_in_one_entry() {
        let job = job_row(JobState::Completed {
            output: json!(null),
        });
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(&reconciler(&job, JobAction::Delete), &deps).await;

        let (kind, removed) = written(&batch);
        assert_eq!(*kind, ChangeKind::Deleted);
        assert_eq!(removed.meta.key(), job.meta.key());
    }

    /// The dispatcher raises the Job's own work only while it has some: a pending or claimed job is looked
    /// at, a settled or removed one is not.
    #[tokio::test]
    async fn a_change_raises_work_only_for_a_job_that_still_has_some() {
        let dispatcher = JobTaskDispatcher;
        // Each case gets its own queue: a key never runs two tasks at once, so a second look would queue
        // behind the first instead of arriving.
        for job in [
            job_row(JobState::Pending),
            job_row(running("workers-a", 130)),
        ] {
            let (enqueuer, runnable_tasks) = queue();
            dispatcher.changed(&Event::modified(job.clone()), &enqueuer);
            assert_eq!(queued(&runnable_tasks), Some(job.meta.key()));
        }

        let settled = job_row(JobState::Completed {
            output: json!(null),
        });
        let (enqueuer, runnable_tasks) = queue();
        dispatcher.changed(&Event::modified(settled), &enqueuer);
        assert_eq!(
            queued(&runnable_tasks),
            None,
            "a settled job has no work left"
        );

        let (enqueuer, runnable_tasks) = queue();
        dispatcher.changed(
            &Event {
                kind: ChangeKind::Deleted,
                object: Object::Job(job_row(JobState::Pending)),
            },
            &enqueuer,
        );
        assert_eq!(
            queued(&runnable_tasks),
            None,
            "a removed job cannot be looked at"
        );
    }

    /// A request aimed at a Job enters through its own key, and one aimed at another kind is left alone.
    #[tokio::test]
    async fn requests_reach_the_job_they_name_and_no_other() {
        let (queue, runnable_tasks) = queue();
        let dispatcher = JobTaskDispatcher;
        let job = job_row(JobState::Pending);
        let key = job.meta.key();
        let (reply, _answer) = Reply::channel();

        assert!(dispatcher.requested(
            &Request::ClaimJob {
                job: key.clone(),
                worker: "workers-a".to_string(),
                lease_seconds: 30,
                reply,
            },
            &queue,
        ));
        assert_eq!(queued(&runnable_tasks), Some(key.clone()));

        assert!(!dispatcher.requested(
            &Request::StopObject {
                key: ObjectKey::new(
                    ObjectKind::Activity,
                    ObjectName::new("run-1").expect("a fixture name"),
                ),
                cause: StopCause::Cancel,
            },
            &queue,
        ));
        assert_eq!(queued(&runnable_tasks), None);
    }
}
