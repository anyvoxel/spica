use async_trait::async_trait;
use serde_json::Value;
use tracing::{debug, info, warn};

use spica_protocol::{
    ChangeKind, Event, Job, JobClaim, JobState, JobStatus, Object, ObjectKey, StopCause,
};

use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::{Enqueuer, ReconcileCtx, Reply, Task};

/// Answers the requests that run and settle Jobs, and queues the work that keeps their lease current.
///
/// Claims and settlements arrive by key, and the step that owns a Job records a stop on the job's spec and
/// marks it for deletion; first-committer-wins serializes those writes with claims and settlements on the
/// Job key. The Job's own reconciler carries out the stop or removes it.
pub struct JobTaskDispatcher;

impl TaskDispatcher for JobTaskDispatcher {
    fn changed(&self, event: &Event, queue: &Enqueuer) {
        match &event.object {
            Object::Job(job) if event.kind != ChangeKind::Deleted => {
                // Whether the job still has work — a lease to arm, a deletion to carry out — is the
                // reconciler's to read from the row, so the dispatch does not repeat its state checks.
                queue.enqueue(Box::new(JobReconciler {
                    key: job.meta.key(),
                }));
            }
            // A removed job cannot be read.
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
            Request::ClaimJob { job, worker, reply } => {
                queue.enqueue(Box::new(ClaimJob {
                    key: job.clone(),
                    worker: worker.clone(),
                    reply: reply.clone(),
                }));
                true
            }
            Request::RenewJobClaim { job, worker, reply } => {
                queue.enqueue(Box::new(RenewJobClaim {
                    key: job.clone(),
                    worker: worker.clone(),
                    reply: reply.clone(),
                }));
                true
            }
            Request::CompleteJob {
                job,
                worker,
                output,
                reply,
            } => {
                queue.enqueue(Box::new(CompleteJob {
                    key: job.clone(),
                    worker: worker.clone(),
                    output: output.clone(),
                    reply: reply.clone(),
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
                queue.enqueue(Box::new(FailJob {
                    key: job.clone(),
                    worker: worker.clone(),
                    error: error.clone(),
                    cause: cause.clone(),
                    reply: reply.clone(),
                }));
                true
            }
            Request::InternalWakeJob { job } => {
                queue.enqueue(Box::new(JobReconciler { key: job.clone() }));
                true
            }
            // Another kind's request is not this dispatcher's to answer.
            Request::CreateFlow { .. }
            | Request::PublishFlowVersion { .. }
            | Request::CreateExecution { .. }
            | Request::DeleteExecution { .. }
            | Request::CancelExecution { .. }
            | Request::InternalWakeExecution { .. }
            | Request::InternalWakeActivity { .. } => false,
        }
    }
}

/// One look at a Job: carry out a recorded stop, arm the wake for a claimed lease, release one that ran
/// out, or remove a marked job.
///
/// Registering on every look re-arms the in-memory timer after a restart, since the claimed row is the
/// durable record of when the release is due.
struct JobReconciler {
    key: ObjectKey,
}

#[async_trait]
impl Task for JobReconciler {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(mut job) = ctx.txn().get_job(&self.key).await? else {
            return Ok(());
        };
        if job.meta.deletion_timestamp.is_some() {
            // A marked job owns nothing, so removing itself is the whole step; the `Deleted` event wakes
            // the owning step to look again.
            info!(job = %job.meta.key(), "a job was removed");
            ctx.txn().delete_job(job).await;
            return Ok(());
        }
        // The owning Task advanced spec.attempt: whatever status remains belongs to the earlier attempt
        // and is discarded, even while it still carries a running claim, because a Job stop never waits
        // for the external worker.
        if job.spec.attempt != job.status.attempt {
            let old_attempt = job.status.attempt;
            let had_running_claim = matches!(job.status.state, JobState::Running { .. });
            if had_running_claim {
                warn!(
                    job = %job.meta.key(),
                    old_attempt,
                    new_attempt = job.spec.attempt,
                    "discarding an earlier attempt's running claim while resetting the job"
                );
            }
            job.status = JobStatus {
                attempt: job.spec.attempt,
                state: JobState::Pending,
            };
            info!(
                job = %job.meta.key(),
                old_attempt,
                attempt = job.spec.attempt,
                "reset a job to the attempt its owning step requires"
            );
            ctx.txn().update_job(job).await;
            return Ok(());
        }
        if let Some(cause) = &job.spec.stop {
            if job.status.state.is_terminal() {
                debug!(job = %job.meta.key(), ?cause, "a settled job keeps its outcome despite a stop");
                return Ok(());
            }
            info!(job = %job.meta.key(), ?cause, "a job was stopped");
            match cause {
                StopCause::Cancel => job.enter_cancelled(),
                StopCause::Terminate(termination) => job.enter_terminated(termination.clone()),
            }
            ctx.txn().update_job(job).await;
            return Ok(());
        }
        let JobState::Running { claim } = &job.status.state else {
            // A pending job waits for a worker to claim it; a terminal one recorded its outcome.
            return Ok(());
        };
        let Some(lease_until) = claim.lease_until else {
            // A job whose Task declares no heartbeat is held until it settles or is stopped.
            debug!(job = %job.meta.key(), worker = %claim.worker, "a job is claimed without a lease");
            return Ok(());
        };
        let now = ctx.now();
        if now < lease_until {
            ctx.schedule_job_wakeup(job.meta.key(), lease_until);
            debug!(job = %job.meta.key(), worker = %claim.worker, lease_until, "a job is claimed");
            return Ok(());
        }
        info!(job = %job.meta.key(), worker = %claim.worker, lease_until, "the lease of a claimed job ran out");
        job.enter_pending();
        ctx.txn().update_job(job).await;
        Ok(())
    }
}

/// A worker's intent to take a Job, settled through the Job's key so claims and settlements serialize.
struct ClaimJob {
    key: ObjectKey,
    worker: String,
    reply: Reply<Job>,
}

#[async_trait]
impl Task for ClaimJob {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Accept the claim, or name why it cannot be: a live lease belongs to another worker, and a settled
    /// job has no work left to take.
    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        // An intent aimed at a job that is gone cannot be settled on a row that no longer exists: the
        // caller — a worker, or a step whose job is already removed — hears that it is absent.
        let Some(mut job) = ctx.txn().get_job(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        if job.meta.deletion_timestamp.is_some() {
            let error =
                ExecutionError::InvalidRequest(format!("the job {} is being deleted", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.stop.is_some() {
            let error = ExecutionError::InvalidRequest(format!("the job {} is stopping", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.attempt != job.status.attempt {
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} is resetting to attempt {}",
                self.key, job.spec.attempt
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let now = ctx.now();
        let claimable = match &job.status.state {
            JobState::Pending => true,
            // A lease that ran out is a release the look has not written yet; the claim may take it over
            // directly rather than waiting for the releasing look.
            JobState::Running { claim } => claim
                .lease_until
                .is_some_and(|lease_until| lease_until <= now),
            _ => false,
        };
        if !claimable {
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} cannot be claimed in state {:?}",
                job.meta.key(),
                job.status.state
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let lease_until = match job.spec.heartbeat_seconds {
            Some(seconds) => match positive_deadline(now, seconds) {
                Some(lease_until) => Some(lease_until),
                None => {
                    let error = ExecutionError::InvalidRequest(format!(
                        "the heartbeat of {} seconds is not a positive duration the clock can hold",
                        seconds
                    ));
                    let reply = self.reply.clone();
                    ctx.append_side_effect(move || reply.reject(error));
                    return Ok(());
                }
            },
            None => None,
        };
        info!(job = %job.meta.key(), worker = %self.worker, ?lease_until, "a job was claimed");
        job.enter_running(JobClaim {
            worker: self.worker.clone(),
            lease_until,
        });
        let job = ctx.txn().update_job(job).await;
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }
}

/// A claiming worker's intent to renew its hold on a Job, resetting the lease to the job's heartbeat window.
struct RenewJobClaim {
    key: ObjectKey,
    worker: String,
    reply: Reply<Job>,
}

#[async_trait]
impl Task for RenewJobClaim {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(mut job) = ctx.txn().get_job(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        if job.meta.deletion_timestamp.is_some() {
            let error =
                ExecutionError::InvalidRequest(format!("the job {} is being deleted", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.stop.is_some() {
            let error = ExecutionError::InvalidRequest(format!("the job {} is stopping", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.attempt != job.status.attempt {
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} is resetting to attempt {}",
                self.key, job.spec.attempt
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let Some(heartbeat_seconds) = job.spec.heartbeat_seconds else {
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} has no heartbeat to renew",
                self.key
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        let now = ctx.now();
        if let Err(error) = check_job_claimed_by_worker(&job, &self.worker, now) {
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        let Some(lease_until) = positive_deadline(now, heartbeat_seconds) else {
            let error = ExecutionError::InvalidRequest(format!(
                "the heartbeat of {heartbeat_seconds} seconds is not a positive duration the clock can hold"
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        if !job.renew_claim(Some(lease_until)) {
            // The claim check above guarantees a running job; refusing loudly if that ever stops holding
            // keeps a stale renewal from settling as accepted without a change.
            warn!(job = %job.meta.key(), worker = %self.worker, "a renewal reached a job that is not running");
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} is not claimed; it is {:?}",
                self.key, job.status.state
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        info!(job = %job.meta.key(), worker = %self.worker, lease_until, "a job claim was renewed");
        let job = ctx.txn().update_job(job).await;
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }
}

/// A claiming worker's intent to settle a Job as completed.
struct CompleteJob {
    key: ObjectKey,
    worker: String,
    output: Value,
    reply: Reply<Job>,
}

#[async_trait]
impl Task for CompleteJob {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(mut job) = ctx.txn().get_job(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        if job.meta.deletion_timestamp.is_some() {
            let error =
                ExecutionError::InvalidRequest(format!("the job {} is being deleted", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.stop.is_some() {
            let error = ExecutionError::InvalidRequest(format!("the job {} is stopping", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.attempt != job.status.attempt {
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} is resetting to attempt {}",
                self.key, job.spec.attempt
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if let Err(error) = check_job_claimed_by_worker(&job, &self.worker, ctx.now()) {
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        info!(job = %job.meta.key(), worker = %self.worker, "a job completed");
        job.enter_completed(self.output.clone());
        let job = ctx.txn().update_job(job).await;
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }
}

/// A claiming worker's intent to settle a Job as failed.
struct FailJob {
    key: ObjectKey,
    worker: String,
    error: String,
    cause: Option<String>,
    reply: Reply<Job>,
}

#[async_trait]
impl Task for FailJob {
    fn key(&self) -> &ObjectKey {
        &self.key
    }

    async fn reconcile(&self, ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
        let Some(mut job) = ctx.txn().get_job(&self.key).await? else {
            let error = ExecutionError::NotFound(self.key.to_string());
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        };
        if job.meta.deletion_timestamp.is_some() {
            let error =
                ExecutionError::InvalidRequest(format!("the job {} is being deleted", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.stop.is_some() {
            let error = ExecutionError::InvalidRequest(format!("the job {} is stopping", self.key));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if job.spec.attempt != job.status.attempt {
            let error = ExecutionError::InvalidRequest(format!(
                "the job {} is resetting to attempt {}",
                self.key, job.spec.attempt
            ));
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        if let Err(error) = check_job_claimed_by_worker(&job, &self.worker, ctx.now()) {
            let reply = self.reply.clone();
            ctx.append_side_effect(move || reply.reject(error));
            return Ok(());
        }
        info!(job = %job.meta.key(), worker = %self.worker, error = %self.error, "a job failed");
        job.enter_failed(self.error.clone(), self.cause.clone());
        let job = ctx.txn().update_job(job).await;
        let reply = self.reply.clone();
        ctx.append_side_effect(move || reply.accept(job));
        Ok(())
    }
}

/// Whether `worker` may settle `job` now. A settlement is fenced by the claim: the same worker, and reported
/// before the lease ends. A worker whose lease ran out cannot overwrite the outcome of the one that took the
/// work over.
fn check_job_claimed_by_worker(job: &Job, worker: &str, now: i64) -> Result<(), ExecutionError> {
    match &job.status.state {
        JobState::Running { claim } => {
            if claim.worker != worker {
                return Err(ExecutionError::InvalidRequest(format!(
                    "the job {} is claimed by {}, not by {worker}",
                    job.meta.key(),
                    claim.worker
                )));
            }
            if let Some(lease_until) = claim.lease_until
                && now >= lease_until
            {
                return Err(ExecutionError::InvalidRequest(format!(
                    "the lease held by {worker} on the job {} ended at {lease_until}",
                    job.meta.key(),
                )));
            }
            Ok(())
        }
        state => Err(ExecutionError::InvalidRequest(format!(
            "the job {} is not claimed; it is {state:?}",
            job.meta.key()
        ))),
    }
}

/// The instant `seconds` from `now`, if a positive duration fits the clock.
fn positive_deadline(now: i64, seconds: i64) -> Option<i64> {
    if seconds <= 0 {
        return None;
    }
    now.checked_add(seconds)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;
    use tokio::sync::{mpsc, watch};

    use super::*;

    use crate::testing::{FixedClock, TestSeams, handed_out, queue, stage, stage_with_effects};
    use spica_protocol::{
        ActivityKind, Batch, ExecutionKind, JobSpec, JobStatus, ObjectKind, ObjectMeta, ObjectName,
        ObjectRef, ObjectUid, Termination, TerminationCode,
    };

    fn job_row(state: JobState) -> Job {
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(1u128),
        );
        let activity = ObjectRef::<ActivityKind>::new(
            ObjectName::generated_sequence(execution.name().base(), 6),
            ObjectUid::from(6u128),
        );
        Job {
            meta: ObjectMeta::new(
                ObjectName::generated_sequence(execution.name().base(), 7),
                ObjectUid::from(7u128),
                100,
                activity,
            ),
            spec: JobSpec {
                resource: "arn:aws:states:::lambda:invoke".to_string(),
                arguments: json!({"order": "a"}),
                execution,
                stop: None,
                attempt: 1,
                heartbeat_seconds: Some(30),
            },
            status: JobStatus { attempt: 1, state },
        }
    }

    fn running(worker: &str, lease_until: i64) -> JobState {
        JobState::Running {
            claim: JobClaim {
                worker: worker.to_string(),
                lease_until: Some(lease_until),
            },
        }
    }

    fn running_without_lease(worker: &str) -> JobState {
        JobState::Running {
            claim: JobClaim {
                worker: worker.to_string(),
                lease_until: None,
            },
        }
    }

    fn reconciler(job: &Job) -> JobReconciler {
        JobReconciler {
            key: job.meta.key(),
        }
    }

    async fn seeded(job: Job, now: i64) -> (TestSeams, Arc<FixedClock>) {
        let mut deps = TestSeams::open();
        let storage = deps.storage();
        let mut txn = crate::testing::txn(&storage);
        txn.create_job(job);
        let batch = txn.into_batch();
        crate::testing::apply_events(&deps.storage(), batch.events()).await;
        let fixed = deps.use_fixed_clock(now);
        (deps, fixed)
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

    /// A claim writes the Running state and answers the worker with the row it wrote.
    #[tokio::test]
    async fn a_claim_moves_a_pending_job_to_running_and_answers_with_it() {
        let job = job_row(JobState::Pending);
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &ClaimJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        let (kind, claimed) = written(&batch);
        assert_eq!(*kind, ChangeKind::Modified);
        assert_eq!(claimed.status.state, running("workers-a", 130));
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
            &ClaimJob {
                key: job.meta.key(),
                worker: "workers-b".to_string(),
                reply,
            },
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
            &ClaimJob {
                key: job.meta.key(),
                worker: "workers-b".to_string(),
                reply,
            },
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

        let batch = stage(&reconciler(&job), &deps).await;

        let (_, released) = written(&batch);
        assert_eq!(released.status.state, JobState::Pending);
    }

    /// Without a heartbeat the claim has no lease: the job stays held until it settles or is stopped, and
    /// its look neither releases it nor arms a timer.
    #[tokio::test]
    async fn a_job_without_a_heartbeat_is_held_without_a_lease() {
        let mut pending = job_row(JobState::Pending);
        pending.spec.heartbeat_seconds = None;
        let (deps, _clock) = seeded(pending.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &ClaimJob {
                key: pending.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        let (_, claimed) = written(&batch);
        assert_eq!(claimed.status.state, running_without_lease("workers-a"));
        assert!(answer.await.expect("the answer arrived").is_ok());

        let (mut deps, _clock) = seeded(claimed.clone(), 10_000).await;
        let (sender, mut requests) = mpsc::unbounded_channel();
        deps.request_sender = Some(sender);
        let batch = stage(&reconciler(claimed), &deps).await;
        assert!(
            batch.events().is_empty(),
            "a claim without a lease is never released on its look"
        );
        assert!(
            requests.try_recv().is_err(),
            "a claim without a lease arms no wake-up"
        );
    }

    /// Renewing a live claim resets the lease to a full heartbeat window from now.
    #[tokio::test]
    async fn renewing_a_claim_resets_its_lease() {
        let job = job_row(running("workers-a", 110));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &RenewJobClaim {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        let (kind, renewed) = written(&batch);
        assert_eq!(*kind, ChangeKind::Modified);
        assert_eq!(renewed.status.state, running("workers-a", 130));
        assert_eq!(
            answer
                .await
                .expect("the answer arrived")
                .expect("the renewal is durable"),
            renewed.clone()
        );
    }

    /// Another worker cannot renew a claim it does not hold.
    #[tokio::test]
    async fn a_renewal_from_another_worker_is_refused() {
        let job = job_row(running("workers-a", 110));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &RenewJobClaim {
                key: job.meta.key(),
                worker: "workers-b".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty());
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the renewal is refused")
                .to_string()
                .contains("workers-a")
        );
    }

    /// A lease that already ended cannot be revived: the job is back in the pool, and a renewal must not
    /// make the earlier worker look like it still holds it.
    #[tokio::test]
    async fn a_renewal_after_the_lease_ended_is_refused() {
        let job = job_row(running("workers-a", 100));
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &RenewJobClaim {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty());
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the renewal is refused")
                .to_string()
                .contains("ended at")
        );
    }

    /// A job whose Task declares no heartbeat has no window to renew, so the renewal is refused.
    #[tokio::test]
    async fn a_renewal_on_a_job_without_a_heartbeat_is_refused() {
        let mut job = job_row(running_without_lease("workers-a"));
        job.spec.heartbeat_seconds = None;
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &RenewJobClaim {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty());
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the renewal is refused")
                .to_string()
                .contains("no heartbeat")
        );
    }

    /// A renewal follows the same fences as a settlement: a stopping job or one resetting to another
    /// attempt refuses it.
    #[tokio::test]
    async fn a_renewal_on_a_stopping_or_resetting_job_is_refused() {
        for (label, job) in [
            ("stopping", {
                let mut job = job_row(running("workers-a", 130));
                job.spec.stop = Some(StopCause::Cancel);
                job
            }),
            ("resetting", {
                let mut job = job_row(running("workers-a", 130));
                job.spec.attempt = 2;
                job
            }),
        ] {
            let (deps, _clock) = seeded(job.clone(), 100).await;
            let (reply, answer) = Reply::channel();

            let (batch, side_effects) = stage_with_effects(
                &RenewJobClaim {
                    key: job.meta.key(),
                    worker: "workers-a".to_string(),
                    reply,
                },
                &deps,
            )
            .await;
            side_effects.flush();

            assert!(batch.events().is_empty(), "{label} job writes no renewal");
            assert!(
                answer
                    .await
                    .expect("the answer arrived")
                    .expect_err("the renewal is refused")
                    .to_string()
                    .contains(label),
                "{label} job refuses renewal with its reason"
            );
        }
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

        let (batch, side_effects) = stage_with_effects(&reconciler(&job), &deps).await;
        assert!(
            batch.events().is_empty(),
            "a claimed job writes nothing on a look"
        );
        side_effects.flush();

        clock.set(130);
        let key = job.meta.key();
        let request = tokio::time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .expect("the timer wakes in time")
            .expect("the request channel stays open");
        assert!(
            matches!(request, Request::InternalWakeJob { job } if job == key),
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
            &CompleteJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                output: json!({"total": 3}),
                reply,
            },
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
            &FailJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                error: "States.TaskFailed".to_string(),
                cause: None,
                reply,
            },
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
            &CompleteJob {
                key: job.meta.key(),
                worker: "workers-b".to_string(),
                output: json!(null),
                reply,
            },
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

    /// A marked job removes itself in one entry, whether it settled before the mark or not: it owns nothing
    /// to wait for.
    #[tokio::test]
    async fn a_marked_job_removes_itself_in_one_entry() {
        for state in [
            JobState::Pending,
            JobState::Completed {
                output: json!(null),
            },
        ] {
            let mut job = job_row(state);
            job.meta.deletion_timestamp = Some(100);
            let (deps, _clock) = seeded(job.clone(), 100).await;

            let batch = stage(&reconciler(&job), &deps).await;

            let (kind, removed) = written(&batch);
            assert_eq!(*kind, ChangeKind::Deleted);
            assert_eq!(removed.meta.key(), job.meta.key());
        }
    }

    /// A marked job refuses claims rather than letting a worker pick up work that is leaving.
    #[tokio::test]
    async fn a_claim_on_a_marked_job_is_refused() {
        let mut job = job_row(JobState::Pending);
        job.meta.deletion_timestamp = Some(100);
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &ClaimJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty(), "a marked job writes no claim");
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the claim is refused")
                .to_string()
                .contains("being deleted")
        );
    }

    /// The dispatcher raises the Job's reconciler on any change to a job that was not removed; whether the
    /// job still has work — a worker to find, a lease to arm, itself to remove — is the reconciler's to
    /// read from the row.
    #[tokio::test]
    async fn a_change_raises_the_job_that_changed_unless_it_was_removed() {
        let dispatcher = JobTaskDispatcher;
        let mut marked = job_row(JobState::Completed {
            output: json!(null),
        });
        marked.meta.deletion_timestamp = Some(100);
        // Each case gets its own queue: a key never runs two tasks at once, so a second look would queue
        // behind the first instead of arriving.
        for job in [
            job_row(JobState::Pending),
            job_row(running("workers-a", 130)),
            job_row(JobState::Completed {
                output: json!(null),
            }),
            marked,
        ] {
            let (enqueuer, runnable_tasks, _seams) = queue();
            dispatcher.changed(
                &Event::modified(job.clone(), job.meta.updated_at),
                &enqueuer,
            );
            assert_eq!(handed_out(&runnable_tasks), Some(job.meta.key()));
        }

        let (enqueuer, runnable_tasks, _seams) = queue();
        dispatcher.changed(
            &Event {
                kind: ChangeKind::Deleted,
                object: Object::Job(job_row(JobState::Pending)),
                timestamp: 100,
            },
            &enqueuer,
        );
        assert_eq!(
            handed_out(&runnable_tasks),
            None,
            "a removed job cannot be looked at"
        );
    }

    /// A request aimed at a Job enters through its own key, and one aimed at another kind is left alone.
    #[tokio::test]
    async fn requests_reach_the_job_they_name_and_no_other() {
        let (claim_queue, claim_tasks, _claim_seams) = queue();
        let dispatcher = JobTaskDispatcher;
        let job = job_row(JobState::Pending);
        let key = job.meta.key();
        let (reply, _answer) = Reply::channel();

        assert!(dispatcher.requested(
            &Request::ClaimJob {
                job: key.clone(),
                worker: "workers-a".to_string(),
                reply,
            },
            &claim_queue,
        ));
        assert_eq!(handed_out(&claim_tasks), Some(key.clone()));

        let (renew_queue, renew_tasks, _renew_seams) = queue();
        let (reply, _answer) = Reply::channel();
        assert!(dispatcher.requested(
            &Request::RenewJobClaim {
                job: key.clone(),
                worker: "workers-a".to_string(),
                reply,
            },
            &renew_queue,
        ));
        assert_eq!(handed_out(&renew_tasks), Some(key.clone()));

        assert!(!dispatcher.requested(
            &Request::InternalWakeActivity {
                activity: ObjectKey::new(
                    ObjectKind::Activity,
                    ObjectName::new("run-1").expect("a fixture name"),
                ),
            },
            &renew_queue,
        ));
        assert_eq!(handed_out(&renew_tasks), None);
    }

    /// A stop recorded on a pending job's spec cancels it on the job's own look.
    #[tokio::test]
    async fn a_spec_stop_cancels_a_pending_job() {
        let mut job = job_row(JobState::Pending);
        job.spec.stop = Some(StopCause::Cancel);
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(&reconciler(&job), &deps).await;

        let (kind, stopped) = written(&batch);
        assert_eq!(*kind, ChangeKind::Modified);
        assert_eq!(stopped.status.state, JobState::Cancelled);
    }

    /// A terminate stop carried on the spec records the termination the step named.
    #[tokio::test]
    async fn a_spec_termination_terminates_a_claimed_job() {
        let termination = Termination {
            code: TerminationCode::Timeout,
            reason: "the task exceeded its deadline".to_string(),
        };
        let mut job = job_row(running("workers-a", 130));
        job.spec.stop = Some(StopCause::Terminate(termination.clone()));
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(&reconciler(&job), &deps).await;

        let (_, stopped) = written(&batch);
        assert_eq!(stopped.status.state, JobState::Terminated { termination });
    }

    /// A job that settled before its stop reached the reconciler keeps the outcome it recorded.
    #[tokio::test]
    async fn a_settled_job_keeps_its_outcome_despite_a_spec_stop() {
        let mut job = job_row(JobState::Completed {
            output: json!({"total": 3}),
        });
        job.spec.stop = Some(StopCause::Cancel);
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(&reconciler(&job), &deps).await;

        assert!(batch.events().is_empty(), "a settled job writes nothing");
    }

    /// A stopping job refuses claims so a worker cannot pick up work the step already asked to stop.
    #[tokio::test]
    async fn a_claim_on_a_stopping_job_is_refused() {
        let mut job = job_row(JobState::Pending);
        job.spec.stop = Some(StopCause::Cancel);
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &ClaimJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty(), "a stopping job writes no claim");
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the claim is refused")
                .to_string()
                .contains("stopping")
        );
    }

    /// A stopping job refuses settlement from its worker, leaving the stop to the job's reconciler.
    #[tokio::test]
    async fn a_settlement_on_a_stopping_job_is_refused() {
        let mut job = job_row(running("workers-a", 130));
        job.spec.stop = Some(StopCause::Cancel);
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &CompleteJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                output: json!(null),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(
            batch.events().is_empty(),
            "a stopping job writes no settlement"
        );
        assert!(
            answer
                .await
                .expect("the answer arrived")
                .expect_err("the settlement is refused")
                .to_string()
                .contains("stopping")
        );
    }

    /// The owning Task advanced `spec.attempt`: the job discards even a running claim and resets itself to
    /// the new attempt's Pending state in one entry.
    #[tokio::test]
    async fn a_job_resets_to_a_new_attempt_discarding_an_earlier_running_claim() {
        let mut job = job_row(running("workers-a", 130));
        job.spec.attempt = 2;
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let batch = stage(&reconciler(&job), &deps).await;

        let (kind, reset) = written(&batch);
        assert_eq!(kind, &ChangeKind::Modified);
        assert_eq!(
            reset.status,
            JobStatus {
                attempt: 2,
                state: JobState::Pending,
            }
        );
        assert_eq!(reset.spec.attempt, 2);
    }

    /// A claim aimed at a job whose status still belongs to the earlier attempt is refused.
    #[tokio::test]
    async fn a_claim_on_a_job_resetting_to_a_new_attempt_is_refused() {
        let mut job = job_row(JobState::Pending);
        job.spec.attempt = 2;
        let (deps, _clock) = seeded(job.clone(), 100).await;
        let (reply, answer) = Reply::channel();

        let (batch, side_effects) = stage_with_effects(
            &ClaimJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();

        assert!(batch.events().is_empty(), "a stale job writes no claim");
        let error = answer
            .await
            .expect("the answer arrived")
            .expect_err("the claim is refused");
        assert!(error.to_string().contains("resetting to attempt 2"));
    }

    /// A settlement aimed at a job whose status still belongs to the earlier attempt is refused for the same
    /// reason: its worker cannot overwrite the new attempt's status.
    #[tokio::test]
    async fn settlements_on_a_job_resetting_to_a_new_attempt_are_refused() {
        let mut job = job_row(running("workers-a", 130));
        job.spec.attempt = 2;
        let (deps, _clock) = seeded(job.clone(), 100).await;

        let (reply, answer) = Reply::channel();
        let (batch, side_effects) = stage_with_effects(
            &CompleteJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                output: json!(null),
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();
        assert!(
            batch.events().is_empty(),
            "a stale job writes no completion"
        );
        let error = answer
            .await
            .expect("the answer arrived")
            .expect_err("the completion is refused");
        assert!(error.to_string().contains("resetting to attempt 2"));

        let (reply, answer) = Reply::channel();
        let (batch, side_effects) = stage_with_effects(
            &FailJob {
                key: job.meta.key(),
                worker: "workers-a".to_string(),
                error: "States.TaskFailed".to_string(),
                cause: None,
                reply,
            },
            &deps,
        )
        .await;
        side_effects.flush();
        assert!(batch.events().is_empty(), "a stale job writes no failure");
        let error = answer
            .await
            .expect("the answer arrived")
            .expect_err("the failure is refused");
        assert!(error.to_string().contains("resetting to attempt 2"));
    }
}
