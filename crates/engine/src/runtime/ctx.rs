use std::sync::Arc;

use serde_json::Value;
use spica_protocol::{Activity, Batch, Continuation, Ending, ExecutionError, ObjectKey, ObjectUid};
use spica_timer::Timer;
use tokio::sync::mpsc;
use tracing::info;

use crate::evaluator::Evaluator;
use crate::request::Request;
use crate::runtime::SideEffects;
use crate::runtime::committer::ActiveTransaction;
use crate::runtime::deps::{Clock, Deps, NameSequenceGenerator, UidGenerator};
use crate::runtime::txn::Txn;

/// One reconcile's session: the transaction it stages into, plus the inputs it cannot derive from the
/// projection.
///
/// A staged write is invisible to everything else — it reaches the projection only once the batch it
/// belongs to has been appended and folded back out of the log — but the reconcile that made it reads it
/// back through [`txn`](ReconcileCtx::txn). That is what lets a task decide a step, write it, and keep
/// deciding on top of what it wrote, without the engine having to write anything twice.
///
/// The transaction is handed out rather than mirrored: a new staged operation is a method on [`Txn`], not
/// another forwarding method here. The executor takes the batch out at the end, so the projection is
/// written by folding the entry back out of the log, never by the code that decided the change.
pub struct ReconcileCtx<'a> {
    txn: Txn<'a>,
    evaluator: Evaluator,
    clock: Arc<dyn Clock>,
    uids: Arc<dyn UidGenerator>,
    sequences: Arc<dyn NameSequenceGenerator>,
    timer: Arc<Timer>,
    request_sender: Option<mpsc::UnboundedSender<Request>>,
    side_effects: SideEffects,
}

impl<'a> ReconcileCtx<'a> {
    pub(crate) fn new(deps: &'a Deps) -> Result<Self, ExecutionError> {
        Ok(Self {
            txn: Txn::new_tracked(
                deps.storage.as_ref(),
                Arc::clone(&deps.committer),
                Arc::clone(&deps.clock),
            )?,
            evaluator: Evaluator,
            clock: Arc::clone(&deps.clock),
            uids: Arc::clone(&deps.uids),
            sequences: Arc::clone(&deps.sequences),
            timer: Arc::clone(&deps.timer),
            request_sender: deps.request_sender.clone(),
            side_effects: SideEffects::default(),
        })
    }

    /// The transaction this reconcile stages into and reads back from: what is committed, with this
    /// reconcile's own writes applied, so a step can be decided and built on in one pass.
    pub fn txn(&mut self) -> &mut Txn<'a> {
        &mut self.txn
    }

    /// Evaluate the data fields of the step being reconciled.
    pub(crate) fn evaluator(&self) -> &Evaluator {
        &self.evaluator
    }

    /// Unix seconds at the moment the reconcile reads it: what a task stamps a change with.
    pub fn now(&self) -> i64 {
        self.clock.now()
    }

    /// Mint the uid for an object this reconcile creates: what tells one incarnation from the next.
    pub fn next_uid(&self) -> ObjectUid {
        self.uids.next_uid()
    }

    /// Mint the sequence suffix for an engine-derived object name.
    pub fn next_sequence(&self) -> u64 {
        self.sequences.next_sequence()
    }

    /// Append an action to run once this reconcile's outcome is settled.
    ///
    /// The task cannot know whether its write survives — the job that appends does — so anything that must
    /// wait for that answer rides with the session: the job runs these after the entry is durable, or right
    /// away when the reconcile staged nothing, and drops them when the reconcile failed.
    pub fn append_side_effect(&mut self, effect: impl FnOnce() + Send + 'static) {
        self.side_effects.append(Box::new(effect));
    }

    /// Ask the runtime timer to wake this Execution again once `until` has passed: re-registering on every
    /// look re-arms it after a restart, since the run's creation time and timeout are the durable record.
    pub(crate) fn schedule_execution_wakeup(&mut self, execution: ObjectKey, until: i64) {
        let timer = Arc::clone(&self.timer);
        let Some(request_sender) = self.request_sender.clone() else {
            return;
        };
        self.append_side_effect(move || {
            timer.schedule_at(until, move || {
                let _ = request_sender.send(Request::InternalWakeExecution { execution });
            });
        });
    }

    /// Ask the runtime timer to wake this Activity again once `until` has passed. Registration waits for
    /// the reconcile's outcome, so a failed or uncommitted step never schedules a wake-up.
    pub(crate) fn schedule_activity_wakeup(&mut self, activity: ObjectKey, until: i64) {
        let timer = Arc::clone(&self.timer);
        let Some(request_sender) = self.request_sender.clone() else {
            return;
        };
        self.append_side_effect(move || {
            timer.schedule_at(until, move || {
                let _ = request_sender.send(Request::InternalWakeActivity { activity });
            });
        });
    }

    /// Ask the runtime timer to wake this Job again once `until` has passed: the lease's end is when the job
    /// becomes claimable again, and re-registering on every look re-arms it after a restart.
    pub(crate) fn schedule_job_wakeup(&mut self, job: ObjectKey, until: i64) {
        let timer = Arc::clone(&self.timer);
        let Some(request_sender) = self.request_sender.clone() else {
            return;
        };
        self.append_side_effect(move || {
            timer.schedule_at(until, move || {
                let _ = request_sender.send(Request::InternalWakeJob { job });
            });
        });
    }

    /// The actions waiting on this reconcile, for the job to settle along with the batch.
    pub(crate) fn take_side_effects(&mut self) -> SideEffects {
        std::mem::take(&mut self.side_effects)
    }

    /// Record that the step ended as a failure: a `Fail` state, or an expression the step could not evaluate.
    ///
    /// The step itself completed — it ran and produced an ending — so what settles the run is the ending, not
    /// the step's state.
    pub(crate) async fn complete_activity_as_failure(
        &mut self,
        mut activity: Activity,
        error: Option<String>,
        cause: Option<String>,
    ) -> Result<(), ExecutionError> {
        info!(activity = %activity.meta.key(), "an activity ended as a failure");
        activity.enter_completed(
            Value::Null,
            Continuation::End(Ending::Fail { error, cause }),
            None,
        );
        self.txn().update_activity(activity).await;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn into_batch(self) -> Batch {
        self.txn.into_batch()
    }

    pub(crate) fn finish(self) -> (Batch, Option<ActiveTransaction>) {
        self.txn.finish()
    }
}
