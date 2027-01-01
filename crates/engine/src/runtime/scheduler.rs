use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use async_channel::{Receiver, Sender};

use spica_logstream::{LogStream, Lsn};
use spica_protocol::ObjectKey;

use crate::runtime::Task;
use crate::runtime::deps::Deps;
use crate::runtime::runnable_task::{self, RunnableTask};

/// The scheduling side of the chain: what is waiting, what is occupied, what an appended entry still owes,
/// and the queue of work that may run right now.
///
/// One instance is shared by every loop — request intake, the executors, the applier — which is what lets an
/// object stay occupied from the moment an executor takes it until the entry it wrote comes back out of the
/// log. §5.3 asks for both halves of that: conflicting tasks never run concurrently (supplementary
/// constraint 2), and while a task waits for its commit the executor is given up but the object is not
/// (supplementary constraint 3).
///
/// The state sits behind one lock because dispatch reads the waiting tasks and the occupied objects
/// together. No guard is ever held across an await: a lock covers one look at the state. Deciding that a
/// task may run and handing it to the pool are the same act, so nothing has to ask this type for work.
///
/// # Responsibilities
///
/// - **Exclusion** — a task runs only when the lock it needs conflicts with nothing held. What a conflict
///   spans (an exact object today; ranges or levels later) is this type's to define.
/// - **Suspension, never dropping** — an unrunnable task waits for a lock, or after a retryable failure
///   waits to retry; any other failure ends it. A retry-waiting task holds no lock, or nothing could
///   change the object beneath it.
/// - **Waking** — a released lock, a due time, or a change to the object, which cuts a retry wait short
///   because the next attempt may now succeed.
/// - **Occupancy** — an object is held from the lock grant until the entry its task wrote becomes visible:
///   durable is not yet visible.
/// - **Reproducibility** — the same log and the same requests dispatch in the same order.
///
/// # Boundaries
///
/// Mechanism only, so no ASL semantics live here: ASL-level delay (Wait, retry intervals) is driven by a
/// separate component, and this retry wait is engine mechanics that emits no event. The applier writes the
/// projection, the log is the source of truth, and executors run tasks without understanding their types.
pub(crate) struct Scheduler<L: LogStream + ?Sized + 'static = dyn LogStream> {
    state: Mutex<State>,
    /// Runnable tasks that may run now, taken from the other end by the pool.
    runnable: Sender<RunnableTask>,
    deps: Deps,
    logstream: Arc<L>,
}

/// What the scheduler is tracking, all of it under one lock.
#[derive(Default)]
struct State {
    /// Tasks waiting on each object, in arrival order. Arrival order is what makes progress
    /// reproducible: the same log and the same requests always produce the same sequence.
    waiting: HashMap<ObjectKey, VecDeque<WaitingTask>>,
    /// The oldest waiting task of every object that is not occupied, keyed by its arrival sequence.
    /// This is what makes dispatch pick the oldest candidate without touching the other queues.
    ready: BTreeMap<u64, ObjectKey>,
    next_sequence: u64,
    /// The objects tasks hold right now.
    running: HashSet<ObjectKey>,
    /// What an appended batch still owes: the object its writer holds until the batch's last LSN has
    /// been applied. Keyed by that last LSN because the applier commits a batch as one unit.
    owed: HashMap<Lsn, ObjectKey>,
    /// The highest batch-ending LSN the applier has applied. The applier can wake on the log's tail
    /// notification and apply a batch before its writer registers what it owes.
    applied_through: Lsn,
}

struct WaitingTask {
    sequence: u64,
    task: Box<dyn Task>,
}

impl<L: LogStream + ?Sized + 'static> Scheduler<L> {
    /// A scheduler and the queue its runnable tasks land in. Both come out of here because how work is handed out is
    /// this type's business: the pool gets the queue, and whoever built the scheduler keeps nothing of it.
    pub(crate) fn new(deps: Deps, logstream: Arc<L>) -> (Arc<Self>, Receiver<RunnableTask>) {
        let (runnable, runnable_tasks) = async_channel::unbounded();
        let scheduler = Arc::new(Self {
            state: Mutex::new(State::default()),
            runnable,
            deps,
            logstream,
        });
        (scheduler, runnable_tasks)
    }

    /// Put a task in the queue. Nothing is occupied yet: whether it can run is what [`assign`](Self::assign)
    /// decides.
    pub(crate) fn push(self: &Arc<Self>, task: Box<dyn Task>) {
        let runnable = {
            let mut state = self.lock();
            state.enqueue(task);
            state.drain_ready()
        };
        self.assign(runnable);
    }

    /// A batch whose last record is durable at `last_lsn`, written by a task holding `key`: the object
    /// stays occupied until the whole batch has been applied.
    ///
    /// If the applier already applied it, release the object at once; otherwise the late registration
    /// would stay in `owed` forever with no future `applied` to remove it.
    pub(crate) fn appended(self: &Arc<Self>, last_lsn: Lsn, key: &ObjectKey) {
        let runnable = {
            let mut state = self.lock();
            if last_lsn <= state.applied_through {
                state.release(key);
            } else {
                state.owed.insert(last_lsn, key.clone());
            }
            state.drain_ready()
        };
        self.assign(runnable);
    }

    /// The batch ending at `last_lsn` is visible in the projection, so the task that wrote it is done
    /// with the object it held — which may be what another task was waiting for.
    pub(crate) fn applied(self: &Arc<Self>, last_lsn: Lsn) {
        let runnable = {
            let mut state = self.lock();
            state.applied(last_lsn);
            state.drain_ready()
        };
        self.assign(runnable);
    }

    /// Give an object back with no entry to wait for: the task wrote nothing, or failed.
    pub(crate) fn release(self: &Arc<Self>, key: &ObjectKey) {
        let runnable = {
            let mut state = self.lock();
            state.release(key);
            state.drain_ready()
        };
        self.assign(runnable);
    }

    /// Bind every task that can run now into a runnable task and hand it to the pool.
    ///
    /// Occupying an object and handing its task out are one step, and it happens while nothing else can
    /// dispatch: that is what keeps a second task for the same object from getting out before the first
    /// one's commit has landed.
    fn assign(self: &Arc<Self>, tasks: Vec<Box<dyn Task>>) {
        for task in tasks {
            let runnable_task = runnable_task::bind(&self.deps, &self.logstream, self, task);
            // An unbounded queue only refuses a runnable task by being closed, and that means the runtime is on
            // its way down: what never ran is on the log for the next startup to replay.
            if self.runnable.try_send(runnable_task).is_err() {
                return;
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the scheduler lock is never poisoned")
    }
}

impl State {
    fn enqueue(&mut self, task: Box<dyn Task>) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        let key = task.key().clone();
        let queue = self.waiting.entry(key.clone()).or_default();
        let becomes_head = queue.is_empty();
        queue.push_back(WaitingTask { sequence, task });
        if becomes_head && !self.running.contains(&key) {
            self.ready.insert(sequence, key);
        }
    }

    fn drain_ready(&mut self) -> Vec<Box<dyn Task>> {
        std::iter::from_fn(|| self.dispatch()).collect()
    }

    /// Take the oldest task whose object is free, occupying that object. `None` means everything queued
    /// conflicts with something already running.
    fn dispatch(&mut self) -> Option<Box<dyn Task>> {
        let (sequence, key) = self.ready.pop_first()?;
        let queue = self
            .waiting
            .get_mut(&key)
            .expect("a ready entry always has a waiting queue");
        let waiting = queue
            .pop_front()
            .expect("a ready entry always names a waiting task");
        debug_assert_eq!(waiting.sequence, sequence);
        if queue.is_empty() {
            self.waiting.remove(&key);
        }
        self.running.insert(key);
        Some(waiting.task)
    }

    /// Give an object back. `false` means it was not occupied, so nothing became runnable.
    fn release(&mut self, key: &ObjectKey) -> bool {
        if !self.running.remove(key) {
            return false;
        }
        self.wake(key);
        true
    }

    /// Make the oldest task still waiting on a now-free object a dispatch candidate.
    fn wake(&mut self, key: &ObjectKey) {
        if let Some(sequence) = self.waiting.get(key).and_then(|queue| queue.front()) {
            let sequence = sequence.sequence;
            self.ready.insert(sequence, key.clone());
        }
    }

    /// Give back the object the batch ending at `last_lsn` owes. `false` means it owed nothing, so
    /// nothing became runnable.
    fn applied(&mut self, last_lsn: Lsn) -> bool {
        self.applied_through = self.applied_through.max(last_lsn);
        match self.owed.remove(&last_lsn) {
            Some(key) => self.release(&key),
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use async_channel::Receiver;
    use async_trait::async_trait;

    use crate::error::ExecutionError;
    use crate::runtime::ReconcileCtx;
    use crate::testing::{NoopTask, TestSeams, flow_key, handed_out};

    use super::*;

    /// A task for the Flow named `name`, the shape any change to one raises.
    fn change(name: &str) -> Box<dyn Task> {
        Box::new(NoopTask::new(flow_key(name)))
    }

    /// A scheduler over seams the test never reaches through, and the queue it hands runnable tasks to.
    fn scheduler() -> (Arc<Scheduler>, Receiver<RunnableTask>, TestSeams) {
        let seams = TestSeams::open();
        let (scheduler, runnable_tasks) = Scheduler::new(seams.deps(), seams.logstream());
        (scheduler, runnable_tasks, seams)
    }

    /// §5.3's exclusion rule: a task whose object is occupied must wait, even at the head of the queue
    /// while a later task could run.
    #[test]
    fn a_conflicting_task_waits_until_its_object_is_released() {
        let (scheduler, runnable_tasks, _seams) = scheduler();
        scheduler.push(change("c"));

        assert_eq!(handed_out(&runnable_tasks), Some(flow_key("c")));

        scheduler.push(change("c"));
        scheduler.push(change("other"));
        assert_eq!(
            handed_out(&runnable_tasks),
            Some(flow_key("other")),
            "a task blocked on a running object must not hold up an unrelated one"
        );
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "the remaining task conflicts with the object still running"
        );

        scheduler.release(&flow_key("c"));
        assert_eq!(
            handed_out(&runnable_tasks),
            Some(flow_key("c")),
            "releasing the object makes its task dispatchable again"
        );
    }

    /// §5.3 supplementary constraint 3: the executor is given up while the commit is on its way, the object
    /// is not — so what a task wrote keeps it occupied until the applier has applied that entry.
    #[test]
    fn a_task_holds_its_object_until_the_entry_it_wrote_is_applied() {
        let (scheduler, runnable_tasks, _seams) = scheduler();
        scheduler.push(change("c"));
        assert_eq!(handed_out(&runnable_tasks), Some(flow_key("c")));

        scheduler.appended(Lsn::new(1), &flow_key("c"));
        scheduler.push(change("c"));
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "an entry that is durable but not yet visible still holds the object"
        );

        scheduler.applied(Lsn::new(1));
        assert_eq!(handed_out(&runnable_tasks), Some(flow_key("c")));
    }

    /// The applier can wake on the log's tail notification and apply the batch before its writer
    /// registers what it owes; the late registration must release the object so a waiting task can run.
    #[test]
    fn a_late_registration_after_apply_releases_the_object() {
        let (scheduler, runnable_tasks, _seams) = scheduler();
        scheduler.push(change("c"));
        assert_eq!(handed_out(&runnable_tasks), Some(flow_key("c")));

        scheduler.push(change("c"));
        assert!(handed_out(&runnable_tasks).is_none());

        scheduler.applied(Lsn::new(2));
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "the first task still owns the object until its writer registers the append"
        );

        scheduler.appended(Lsn::new(1), &flow_key("c"));
        assert_eq!(
            handed_out(&runnable_tasks),
            Some(flow_key("c")),
            "the late registration sees the batch was already applied and releases the object"
        );
    }

    /// An entry nothing owes frees nothing: a position that was never appended for must not hand back an
    /// object another task is still holding.
    #[test]
    fn an_entry_nothing_owes_gives_no_object_back() {
        let (scheduler, runnable_tasks, _seams) = scheduler();
        scheduler.push(change("c"));
        assert!(handed_out(&runnable_tasks).is_some());

        scheduler.applied(Lsn::new(7));

        scheduler.push(change("c"));
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "the occupant keeps the object"
        );
    }

    /// A task that records when it is dropped, so tests can tell tasks for the same object apart.
    struct DroppedInOrder {
        key: ObjectKey,
        id: u32,
        dropped: Arc<Mutex<Vec<u32>>>,
    }

    impl DroppedInOrder {
        fn new(key: ObjectKey, id: u32, dropped: &Arc<Mutex<Vec<u32>>>) -> Self {
            Self {
                key,
                id,
                dropped: Arc::clone(dropped),
            }
        }
    }

    impl Drop for DroppedInOrder {
        fn drop(&mut self) {
            self.dropped
                .lock()
                .expect("the recorder lock is never poisoned")
                .push(self.id);
        }
    }

    #[async_trait]
    impl Task for DroppedInOrder {
        fn key(&self) -> &ObjectKey {
            &self.key
        }

        async fn reconcile(&self, _ctx: &mut ReconcileCtx<'_>) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    /// Tasks targeting the same object keep their arrival order once the object is released.
    #[test]
    fn tasks_for_one_object_wait_in_arrival_order() {
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let key = flow_key("c");
        let mut state = State::default();
        state.enqueue(Box::new(DroppedInOrder::new(key.clone(), 1, &dropped)));
        drop(state.dispatch().expect("the object is free"));

        state.enqueue(Box::new(DroppedInOrder::new(key.clone(), 2, &dropped)));
        state.enqueue(Box::new(DroppedInOrder::new(key.clone(), 3, &dropped)));
        assert!(
            state.dispatch().is_none(),
            "waiting tasks must not run while the object is occupied"
        );

        assert!(state.release(&key));
        drop(
            state
                .dispatch()
                .expect("releasing wakes the oldest waiting task"),
        );
        assert!(
            state.dispatch().is_none(),
            "dispatching the first task occupies the object again"
        );

        assert!(state.release(&key));
        drop(
            state
                .dispatch()
                .expect("releasing wakes the next waiting task"),
        );
        assert_eq!(
            *dropped.lock().expect("the recorder lock is never poisoned"),
            [1, 2, 3]
        );
    }

    /// Releasing several objects before dispatch resumes picks the older waiting task across all of them.
    #[test]
    fn the_oldest_waiting_task_dispatches_across_objects() {
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let c = flow_key("c");
        let other = flow_key("other");
        let mut state = State::default();

        state.enqueue(Box::new(DroppedInOrder::new(c.clone(), 1, &dropped)));
        drop(state.dispatch().expect("c is free"));
        state.enqueue(Box::new(DroppedInOrder::new(c.clone(), 2, &dropped)));
        state.enqueue(Box::new(DroppedInOrder::new(c.clone(), 3, &dropped)));
        state.enqueue(Box::new(DroppedInOrder::new(other.clone(), 4, &dropped)));
        state.enqueue(Box::new(DroppedInOrder::new(other.clone(), 5, &dropped)));
        drop(state.dispatch().expect("other is free"));
        assert!(
            state.dispatch().is_none(),
            "both objects are occupied by their first tasks"
        );

        assert!(state.release(&other));
        assert!(state.release(&c));
        drop(state.dispatch().expect("the oldest free task is next"));
        drop(
            state
                .dispatch()
                .expect("the other released object has a waiting task"),
        );
        assert_eq!(
            *dropped.lock().expect("the recorder lock is never poisoned"),
            [1, 4, 2, 5],
            "the oldest free task wins, and the second task of an object waits for it again"
        );
    }
}
