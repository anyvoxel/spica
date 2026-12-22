use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use async_channel::{Receiver, Sender};

use spica_logstream::LogStream;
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
    /// Tasks waiting to run, in arrival order. Arrival order is what makes progress reproducible: the same
    /// log and the same requests always produce the same sequence.
    pending: VecDeque<Box<dyn Task>>,
    /// The objects tasks hold right now.
    running: HashSet<ObjectKey>,
    /// What an appended entry still owes: the object its writer holds until that entry has been applied.
    /// Keyed by position rather than by object, because what has to come back is the object the task held —
    /// not necessarily the one the events it wrote name.
    owed: HashMap<u64, ObjectKey>,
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
        self.lock().pending.push_back(task);
        self.assign();
    }

    /// An entry is durable at `position`, written by a task holding `key`: the object stays occupied until
    /// that entry has been applied.
    ///
    /// Nothing is handed out here: the writer still holds its object, so this made nothing runnable.
    // TODO: registration and [`applied`](Self::applied) run on different tasks with no ordering between
    // them, so on a multi-threaded runtime `applied` can land first and this insert then occupies the
    // object for good. Track the highest applied position and let this release at once when it is already
    // past `position`.
    pub(crate) fn appended(&self, position: u64, key: &ObjectKey) {
        self.lock().owed.insert(position, key.clone());
    }

    /// The entry at `position` is visible in the projection, so the task that wrote it is done with the
    /// object it held — which may be what another task was waiting for.
    pub(crate) fn applied(self: &Arc<Self>, position: u64) {
        if self.lock().applied(position) {
            self.assign();
        }
    }

    /// Give an object back with no entry to wait for: the task wrote nothing, or failed.
    pub(crate) fn release(self: &Arc<Self>, key: &ObjectKey) {
        if self.lock().release(key) {
            self.assign();
        }
    }

    /// Bind every task that can run now into a runnable task and hand it to the pool.
    ///
    /// Occupying an object and handing its task out are one step, and it happens while nothing else can
    /// dispatch: that is what keeps a second task for the same object from getting out before the first
    /// one's commit has landed.
    fn assign(self: &Arc<Self>) {
        loop {
            let Some(task) = self.lock().dispatch() else {
                return;
            };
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
    /// Take the oldest task whose object is free, occupying that object. `None` means everything queued
    /// conflicts with something already running.
    fn dispatch(&mut self) -> Option<Box<dyn Task>> {
        // A refused task keeps its place, so nothing overtakes it past a conflict still being resolved.
        let free = self
            .pending
            .iter()
            .position(|task| !self.running.contains(task.key()))?;
        let task = self
            .pending
            .remove(free)
            .expect("the index came from this queue");
        self.running.insert(task.key().clone());
        Some(task)
    }

    /// Give an object back. `false` means it was not occupied, so nothing became runnable.
    fn release(&mut self, key: &ObjectKey) -> bool {
        self.running.remove(key)
    }

    /// Give back the object the entry at `position` owes. `false` means it owed nothing, so nothing became
    /// runnable.
    fn applied(&mut self, position: u64) -> bool {
        match self.owed.remove(&position) {
            Some(key) => self.running.remove(&key),
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use async_channel::Receiver;

    use crate::testing::{NoopTask, TestSeams, flow_key};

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

    /// What the scheduler handed out, by the object its runnable task runs for.
    fn handed_out(runnable_tasks: &Receiver<RunnableTask>) -> Option<ObjectKey> {
        runnable_tasks
            .try_recv()
            .ok()
            .map(|runnable| runnable.key().clone())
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

        scheduler.appended(1, &flow_key("c"));
        scheduler.push(change("c"));
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "an entry that is durable but not yet visible still holds the object"
        );

        scheduler.applied(1);
        assert_eq!(handed_out(&runnable_tasks), Some(flow_key("c")));
    }

    /// An entry nothing owes frees nothing: a position that was never appended for must not hand back an
    /// object another task is still holding.
    #[test]
    fn an_entry_nothing_owes_gives_no_object_back() {
        let (scheduler, runnable_tasks, _seams) = scheduler();
        scheduler.push(change("c"));
        assert!(handed_out(&runnable_tasks).is_some());

        scheduler.applied(7);

        scheduler.push(change("c"));
        assert!(
            handed_out(&runnable_tasks).is_none(),
            "the occupant keeps the object"
        );
    }
}
