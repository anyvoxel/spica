use std::collections::HashSet;

use crate::runtime::Task;
use crate::runtime::queue::Queue;

/// Decides what may run at once. §5.3 requires that conflicting tasks never run concurrently, so a task
/// holds its object from dispatch until its commit has landed.
///
/// v1's conflict key is the target object's name, which is all a one-object task needs; a task touching
/// several objects will make the key the set of objects it touches.
#[derive(Default)]
pub(crate) struct Scheduler {
    running: HashSet<String>,
}

impl Scheduler {
    /// Take the oldest queued task whose object is free, and occupy that object. `None` means everything
    /// queued conflicts with something already running, so the caller has nothing to do but wait.
    pub(crate) fn dispatch(&mut self, queue: &mut Queue) -> Option<Box<dyn Task>> {
        let running = &self.running;
        let task = queue.pull(|task| !running.contains(task.name()))?;
        self.running.insert(task.name().to_string());
        Some(task)
    }

    /// Give the object back. A task keeps it across its append and its commit, the window §5.3 says the
    /// occupancy has to survive even while the scheduler is running other tasks.
    pub(crate) fn release(&mut self, name: &str) {
        self.running.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use crate::counter::{Counter, CounterReconciler};
    use crate::reconcile::Reconciler;
    use crate::runtime::Task;
    use crate::runtime::queue::Queue;
    use crate::types::Event;

    use super::Scheduler;

    /// A task for `name`, raised the way the chain raises it: through the reconciler that watches the
    /// object.
    fn change(name: &str) -> Box<dyn Task> {
        let event = Event::modified(Counter {
            name: name.to_string(),
            value: 1,
            max: 2,
        });
        CounterReconciler
            .changed(&event)
            .expect("a counter change is always of interest")
    }

    /// §5.3's exclusion rule: a task whose object is occupied must wait, even at the head of the queue
    /// while a later task could run.
    #[test]
    fn a_conflicting_task_waits_until_its_object_is_released() {
        let mut queue = Queue::default();
        let mut scheduler = Scheduler::default();
        queue.push(change("c"));

        assert_eq!(
            scheduler
                .dispatch(&mut queue)
                .map(|task| task.name().to_string()),
            Some("c".to_string())
        );

        queue.push(change("c"));
        queue.push(change("other"));
        assert_eq!(
            scheduler
                .dispatch(&mut queue)
                .map(|task| task.name().to_string()),
            Some("other".to_string()),
            "a task blocked on a running object must not hold up an unrelated one"
        );
        assert!(
            scheduler.dispatch(&mut queue).is_none(),
            "the remaining task conflicts with the object still running"
        );

        scheduler.release("c");
        assert_eq!(
            scheduler
                .dispatch(&mut queue)
                .map(|task| task.name().to_string()),
            Some("c".to_string()),
            "releasing the object makes its task dispatchable again"
        );
    }
}
