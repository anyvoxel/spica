use std::panic::{AssertUnwindSafe, catch_unwind};

use tracing::error;

/// One action to run once a reconcile's outcome is settled: after the entry its batch becomes is durable,
/// or right away when it staged nothing. A side effect never enters the log, so replaying the log does not
/// run it again — rebuilding the projection must not repeat a notification or any other outside work.
pub(crate) type SideEffect = Box<dyn FnOnce() + Send>;

/// The side effects one reconcile left behind, in the order it registered them, for the job that carried it
/// to run once it is settled.
#[derive(Default)]
pub(crate) struct SideEffects(Vec<SideEffect>);

impl SideEffects {
    pub(crate) fn append(&mut self, effect: SideEffect) {
        self.0.push(effect);
    }

    /// Run every effect, in order. Best-effort, as Zeebe's post-commit tasks are: one effect that panics is
    /// logged and the rest still run. A caller's answer must not cost another caller theirs, and a panic
    /// escaping here would take the executor down with it.
    pub(crate) fn flush(self) {
        for effect in self.0 {
            if let Err(panic) = catch_unwind(AssertUnwindSafe(effect)) {
                let reason = panic
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("unknown panic");
                error!(reason, "a side effect failed");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    /// Actions that must wait for a reconcile come out in the order the reconcile decided them.
    #[test]
    fn effects_run_in_the_order_they_were_registered() {
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut effects = SideEffects::default();
        for step in 1..=3 {
            let ran = Arc::clone(&ran);
            effects.append(Box::new(move || {
                ran.lock().expect("the lock is never poisoned").push(step)
            }));
        }

        effects.flush();

        assert_eq!(*ran.lock().expect("the lock is never poisoned"), [1, 2, 3]);
    }

    /// One effect that fails stays with itself: the ones after it still run.
    #[test]
    fn a_panicking_effect_does_not_stop_the_others() {
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut effects = SideEffects::default();
        let first = Arc::clone(&ran);
        effects.append(Box::new(move || {
            first.lock().expect("the lock is never poisoned").push(1);
            panic!("this effect cannot finish");
        }));
        let second = Arc::clone(&ran);
        effects.append(Box::new(move || {
            second.lock().expect("the lock is never poisoned").push(2)
        }));

        effects.flush();

        assert_eq!(
            *ran.lock().expect("the lock is never poisoned"),
            [1, 2],
            "the failure stopped nothing after it"
        );
    }
}
