use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::object::{ObjectKey, ObjectKind, ObjectMeta, ObjectName};

/// One state activated by an Execution (§5.2): the unit a run makes progress through.
///
/// The row carries `input` and `output` because those are the state's data boundary: the Execution hands
/// its input in at activation, and what the state produced is what the Execution reads back out. `spec` is
/// what activation decided, `status` is what running the state recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activity {
    pub meta: ObjectMeta,
    pub spec: ActivitySpec,
    pub status: ActivityStatus,
}

/// What activating the state decided: which state of the pinned version runs, with what data, and whether
/// the run has asked it to stop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivitySpec {
    /// The state this Activity runs. It is a state-machine state name, not a label, so it may contain any
    /// character.
    pub state: String,
    /// The input snapshot it was started with, taken from its Execution.
    pub input: Value,
    /// The variables in scope when it was activated, taken from its Execution. Together with `input` this
    /// is everything the state's expressions can read, fixed at entry.
    #[serde(default)]
    pub variables: Map<String, Value>,
    /// The owning Execution asked this Activity to stop. The Activity's own reconcile takes it to its end.
    pub cancel: bool,
}

/// Where the engine has taken the Activity: its phase, and the result it reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityStatus {
    pub phase: ActivityPhase,
    pub output: Option<Value>,
    /// The state the run should activate after this one; `None` when this state ended the run.
    ///
    /// The transition is recorded on the child because the child is what read the definition: the run
    /// follows the row rather than parsing the machine a second time to learn where it goes next.
    #[serde(default)]
    pub next: Option<String>,
    /// The variables the state assigned, for the Execution to merge into the run's scope; `None` when the
    /// state assigned none.
    #[serde(default)]
    pub assigned: Option<Map<String, Value>>,
    /// Why it failed; only a `Failed` Activity carries one.
    pub reason: Option<String>,
}

/// Where an Activity stands. `Running` reaches one terminal phase once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityPhase {
    Running,
    /// The Activity accepted the stop it was asked for and is stopping: whatever the step has in flight is
    /// being ended, and the Activity records `Cancelled` once nothing is.
    Cancelling,
    Completed,
    Failed,
    Cancelled,
}

impl Activity {
    /// The address of the Activity running `state` for `execution`: `{execution}.{state}`.
    ///
    /// Unambiguous because an Execution name is a DNS-1123 label and therefore has no dot, so everything
    /// after the first one is the state — and the state is never split back out, since callers ask by the
    /// name they already hold.
    pub fn key(execution: &ObjectName, state: &str) -> ObjectKey {
        ObjectKey::new(
            ObjectKind::Activity,
            ObjectName::derived(format!("{execution}.{state}")),
        )
    }

    /// Accept the stop the owning Execution asked for, with work still in flight to end.
    pub fn enter_cancelling(&mut self, now: i64) {
        self.enter(ActivityPhase::Cancelling, now);
    }

    /// Record that nothing is left in flight: the stop is complete.
    pub fn enter_cancelled(&mut self, now: i64) {
        self.enter(ActivityPhase::Cancelled, now);
    }

    /// Record that the state produced `output`, assigned `assigned`, and, unless it ended the run, the
    /// state that runs next.
    pub fn enter_completed(
        &mut self,
        output: Value,
        next: Option<String>,
        assigned: Option<Map<String, Value>>,
        now: i64,
    ) {
        let status = self.enter(ActivityPhase::Completed, now);
        status.output = Some(output);
        status.next = next;
        status.assigned = assigned;
    }

    /// Record that the state could not run, with the reason the run reports.
    pub fn enter_failed(&mut self, reason: String, now: i64) {
        self.enter(ActivityPhase::Failed, now).reason = Some(reason);
    }

    /// The one place a phase moves: generation and updated_at travel with the status, so no reader is left
    /// seeing a changed phase on a revision that did not move. The caller fills in the data its phase
    /// carries.
    fn enter(&mut self, phase: ActivityPhase, now: i64) -> &mut ActivityStatus {
        self.status = ActivityStatus {
            phase,
            output: None,
            next: None,
            assigned: None,
            reason: None,
        };
        self.meta.generation += 1;
        self.meta.updated_at = now;
        &mut self.status
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, json};

    use super::*;
    use crate::object::ObjectUid;

    fn running_activity() -> Activity {
        Activity {
            meta: ObjectMeta::new(
                Activity::key(
                    &ObjectName::new("run-1").expect("the fixture name is valid"),
                    "Init",
                ),
                ObjectUid::new("uid-1"),
                100,
            ),
            spec: ActivitySpec {
                state: "Init".to_string(),
                input: json!({"order": "a"}),
                variables: Map::new(),
                cancel: false,
            },
            status: ActivityStatus {
                phase: ActivityPhase::Running,
                output: None,
                next: None,
                assigned: None,
                reason: None,
            },
        }
    }

    /// A row written before `next` existed still reads: the field is a transition a completed state adds,
    /// so its absence means the row ended the run.
    #[test]
    fn an_activity_status_without_next_deserializes() {
        let status: ActivityStatus = serde_json::from_value(serde_json::json!({
            "phase": "Completed",
            "output": null,
            "reason": null
        }))
        .expect("an older row reads");

        assert_eq!(status.next, None);
        assert_eq!(status.assigned, None);
    }

    /// An Activity activated before variables existed reads with nothing in scope.
    #[test]
    fn an_activity_spec_without_variables_has_an_empty_scope() {
        let spec: ActivitySpec = serde_json::from_value(serde_json::json!({
            "state": "Init",
            "input": {"order": "a"},
            "cancel": false
        }))
        .expect("an older row reads");

        assert!(spec.variables.is_empty());
    }

    /// A completion carries what the state produced, what it assigned, and where the run goes next, and
    /// the write moves the revision so an observer can tell its view is behind.
    #[test]
    fn entering_completed_records_the_outcome_and_moves_the_generation() {
        let mut activity = running_activity();
        let mut assigned = Map::new();
        assigned.insert("memo".to_string(), json!("a-memo"));

        activity.enter_completed(
            json!({"order": "a"}),
            Some("After".to_string()),
            Some(assigned.clone()),
            200,
        );

        assert_eq!(activity.status.phase, ActivityPhase::Completed);
        assert_eq!(activity.status.output, Some(json!({"order": "a"})));
        assert_eq!(activity.status.next.as_deref(), Some("After"));
        assert_eq!(activity.status.assigned, Some(assigned));
        assert_eq!(activity.status.reason, None);
        assert_eq!(activity.meta.generation, 2);
        assert_eq!(activity.meta.updated_at, 200);
    }

    /// A failure carries only its reason: neither an output nor a transition is left behind for the run to
    /// misread.
    #[test]
    fn entering_failed_records_the_reason_and_drops_the_outcome() {
        let mut activity = running_activity();
        activity.status.output = Some(json!({"stale": true}));
        activity.status.next = Some("Stale".to_string());

        activity.enter_failed(
            "States.QueryEvaluationError: bad expression".to_string(),
            200,
        );

        assert_eq!(activity.status.phase, ActivityPhase::Failed);
        assert_eq!(activity.status.output, None);
        assert_eq!(activity.status.next, None);
        assert_eq!(
            activity.status.reason.as_deref(),
            Some("States.QueryEvaluationError: bad expression")
        );
        assert_eq!(activity.meta.generation, 2);
        assert_eq!(activity.meta.updated_at, 200);
    }

    /// Both halves of a stop produce nothing, and each one is a recorded move of its own.
    #[test]
    fn the_cancel_phases_carry_no_outcome() {
        let mut activity = running_activity();

        activity.enter_cancelling(200);
        assert_eq!(activity.status.phase, ActivityPhase::Cancelling);
        assert_eq!(activity.status.output, None);
        assert_eq!(activity.status.next, None);
        assert_eq!(activity.status.reason, None);

        activity.enter_cancelled(300);
        assert_eq!(activity.status.phase, ActivityPhase::Cancelled);
        assert_eq!(activity.status.output, None);
        assert_eq!(activity.status.next, None);
        assert_eq!(activity.status.reason, None);
        assert_eq!(activity.meta.generation, 3);
        assert_eq!(activity.meta.updated_at, 300);
    }
}
