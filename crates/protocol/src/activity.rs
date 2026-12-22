use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use spica_asl::{CompiledState, StatePath};

use crate::fiber::FiberKind;
use crate::object::{ObjectKind, ObjectKindMarker, ObjectMeta, ObjectRef};
use crate::stop::{StopCause, Termination};

/// The [`ObjectKindMarker`] tying an [`Activity`]'s meta to [`ObjectKind::Activity`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActivityKind;

impl ObjectKindMarker for ActivityKind {
    const KIND: ObjectKind = ObjectKind::Activity;
    type OwnedBy = ObjectRef<FiberKind>;
}

/// One state activated by an Execution (§5.2): the unit a run makes progress through.
///
/// The row carries `input` and `output` because those are the state's data boundary: the Execution hands
/// its input in at activation, and what the state produced is what the Execution reads back out. `spec` is
/// what activation decided, `status` is what running the state recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activity {
    pub meta: ObjectMeta<ActivityKind>,
    pub spec: ActivitySpec,
    pub status: ActivityStatus,
}

/// What activating the state decided: which state of the pinned version runs, with what data, and whether
/// the run has asked it to stop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivitySpec {
    /// The full path of the state this Activity runs in the version's flattened state table.
    pub state: StatePath,
    /// The compiled state definition this Activity runs: carried on the row so reconciling does not
    /// look the version up or parse its definition again.
    pub definition: Box<CompiledState>,
    /// The input snapshot it was started with, taken from its Execution.
    pub input: Value,

    // TODO：缺少一个关联到哪个 Execution 的字段

    // TODO：这个注释是有问题的，不应该是 taken from its Execution, 其次，Activity 是否不需要保存这个 variables 对象，直接从 Fiber 对象获取就可以？
    /// The variables in scope when it was activated, taken from its Execution. Together with `input` this
    /// is everything the state's expressions can read, fixed at entry.
    #[serde(default)]
    pub variables: Map<String, Value>,
    /// The stop the owning object asked for. The Activity's own reconcile takes it to its end.
    pub stop: Option<StopCause>,
}

/// Where the engine has taken the Activity: one state, carrying what that state produced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityStatus {
    pub state: ActivityState,
    /// When a running Activity is waiting for the clock before it can continue, the Unix second at which
    /// it can continue; `None` when it is not waiting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_until: Option<i64>,
}

/// Where an Activity stands: the engine's handling of one unit of work, not the business result of the
/// state it ran.
///
/// `Completed` carries what the state produced, so a failing state is a completed step whose path ends as
/// a failure, not a failed step; only being stopped — by the caller or by the engine — is a state of its own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ActivityState {
    Running,
    /// The Activity accepted a caller's stop and is stopping: whatever the step has in flight is being
    /// ended, and the Activity records `Cancelled` once nothing is.
    Cancelling,
    /// The Activity accepted a stop the engine decided and is stopping its work. It records `Terminated`
    /// once nothing is left, carrying the termination it was stopped by.
    Terminating {
        termination: Termination,
    },
    Completed {
        output: Value,
        /// What the frame does after this state.
        ///
        /// The continuation is recorded on the child because the child is what read the definition: the
        /// frame follows the row rather than parsing the machine a second time to learn where it goes next.
        continuation: Continuation,
        /// The variables the state assigned, for the frame to merge into its scope; `None` when the state
        /// assigned none.
        assigned: Option<Map<String, Value>>,
    },
    Cancelled,
    Terminated {
        termination: Termination,
    },
}

impl ActivityState {
    /// A terminal state records an outcome and never moves again.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Completed { .. } | Self::Cancelled | Self::Terminated { .. }
        )
    }
}

/// What a completed state said happens after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Continuation {
    /// The frame activates the state at this path next.
    Next(StatePath),
    /// Nothing follows this state: the path ends, and the ending says how.
    End(Ending),
}

/// How the path ended, as the state that reached its end declared it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ending {
    /// The execution ends normally; the run's result is the state's output.
    Succeed,
    /// The execution ends as a failure, with the error a `Fail` state declared or one nothing caught.
    Fail {
        error: Option<String>,
        cause: Option<String>,
    },
}

impl Activity {
    /// Record that the running Activity is waiting for `until` before it can complete.
    pub fn enter_waiting(&mut self, until: i64, now: i64) {
        self.status.state = ActivityState::Running;
        self.status.wait_until = Some(until);
        self.meta.generation += 1;
        self.meta.updated_at = now;
    }

    /// Accept a caller's stop, with work still in flight to end.
    pub fn enter_cancelling(&mut self, now: i64) {
        self.enter(ActivityState::Cancelling, now);
    }

    /// Accept a stop the engine decided, with work still in flight to end.
    pub fn enter_terminating(&mut self, termination: Termination, now: i64) {
        self.enter(ActivityState::Terminating { termination }, now);
    }

    /// Record that nothing is left in flight: the stop is complete.
    pub fn enter_cancelled(&mut self, now: i64) {
        self.enter(ActivityState::Cancelled, now);
    }

    /// Record that the engine ended the Activity: the termination it was stopped by is the outcome.
    pub fn enter_terminated(&mut self, termination: Termination, now: i64) {
        self.enter(ActivityState::Terminated { termination }, now);
    }

    /// Record that the state produced `output`, assigned `assigned`, and what the frame does next.
    pub fn enter_completed(
        &mut self,
        output: Value,
        continuation: Continuation,
        assigned: Option<Map<String, Value>>,
        now: i64,
    ) {
        self.enter(
            ActivityState::Completed {
                output,
                continuation,
                assigned,
            },
            now,
        );
    }

    /// The one place a state moves: generation and updated_at travel with the status, so no reader is left
    /// seeing a changed state on a revision that did not move.
    fn enter(&mut self, state: ActivityState, now: i64) {
        self.status.state = state;
        self.status.wait_until = None;
        self.meta.generation += 1;
        self.meta.updated_at = now;
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, json};

    use super::*;
    use crate::fiber::FiberKind;
    use crate::object::{ObjectName, ObjectUid};
    use spica_asl::{CompiledPassState, CompiledTransition};

    fn path(name: &str) -> StatePath {
        StatePath::root().state(name)
    }

    fn compiled_state() -> CompiledState {
        CompiledState::Pass(CompiledPassState {
            output: None,
            assign: None,
            transition: CompiledTransition::End,
        })
    }

    fn running_activity() -> Activity {
        let uid = ObjectUid::from(1u128);
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");
        let fiber = ObjectRef::<FiberKind>::new(execution.clone(), ObjectUid::from(2u128));
        Activity {
            meta: ObjectMeta::new(
                ObjectName::generated_sequence(
                    execution.as_plain().expect("the fixture name is plain"),
                    7,
                ),
                uid,
                100,
                fiber,
            ),
            spec: ActivitySpec {
                state: path("Init"),
                definition: Box::new(compiled_state()),
                input: json!({"order": "a"}),
                variables: Map::new(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                wait_until: None,
            },
        }
    }

    /// The state and what it produced share one field: a completed row names its continuation, and the
    /// continuation says whether a step follows or the frame's path ends.
    #[test]
    fn a_completed_state_round_trips_with_its_continuation() {
        let status = ActivityStatus {
            state: ActivityState::Completed {
                output: json!({"order": "a"}),
                continuation: Continuation::Next(path("After")),
                assigned: None,
            },
            wait_until: None,
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {
                    "state": "completed",
                    "output": {"order": "a"},
                    "continuation": {"next": "/States/After"},
                    "assigned": null
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            status
        );

        let ended = ActivityStatus {
            state: ActivityState::Completed {
                output: json!({"done": true}),
                continuation: Continuation::End(Ending::Succeed),
                assigned: None,
            },
            wait_until: None,
        };
        let encoded = serde_json::to_value(&ended).expect("the status encodes");
        assert_eq!(encoded["state"]["continuation"], json!({"end": "succeed"}));
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            ended
        );
    }

    /// A failing end is still a completion: the step runs to its end, and the ending carries the error the
    /// state declared.
    #[test]
    fn a_failing_end_round_trips_as_a_completed_step() {
        let status = ActivityStatus {
            state: ActivityState::Completed {
                output: Value::Null,
                continuation: Continuation::End(Ending::Fail {
                    error: Some("ErrorA".to_string()),
                    cause: Some("Invalid response.".to_string()),
                }),
                assigned: None,
            },
            wait_until: None,
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {
                    "state": "completed",
                    "output": null,
                    "continuation": {
                        "end": {"fail": {"error": "ErrorA", "cause": "Invalid response."}}
                    },
                    "assigned": null
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            status
        );
    }

    /// An Activity activated before variables existed reads with nothing in scope.
    #[test]
    fn an_activity_spec_without_variables_has_an_empty_scope() {
        let spec: ActivitySpec = serde_json::from_value(serde_json::json!({
            "state": "/States/Init",
            "definition": serde_json::to_value(compiled_state()).expect("the state encodes"),
            "input": {"order": "a"},
            "stop": null
        }))
        .expect("a row without variables reads");

        assert!(spec.variables.is_empty());
        assert!(spec.stop.is_none());
    }

    /// A completion carries what the state produced, what it assigned, and what follows it, and the write
    /// moves the revision so an observer can tell its view is behind.
    #[test]
    fn entering_completed_records_the_outcome_and_moves_the_generation() {
        let mut activity = running_activity();
        let mut assigned = Map::new();
        assigned.insert("memo".to_string(), json!("a-memo"));

        activity.enter_completed(
            json!({"order": "a"}),
            Continuation::Next(path("After")),
            Some(assigned.clone()),
            200,
        );

        assert_eq!(
            activity.status.state,
            ActivityState::Completed {
                output: json!({"order": "a"}),
                continuation: Continuation::Next(path("After")),
                assigned: Some(assigned),
            }
        );
        assert_eq!(activity.meta.generation, 2);
        assert_eq!(activity.meta.updated_at, 200);
    }

    /// A waiting Activity stays running with the instant it can continue, and the write that put it
    /// there moves the revision so an observer can tell its view is behind.
    #[test]
    fn entering_waiting_records_the_deadline_and_moves_the_generation() {
        let mut activity = running_activity();

        activity.enter_waiting(250, 200);

        assert_eq!(activity.status.state, ActivityState::Running);
        assert_eq!(activity.status.wait_until, Some(250));
        assert_eq!(activity.meta.generation, 2);
        assert_eq!(activity.meta.updated_at, 200);
    }

    /// The deadline travels on the status, so a restart can rebuild the timer's schedule from the row it
    /// replays.
    #[test]
    fn a_waiting_state_round_trips_with_its_deadline() {
        let status = ActivityStatus {
            state: ActivityState::Running,
            wait_until: Some(1_700_000_000),
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {"state": "running"},
                "wait_until": 1_700_000_000i64
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            status
        );
    }

    /// Any transition out of waiting clears the deadline, so a completed step never carries a stale wake-up.
    #[test]
    fn leaving_waiting_clears_the_deadline() {
        let mut activity = running_activity();
        activity.enter_waiting(250, 200);

        activity.enter_completed(
            json!({"order": "a"}),
            Continuation::End(Ending::Succeed),
            None,
            300,
        );

        assert_eq!(activity.status.wait_until, None);
        assert_eq!(activity.meta.generation, 3);
        assert_eq!(activity.meta.updated_at, 300);
    }

    /// A failing ending carries only the error: whatever the state had recorded cannot survive into another
    /// state's result.
    #[test]
    fn entering_a_failing_end_records_only_the_error() {
        let mut activity = running_activity();
        activity.enter_completed(
            json!({"stale": true}),
            Continuation::Next(path("Stale")),
            None,
            150,
        );

        activity.enter_completed(
            Value::Null,
            Continuation::End(Ending::Fail {
                error: Some("States.QueryEvaluationError".to_string()),
                cause: Some("bad expression".to_string()),
            }),
            None,
            200,
        );

        assert_eq!(
            activity.status.state,
            ActivityState::Completed {
                output: Value::Null,
                continuation: Continuation::End(Ending::Fail {
                    error: Some("States.QueryEvaluationError".to_string()),
                    cause: Some("bad expression".to_string()),
                }),
                assigned: None,
            }
        );
        assert_eq!(activity.meta.generation, 3);
        assert_eq!(activity.meta.updated_at, 200);
    }

    /// Both halves of a stop carry no outcome, and each one is a recorded move of its own.
    #[test]
    fn a_cancel_records_each_half_of_the_stop() {
        let mut activity = running_activity();

        activity.enter_cancelling(200);
        assert_eq!(activity.status.state, ActivityState::Cancelling);

        activity.enter_cancelled(300);
        assert_eq!(activity.status.state, ActivityState::Cancelled);
        assert_eq!(activity.meta.generation, 3);
        assert_eq!(activity.meta.updated_at, 300);
    }

    /// The termination a stop is carried out by travels in the state itself, so the settle reports the
    /// reason it was decided by.
    #[test]
    fn a_terminating_activity_carries_the_termination_until_it_settles() {
        let mut activity = running_activity();
        let termination = Termination::inconsistent("the state is a Task");

        activity.enter_terminating(termination.clone(), 200);
        assert_eq!(
            activity.status.state,
            ActivityState::Terminating {
                termination: termination.clone()
            }
        );

        activity.enter_terminated(termination.clone(), 300);
        assert_eq!(
            activity.status.state,
            ActivityState::Terminated { termination }
        );
    }

    /// A caller's cancel wins over a termination that was in progress: the terminal state follows the cause
    /// the owner decided on, and the pending termination is dropped by the state move.
    #[test]
    fn a_cancel_drops_a_pending_termination() {
        let mut activity = running_activity();
        activity.enter_terminating(Termination::inconsistent("the state is a Task"), 200);

        activity.enter_cancelled(300);

        assert_eq!(activity.status.state, ActivityState::Cancelled);
    }
}
