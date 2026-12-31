use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use spica_asl::{CompiledState, StatePath};

use crate::execution::ExecutionKind;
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct Activity {
    #[bilrost(1)]
    pub meta: ObjectMeta<ActivityKind>,
    #[bilrost(2)]
    pub spec: ActivitySpec,
    #[bilrost(3)]
    pub status: ActivityStatus,
}

/// What activating the state decided: which state of the pinned version runs, with what data, and the stop
/// it is under, if any.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct ActivitySpec {
    /// The full path of the state this Activity runs in the version's flattened state table.
    #[bilrost(tag(1), encoding(crate::bilrost_encoding::StatePathEncoding))]
    pub state: StatePath,
    /// The compiled state definition this Activity runs: carried on the row so reconciling does not
    /// look the version up or parse its definition again.
    #[bilrost(tag(2), encoding(crate::bilrost_encoding::CompiledStateEncoding))]
    pub definition: Box<CompiledState>,
    /// The input snapshot it was started with, taken from its Execution.
    #[bilrost(tag(3), encoding(crate::bilrost_encoding::JsonValueEncoding))]
    pub input: Value,
    /// The Execution this Activity advances. Resolution is by uid, so a recreated run is not followed.
    #[bilrost(4)]
    pub execution: ObjectRef<ExecutionKind>,
    /// The variables in scope when it was activated, snapshotted from its owning frame. Together with
    /// `input` this is everything the state's expressions can read, fixed at entry so the step never
    /// follows variables a later step assigns.
    #[serde(default)]
    #[bilrost(tag(5), encoding(crate::bilrost_encoding::JsonMapEncoding))]
    pub variables: Map<String, Value>,
    /// The stop this step is under: the owning frame asked for it, or the step itself decided to terminate.
    /// An owner's request overwrites a self-issued cause; the step's own reconcile carries it out.
    #[bilrost(6)]
    pub stop: Option<StopCause>,
}

/// Where the engine has taken the Activity: one state, carrying what that state produced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct ActivityStatus {
    #[bilrost(oneof(1, 2, 3, 4, 5, 6))]
    pub state: ActivityState,
    /// State-specific runtime data that must survive across looks; cleared when the Activity leaves
    /// `Running`, because stopping and terminal outcomes only act on the work already opened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(oneof(7, 8, 9, 10))]
    pub runtime: Option<ActivityRuntime>,
}

/// The state-specific runtime repository an Activity carries while it is running.
///
/// A tagged enum keeps only one state's data present and gives replay a concrete type to deserialize,
/// instead of accumulating fields on `ActivityStatus` that every other state ignores.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActivityRuntime {
    #[bilrost(7)]
    Wait(WaitActivityRuntime),
    #[bilrost(8)]
    Task(TaskActivityRuntime),
    #[bilrost(9)]
    Map(MapActivityRuntime),
    #[bilrost(10)]
    Parallel(ParallelActivityRuntime),
}

/// What a running Wait needs across looks: the instant it can continue.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct WaitActivityRuntime {
    #[bilrost(1)]
    pub until: i64,
}

/// What a running Task needs across looks: the deadline its current attempt must settle by and its retry
/// state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct TaskActivityRuntime {
    /// The current attempt's deadline, set when the task gave it a timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(1)]
    pub deadline: Option<i64>,
    /// The Task attempt being prepared or executed.
    #[serde(default)]
    #[bilrost(2)]
    pub attempt: u32,
    /// How many retries each `Retry` entry on the state has already used, indexed by entry position.
    #[serde(default)]
    #[bilrost(3)]
    pub retrier_attempts: Vec<u32>,
    /// While set, the last attempt failed and the next attempt waits for this Unix second; the Job is
    /// re-armed only once the wait has elapsed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(4)]
    pub next_attempt_at: Option<i64>,
}

/// What a running Map needs across looks: its iteration plan, progress, and retry state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct MapActivityRuntime {
    /// The evaluated plan, or `None` until plan evaluation succeeds for this Activity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(1)]
    pub plan: Option<MapActivityPlan>,
    /// The counters for the attempt recorded in `progress.attempt`.
    #[bilrost(2)]
    pub progress: MapActivityProgress,
    /// The Map attempt being prepared or executed; item frames of earlier attempts have smaller values.
    #[serde(default)]
    #[bilrost(3)]
    pub attempt: u32,
    /// How many retries each `Retry` entry on the state has already used, indexed by entry position.
    #[serde(default)]
    #[bilrost(4)]
    pub retrier_attempts: Vec<u32>,
    /// While set, the last attempt failed and old item frames are being cleaned up; the next attempt may
    /// start once they are terminal and this Unix second has arrived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(5)]
    pub next_attempt_at: Option<i64>,
}

/// The Map iteration plan, evaluated once before any item frame opens.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct MapActivityPlan {
    /// Each original item after `ItemSelector`; the position is the item's original index.
    #[bilrost(tag(1), encoding(crate::bilrost_encoding::JsonValueListEncoding))]
    pub selected_items: Vec<Value>,
    /// The evaluated `MaxConcurrency`; `None` runs every remaining item at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(2)]
    pub max_concurrency: Option<u64>,
    /// The number of failed items the Map tolerates, normalized once from `ToleratedFailureCount` and
    /// `ToleratedFailurePercentage` against the planned item count.
    #[serde(default)]
    #[bilrost(3)]
    pub tolerated_failures: u64,
}

/// How far one Map attempt has progressed, kept as a durable snapshot of its item frames.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct MapActivityProgress {
    /// The attempt these counters belong to.
    #[serde(default)]
    #[bilrost(1)]
    pub attempt: u32,
    #[bilrost(2)]
    pub started: u64,
    #[bilrost(3)]
    pub succeeded: u64,
    #[bilrost(4)]
    pub failed: u64,
}

/// What a running Parallel needs across looks: its attempt progress and retry state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct ParallelActivityRuntime {
    /// The counters for the attempt recorded in `progress.attempt`.
    #[bilrost(1)]
    pub progress: ParallelActivityProgress,
    /// The Parallel attempt being prepared or executed; branch frames of earlier attempts have smaller values.
    #[serde(default)]
    #[bilrost(2)]
    pub attempt: u32,
    /// How many retries each `Retry` entry on the state has already used, indexed by entry position.
    #[serde(default)]
    #[bilrost(3)]
    pub retrier_attempts: Vec<u32>,
    /// While set, the last attempt failed and old branch frames are being cleaned up; the next attempt may
    /// start once they are terminal and this Unix second has arrived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(4)]
    pub next_attempt_at: Option<i64>,
}

/// How far one Parallel attempt has progressed, kept as a durable snapshot of its branch frames.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct ParallelActivityProgress {
    /// The attempt these counters belong to.
    #[serde(default)]
    #[bilrost(1)]
    pub attempt: u32,
    #[bilrost(2)]
    pub started: u64,
    #[bilrost(3)]
    pub succeeded: u64,
    #[bilrost(4)]
    pub failed: u64,
}

/// Where an Activity stands: the engine's handling of one unit of work, not the business result of the
/// state it ran.
///
/// `Completed` carries what the state produced, so a failing state is a completed step whose path ends as
/// a failure, not a failed step; only being stopped — by the caller or by the engine — is a state of its own.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ActivityState {
    #[default]
    Running,
    /// The Activity accepted a caller's stop and is stopping: whatever the step has in flight is being
    /// ended, and the Activity records `Cancelled` once nothing is.
    #[bilrost(tag(1), message)]
    Cancelling,
    /// The Activity accepted a stop the engine decided and is stopping its work. It records `Terminated`
    /// once nothing is left, carrying the termination it was stopped by.
    #[bilrost(2)]
    Terminating { termination: Termination },
    /// The Activity already decided what it will record as `Completed`, but still finishes owned work
    /// before it enters that terminal state.
    #[bilrost(tag(3), message)]
    Completing {
        #[bilrost(tag(1), encoding(crate::bilrost_encoding::JsonValueEncoding))]
        output: Value,
        #[bilrost(tag(2), encoding(crate::bilrost_encoding::ContinuationEncoding))]
        continuation: Continuation,
        #[bilrost(tag(3), encoding(crate::bilrost_encoding::JsonMapEncoding))]
        assigned: Option<Map<String, Value>>,
    },
    #[bilrost(tag(4), message)]
    Completed {
        #[bilrost(tag(1), encoding(crate::bilrost_encoding::JsonValueEncoding))]
        output: Value,
        /// What the frame does after this state.
        ///
        /// The continuation is recorded on the child because the child is what read the definition: the
        /// frame follows the row rather than parsing the machine a second time to learn where it goes next.
        #[bilrost(tag(2), encoding(crate::bilrost_encoding::ContinuationEncoding))]
        continuation: Continuation,
        /// The variables the state assigned, for the frame to merge into its scope; `None` when the state
        /// assigned none.
        #[bilrost(tag(3), encoding(crate::bilrost_encoding::JsonMapEncoding))]
        assigned: Option<Map<String, Value>>,
    },
    #[bilrost(tag(5), message)]
    Cancelled,
    #[bilrost(6)]
    Terminated { termination: Termination },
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(rename_all = "snake_case")]
pub enum Continuation {
    /// The frame activates the state at this path next.
    #[bilrost(tag(1), encoding(crate::bilrost_encoding::StatePathEncoding))]
    Next(StatePath),
    /// Nothing follows this state: the path ends, and the ending says how.
    #[bilrost(2)]
    End(Ending),
}

/// How the path ended, as the state that reached its end declared it.
#[derive(
    Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof, bilrost::Message,
)]
#[serde(rename_all = "snake_case")]
pub enum Ending {
    /// The execution ends normally; the run's result is the state's output.
    #[default]
    Succeed,
    /// The execution ends as a failure, with the error a `Fail` state declared or one nothing caught.
    #[bilrost(tag(1), message)]
    Fail {
        error: Option<String>,
        cause: Option<String>,
    },
}

impl Activity {
    /// Accept a caller's stop, with work still in flight to end.
    pub fn enter_cancelling(&mut self) {
        self.enter(ActivityState::Cancelling);
    }

    /// Accept a stop the engine decided, with work still in flight to end.
    pub fn enter_terminating(&mut self, termination: Termination) {
        self.enter(ActivityState::Terminating { termination });
    }

    /// Record that nothing is left in flight: the stop is complete.
    pub fn enter_cancelled(&mut self) {
        self.enter(ActivityState::Cancelled);
    }

    /// Record that the engine ended the Activity: the termination it was stopped by is the outcome.
    pub fn enter_terminated(&mut self, termination: Termination) {
        self.enter(ActivityState::Terminated { termination });
    }

    /// Record the completion the Activity will enter once its owned work has settled.
    pub fn enter_completing(
        &mut self,
        output: Value,
        continuation: Continuation,
        assigned: Option<Map<String, Value>>,
    ) {
        self.enter(ActivityState::Completing {
            output,
            continuation,
            assigned,
        });
    }

    /// Record that the state produced `output`, assigned `assigned`, and what the frame does next.
    pub fn enter_completed(
        &mut self,
        output: Value,
        continuation: Continuation,
        assigned: Option<Map<String, Value>>,
    ) {
        self.enter(ActivityState::Completed {
            output,
            continuation,
            assigned,
        });
    }

    /// The one place a state moves, so a stale wake-up never survives a transition.
    fn enter(&mut self, state: ActivityState) {
        self.status.state = state;
        self.status.runtime = None;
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
                execution: ObjectRef::<ExecutionKind>::new(
                    execution.clone(),
                    ObjectUid::from(3u128),
                ),
                variables: Map::new(),
                stop: None,
            },
            status: ActivityStatus {
                state: ActivityState::Running,
                runtime: None,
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
            runtime: None,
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
            runtime: None,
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
            runtime: None,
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
        let execution = ObjectRef::<ExecutionKind>::new(
            ObjectName::new("run-1").expect("the fixture name is valid"),
            ObjectUid::from(3u128),
        );
        let spec: ActivitySpec = serde_json::from_value(serde_json::json!({
            "state": "/States/Init",
            "definition": serde_json::to_value(compiled_state()).expect("the state encodes"),
            "input": {"order": "a"},
            "execution": execution,
            "stop": null
        }))
        .expect("a row without variables reads");

        assert_eq!(spec.execution, execution);
        assert!(spec.variables.is_empty());
        assert!(spec.stop.is_none());
    }

    /// A completion carries what the state produced, what it assigned, and what follows it.
    #[test]
    fn entering_completed_records_the_outcome() {
        let mut activity = running_activity();
        let mut assigned = Map::new();
        assigned.insert("memo".to_string(), json!("a-memo"));

        activity.enter_completed(
            json!({"order": "a"}),
            Continuation::Next(path("After")),
            Some(assigned.clone()),
        );

        assert_eq!(
            activity.status.state,
            ActivityState::Completed {
                output: json!({"order": "a"}),
                continuation: Continuation::Next(path("After")),
                assigned: Some(assigned),
            }
        );
    }

    /// A Wait runtime carries the deadline it can continue at, so a restart rebuilds the timer's schedule
    /// from the row it replays.
    #[test]
    fn a_wait_runtime_round_trips_with_its_deadline() {
        let status = ActivityStatus {
            state: ActivityState::Running,
            runtime: Some(ActivityRuntime::Wait(WaitActivityRuntime {
                until: 1_700_000_000,
            })),
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {"state": "running"},
                "runtime": {"kind": "wait", "until": 1_700_000_000i64}
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            status
        );
    }

    /// A Task runtime carries its attempt, retry state, and the deadline its job must settle by.
    #[test]
    fn a_task_runtime_round_trips_with_its_deadline() {
        let status = ActivityStatus {
            state: ActivityState::Running,
            runtime: Some(ActivityRuntime::Task(TaskActivityRuntime {
                deadline: Some(1_700_000_000),
                attempt: 2,
                retrier_attempts: vec![1],
                next_attempt_at: Some(1_700_000_005),
            })),
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "state": {"state": "running"},
                "runtime": {
                    "kind": "task",
                    "deadline": 1_700_000_000i64,
                    "attempt": 2,
                    "retrier_attempts": [1],
                    "next_attempt_at": 1_700_000_005i64
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            status
        );
    }

    /// Any transition out of waiting clears the runtime, so a completed step never carries a stale wake-up.
    #[test]
    fn leaving_waiting_clears_the_runtime() {
        let mut activity = running_activity();
        activity.status.runtime = Some(ActivityRuntime::Wait(WaitActivityRuntime { until: 250 }));

        activity.enter_completed(
            json!({"order": "a"}),
            Continuation::End(Ending::Succeed),
            None,
        );

        assert_eq!(activity.status.runtime, None);
    }

    /// A Map runtime travels as a tagged variant, so replay restores its plan and progress instead of a
    /// generic field shared by every state.
    #[test]
    fn a_map_runtime_round_trips_as_a_tagged_variant() {
        let mut activity = running_activity();
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: Some(MapActivityPlan {
                selected_items: vec![json!({"sku": "A"})],
                max_concurrency: Some(2),
                tolerated_failures: 1,
            }),
            progress: MapActivityProgress {
                attempt: 1,
                started: 1,
                succeeded: 0,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: vec![2],
            next_attempt_at: Some(1_700_000_100),
        }));

        let encoded = serde_json::to_value(&activity.status).expect("the status encodes");
        assert_eq!(
            encoded["runtime"],
            json!({
                "kind": "map",
                "plan": {
                    "selected_items": [{"sku": "A"}],
                    "max_concurrency": 2,
                    "tolerated_failures": 1
                },
                "progress": {"attempt": 1, "started": 1, "succeeded": 0, "failed": 0},
                "attempt": 1,
                "retrier_attempts": [2],
                "next_attempt_at": 1_700_000_100i64
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            activity.status
        );
    }

    /// A Parallel runtime travels as a tagged variant, so replay restores its attempt progress and retry
    /// state instead of a generic field shared by every state.
    #[test]
    fn a_parallel_runtime_round_trips_as_a_tagged_variant() {
        let mut activity = running_activity();
        activity.status.runtime = Some(ActivityRuntime::Parallel(ParallelActivityRuntime {
            progress: ParallelActivityProgress {
                attempt: 1,
                started: 2,
                succeeded: 1,
                failed: 0,
            },
            attempt: 1,
            retrier_attempts: vec![2],
            next_attempt_at: Some(1_700_000_100),
        }));

        let encoded = serde_json::to_value(&activity.status).expect("the status encodes");
        assert_eq!(
            encoded["runtime"],
            json!({
                "kind": "parallel",
                "progress": {"attempt": 1, "started": 2, "succeeded": 1, "failed": 0},
                "attempt": 1,
                "retrier_attempts": [2],
                "next_attempt_at": 1_700_000_100i64
            })
        );
        assert_eq!(
            serde_json::from_value::<ActivityStatus>(encoded).expect("the status decodes"),
            activity.status
        );
    }

    /// Parallel runtime rows written before retry state existed read as the initial attempt with no history.
    #[test]
    fn a_parallel_runtime_without_retry_state_reads_its_defaults() {
        let runtime: ActivityRuntime = serde_json::from_value(json!({
            "kind": "parallel",
            "progress": {"started": 2, "succeeded": 1, "failed": 0}
        }))
        .expect("an older runtime reads");

        assert_eq!(
            runtime,
            ActivityRuntime::Parallel(ParallelActivityRuntime {
                progress: ParallelActivityProgress {
                    attempt: 0,
                    started: 2,
                    succeeded: 1,
                    failed: 0,
                },
                attempt: 0,
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            })
        );
    }

    /// Map runtime rows written before retry state existed read as the initial attempt with no history.
    #[test]
    fn a_map_runtime_without_retry_state_reads_its_defaults() {
        let runtime: ActivityRuntime = serde_json::from_value(json!({
            "kind": "map",
            "plan": {
                "selected_items": ["a"],
                "max_concurrency": 1,
                "tolerated_failures": 0
            },
            "progress": {"started": 1, "succeeded": 0, "failed": 0}
        }))
        .expect("an older runtime reads");

        assert_eq!(
            runtime,
            ActivityRuntime::Map(MapActivityRuntime {
                plan: Some(MapActivityPlan {
                    selected_items: vec![json!("a")],
                    max_concurrency: Some(1),
                    tolerated_failures: 0,
                }),
                progress: MapActivityProgress {
                    attempt: 0,
                    started: 1,
                    succeeded: 0,
                    failed: 0,
                },
                attempt: 0,
                retrier_attempts: Vec::new(),
                next_attempt_at: None,
            })
        );
    }

    /// A Map runtime waiting on a retry for a plan that never evaluated reads without a plan.
    #[test]
    fn a_map_runtime_without_a_plan_reads_none() {
        for encoded in [
            json!({
                "kind": "map",
                "progress": {"started": 0, "succeeded": 0, "failed": 0},
                "attempt": 1,
                "retrier_attempts": [1],
                "next_attempt_at": 1_700_000_100i64
            }),
            json!({
                "kind": "map",
                "plan": null,
                "progress": {"started": 0, "succeeded": 0, "failed": 0},
                "attempt": 1,
                "retrier_attempts": [1],
                "next_attempt_at": 1_700_000_100i64
            }),
        ] {
            let runtime: ActivityRuntime =
                serde_json::from_value(encoded).expect("an unplanned runtime reads");

            assert_eq!(
                runtime,
                ActivityRuntime::Map(MapActivityRuntime {
                    plan: None,
                    progress: MapActivityProgress {
                        attempt: 0,
                        started: 0,
                        succeeded: 0,
                        failed: 0,
                    },
                    attempt: 1,
                    retrier_attempts: vec![1],
                    next_attempt_at: Some(1_700_000_100),
                }),
                "a missing or null plan reads as unplanned"
            );
            let encoded = serde_json::to_value(&runtime).expect("the runtime encodes");
            assert_eq!(
                serde_json::from_value::<ActivityRuntime>(encoded)
                    .expect("the encoded runtime decodes"),
                runtime
            );
        }
    }

    /// Activity rows written before state-specific runtime data existed decode with no runtime.
    #[test]
    fn a_status_without_runtime_reads_as_none() {
        let status: ActivityStatus = serde_json::from_value(json!({
            "state": {"state": "running"}
        }))
        .expect("a row without runtime reads");

        assert_eq!(status.runtime, None);
    }

    /// Leaving Running drops state-specific runtime data with the deadline, so stopping or terminal rows do
    /// not carry a stale iteration plan.
    #[test]
    fn leaving_running_clears_the_runtime() {
        let mut activity = running_activity();
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: Some(MapActivityPlan {
                selected_items: vec![json!("a")],
                max_concurrency: None,
                tolerated_failures: 0,
            }),
            progress: MapActivityProgress {
                attempt: 0,
                started: 1,
                succeeded: 0,
                failed: 0,
            },
            attempt: 0,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));

        activity.enter_completed(json!([]), Continuation::End(Ending::Succeed), None);

        assert_eq!(activity.status.runtime, None);
    }

    /// An older plan without tolerated failures reads as failing on the first failed item.
    #[test]
    fn a_plan_without_tolerated_failures_reads_as_zero() {
        let plan: MapActivityPlan = serde_json::from_value(json!({
            "selected_items": ["a"],
            "max_concurrency": 1
        }))
        .expect("an older plan reads");

        assert_eq!(plan.tolerated_failures, 0);
    }

    /// Completing keeps the decided failure until cleanup finishes, and leaving Running clears runtime data.
    #[test]
    fn completing_keeps_the_failure_and_clears_runtime() {
        let mut activity = running_activity();
        activity.status.runtime = Some(ActivityRuntime::Map(MapActivityRuntime {
            plan: Some(MapActivityPlan {
                selected_items: vec![json!("a")],
                max_concurrency: None,
                tolerated_failures: 0,
            }),
            progress: MapActivityProgress {
                attempt: 0,
                started: 1,
                succeeded: 0,
                failed: 1,
            },
            attempt: 0,
            retrier_attempts: Vec::new(),
            next_attempt_at: None,
        }));
        let continuation = Continuation::End(Ending::Fail {
            error: Some("Boom".to_string()),
            cause: Some("a failed".to_string()),
        });

        activity.enter_completing(Value::Null, continuation.clone(), None);

        assert_eq!(
            activity.status.state,
            ActivityState::Completing {
                output: Value::Null,
                continuation,
                assigned: None,
            }
        );
        assert_eq!(activity.status.runtime, None);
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
        );

        activity.enter_completed(
            Value::Null,
            Continuation::End(Ending::Fail {
                error: Some("States.QueryEvaluationError".to_string()),
                cause: Some("bad expression".to_string()),
            }),
            None,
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
    }

    /// Both halves of a stop carry no outcome, and each one is a recorded move of its own.
    #[test]
    fn a_cancel_records_each_half_of_the_stop() {
        let mut activity = running_activity();

        activity.enter_cancelling();
        assert_eq!(activity.status.state, ActivityState::Cancelling);

        activity.enter_cancelled();
        assert_eq!(activity.status.state, ActivityState::Cancelled);
    }

    /// The termination a stop is carried out by travels in the state itself, so the settle reports the
    /// reason it was decided by.
    #[test]
    fn a_terminating_activity_carries_the_termination_until_it_settles() {
        let mut activity = running_activity();
        let termination = Termination::inconsistent("the state is a Task");

        activity.enter_terminating(termination.clone());
        assert_eq!(
            activity.status.state,
            ActivityState::Terminating {
                termination: termination.clone()
            }
        );

        activity.enter_terminated(termination.clone());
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
        activity.enter_terminating(Termination::inconsistent("the state is a Task"));

        activity.enter_cancelled();

        assert_eq!(activity.status.state, ActivityState::Cancelled);
    }
}
