use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::activity::ActivityKind;
use crate::execution::ExecutionKind;
use crate::object::{ObjectKind, ObjectKindMarker, ObjectMeta, ObjectRef};
use crate::stop::{StopCause, Termination};

/// The [`ObjectKindMarker`] tying a [`Job`]'s meta to [`ObjectKind::Job`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobKind;

impl ObjectKindMarker for JobKind {
    const KIND: ObjectKind = ObjectKind::Job;
    type OwnedBy = ObjectRef<ActivityKind>;
}

/// One unit of work a Task state handed to an external worker.
///
/// The row is the state's outbox: `spec` is the request for the attempt it names, and `status` is what the
/// worker and the engine have done with that attempt. The owning step records a stop on `spec` and marks
/// the job for deletion while workers claim and settle by key; the committer serializes those writes on
/// the job's key, and the job's own reconciler carries out the stop or removes it.
///
/// TODO: the Job data plane is slated to become its own service, partitioned by `resource`: polling claims
/// within one resource avoids cross-partition scans that execution-partitioned storage would force, while
/// the engine keeps partitioning by execution. Decide whether a hot resource is split into `(resource,
/// sub-shard)` shards with fan-out polling, whether an attempt's arguments/limits are evaluated once or
/// re-requested from the engine per attempt, and whether engine-side evaluation errors take part in retry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct Job {
    #[bilrost(1)]
    pub meta: ObjectMeta<JobKind>,
    #[bilrost(2)]
    pub spec: JobSpec,
    #[bilrost(3)]
    pub status: JobStatus,
}

/// What the Task state asked for: which pool serves the work, with what payload, and any stop to carry out.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct JobSpec {
    /// The resource workers poll for — the ASL `Resource`, taken literally. It is part of the request,
    /// not of the job's identity: a worker serves a pool of jobs, and any of them may claim this one.
    #[bilrost(1)]
    pub resource: String,
    /// The evaluated `Arguments` for the current attempt: the payload a worker receives. Re-evaluated
    /// when the owning Task starts the next attempt, so every claim of one attempt reads the same request.
    #[bilrost(tag(2), encoding(crate::bilrost_encoding::JsonValueEncoding))]
    pub arguments: Value,
    /// The Execution whose step created this Job. Resolution is by uid, so a recreated run is not
    /// followed.
    #[bilrost(3)]
    pub execution: ObjectRef<ExecutionKind>,
    /// The stop the owning step asked for; the job's reconciler turns it into the terminal outcome.
    #[bilrost(4)]
    pub stop: Option<StopCause>,
    /// The attempt the owning Task currently wants this job to run.
    #[bilrost(5)]
    pub attempt: u32,
    /// How long a worker may hold the job before it must renew the claim, from the Task's
    /// `HeartbeatSeconds`. `None` holds the job until it settles or is stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(6)]
    pub heartbeat_seconds: Option<i64>,
}

/// Where the job has got to.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct JobStatus {
    /// The attempt this status belongs to. A different value from `spec.attempt` marks the status as an
    /// earlier attempt's residue that the job must reset before anyone reads or settles it.
    #[bilrost(1)]
    pub attempt: u32,
    #[bilrost(oneof(2, 3, 4, 5, 6))]
    pub state: JobState,
}

/// The job's lifecycle: claimable, claimed, and the outcomes a claim can settle as.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum JobState {
    /// Created and waiting for a worker to claim it.
    #[default]
    Pending,
    /// Claimed by a worker, which may settle it while its hold lasts. The claim is the fence: only
    /// the worker holding it, before its hold ends, can report an outcome.
    #[bilrost(2)]
    Running { claim: JobClaim },
    /// The worker handed back `output`.
    #[bilrost(tag(3), encoding(crate::bilrost_encoding::JsonValueEncoding))]
    Completed { output: Value },
    /// The worker reported the job as failed; the Task state reads the error and cause.
    #[bilrost(tag(4), message)]
    Failed {
        error: String,
        cause: Option<String>,
    },
    /// The owning Activity's stop reached the job before a worker settled it.
    #[bilrost(tag(5), message)]
    Cancelled,
    /// The engine stopped the job; the termination is what the state's owner reads.
    #[bilrost(6)]
    Terminated { termination: Termination },
}

/// One worker's hold on a job.
///
/// The holder and when the hold ends are the whole fence: a settlement is accepted only while the job is
/// `Running` under the same worker and before `lease_until`, when one is set. An expired claim is released
/// rather than settled, so a worker that stopped renewing does not leave the work claimed forever; a claim
/// without a lease never expires and is held until the job settles or is stopped.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
pub struct JobClaim {
    /// The worker that claimed the job — a pool label, not an engine identity.
    #[bilrost(1)]
    pub worker: String,
    /// The Unix second the hold ends. The job becomes claimable again once it passes unsettled; `None`
    /// when the job's Task declares no heartbeat, so the hold lasts until the job leaves Running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(2)]
    pub lease_until: Option<i64>,
}

impl JobState {
    /// A terminal job records an outcome and never moves again.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Completed { .. }
                | Self::Failed { .. }
                | Self::Cancelled
                | Self::Terminated { .. }
        )
    }
}

impl Job {
    /// A worker took the job until `lease_until`.
    pub fn enter_running(&mut self, claim: JobClaim) {
        self.enter(JobState::Running { claim });
    }

    /// The job is claimable again: its lease ran out unsettled, or a failed attempt is re-armed on the
    /// same row.
    pub fn enter_pending(&mut self) {
        self.enter(JobState::Pending);
    }

    /// Reset the running claim's lease; `false` when the job is not running.
    pub fn renew_claim(&mut self, lease_until: Option<i64>) -> bool {
        match &mut self.status.state {
            JobState::Running { claim } => {
                claim.lease_until = lease_until;
                true
            }
            _ => false,
        }
    }

    /// The worker handed `output` back.
    pub fn enter_completed(&mut self, output: Value) {
        self.enter(JobState::Completed { output });
    }

    /// The worker reported the job as failed.
    pub fn enter_failed(&mut self, error: String, cause: Option<String>) {
        self.enter(JobState::Failed { error, cause });
    }

    /// The owning Activity's stop reached the job before it was settled.
    pub fn enter_cancelled(&mut self) {
        self.enter(JobState::Cancelled);
    }

    /// The engine stopped the job and the termination is its outcome.
    pub fn enter_terminated(&mut self, termination: Termination) {
        self.enter(JobState::Terminated { termination });
    }

    /// The one place a job moves, so no caller changes its state by accident.
    fn enter(&mut self, state: JobState) {
        self.status.state = state;
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::activity::ActivityKind;
    use crate::object::{ObjectName, ObjectUid};
    use crate::stop::Termination;

    fn pending_job() -> Job {
        let uid = ObjectUid::from(7u128);
        let execution = ObjectName::new("run-1").expect("the fixture name is valid");
        let activity = ObjectRef::<ActivityKind>::new(
            ObjectName::generated_sequence(
                execution.as_plain().expect("the fixture name is plain"),
                7,
            ),
            ObjectUid::from(6u128),
        );
        Job {
            meta: ObjectMeta::new(
                ObjectName::generated_sequence(
                    execution.as_plain().expect("the fixture name is plain"),
                    7,
                ),
                uid,
                100,
                activity,
            ),
            spec: JobSpec {
                resource: "arn:aws:states:::lambda:invoke".to_string(),
                arguments: json!({"order": "a"}),
                execution: ObjectRef::<ExecutionKind>::new(execution, ObjectUid::from(8u128)),
                stop: None,
                attempt: 1,
                heartbeat_seconds: None,
            },
            status: JobStatus {
                attempt: 1,
                state: JobState::Pending,
            },
        }
    }

    /// A claim is the fence and it round-trips with the lease that ends it.
    #[test]
    fn a_running_job_round_trips_with_its_claim() {
        let status = JobStatus {
            attempt: 1,
            state: JobState::Running {
                claim: JobClaim {
                    worker: "workers-a".to_string(),
                    lease_until: Some(160),
                },
            },
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "attempt": 1,
                "state": {
                    "state": "running",
                    "claim": {"worker": "workers-a", "lease_until": 160},
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<JobStatus>(encoded).expect("the status decodes"),
            status
        );
    }

    /// A failure carries both the error a catcher would match and the cause it would report.
    #[test]
    fn a_failed_job_round_trips_with_its_cause() {
        let status = JobStatus {
            attempt: 2,
            state: JobState::Failed {
                error: "States.TaskFailed".to_string(),
                cause: Some("the lambda timed out".to_string()),
            },
        };

        let encoded = serde_json::to_value(&status).expect("the status encodes");
        assert_eq!(
            encoded,
            json!({
                "attempt": 2,
                "state": {
                    "state": "failed",
                    "error": "States.TaskFailed",
                    "cause": "the lambda timed out",
                }
            })
        );
        assert_eq!(
            serde_json::from_value::<JobStatus>(encoded).expect("the status decodes"),
            status
        );
    }

    /// Only the outcomes are terminal; a pending or claimed job still has work.
    #[test]
    fn only_settled_jobs_are_terminal() {
        let pending = JobState::Pending;
        let running = JobState::Running {
            claim: JobClaim {
                worker: "workers-a".to_string(),
                lease_until: Some(160),
            },
        };
        let completed = JobState::Completed {
            output: json!(null),
        };
        let cancelled = JobState::Cancelled;

        assert!(!pending.is_terminal());
        assert!(!running.is_terminal());
        assert!(completed.is_terminal());
        assert!(cancelled.is_terminal());
        assert!(
            JobState::Terminated {
                termination: Termination::inconsistent("the definition is not runnable")
            }
            .is_terminal()
        );
    }

    /// A job's address starts with its run's name, and a transition moves no address.
    #[test]
    fn transitions_keep_the_address() {
        let mut job = pending_job();
        let key = job.meta.key();
        assert_eq!(
            key.to_string(),
            "default/default/Job/run-1.7",
            "the name is the run's name plus the generated-name sequence"
        );

        job.enter_running(JobClaim {
            worker: "workers-a".to_string(),
            lease_until: Some(120),
        });
        assert_eq!(job.meta.key(), key, "a transition moves no address");

        job.enter_pending();
        assert_eq!(job.status.state, JobState::Pending);
    }
}
