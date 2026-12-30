use serde_json::Value;

use spica_protocol::{Execution, Flow, FlowVersion, Job, ObjectKey, ObjectName};

use crate::error::ExecutionError;
use crate::runtime::Reply;

/// What drives the chain: an external caller's ask, or the runtime timer's wake-up for a due Activity.
///
/// §5.3 item 2 keeps requests off the log — a request is an intent, and what becomes durable is the change
/// it produces — but not out of the chain: it enters at the informer, exactly where a change does, so the
/// dispatchers decide what answers it rather than a caller naming the work itself.
///
/// The reply travels with the request so each kind is answered with its own type: a create with the Flow it
/// wrote, a publish with the version it appended, an execution with the row that pins its version. A
/// dispatcher takes a request by copying that reply into the task that answers it.
#[derive(Clone, Debug)]
pub enum Request {
    /// Ask for a Flow named `name`, starting at `definition` as its first version. A name that is already
    /// taken is left alone, so a request that arrives twice creates one object — and a caller that lost the
    /// reply can simply ask again.
    CreateFlow {
        name: ObjectName,
        definition: String,
        reply: Reply<Flow>,
    },

    /// Ask for a new version of the Flow named `flow`, running `definition`. Each accepted publish is a new
    /// version rather than a replacement, so the one it supersedes stays readable.
    PublishFlowVersion {
        flow: ObjectName,
        definition: String,
        reply: Reply<FlowVersion>,
    },

    /// Ask for an Execution named `name`, running one version of `flow` — `version` when the caller names
    /// one, otherwise the version the Flow points at when the create is decided. `input` is the data the run
    /// starts with, already normalised by the caller-facing API. A name that is already taken is refused: an
    /// Execution is one run, so a repeated create may not quietly answer with another.
    CreateExecution {
        name: ObjectName,
        flow: ObjectName,
        version: Option<u64>,
        input: Value,
        reply: Reply<Execution>,
    },

    /// Ask for the Execution named `name` to be deleted. The answer is the row carrying the deletion mark:
    /// the object is gone from the projection only once its own reconciler has removed everything it owns
    /// and then itself, so the caller learns the request was accepted, not that the run is gone.
    DeleteExecution {
        name: ObjectName,
        reply: Reply<Execution>,
    },

    /// Ask for the Execution named `name` to stop. The answer is the row carrying `spec.stop`: the run
    /// and its Activities converge on the cause afterwards, so the caller learns the cancel was accepted —
    /// the run's state is what says it has stopped.
    CancelExecution {
        name: ObjectName,
        reply: Reply<Execution>,
    },

    /// An internal wake-up: a running Execution's deadline has passed, so the timer asks for it to be
    /// reconciled again. The timer is the only sender, so there is no caller to answer.
    InternalWakeExecution { execution: ObjectKey },

    /// An internal wake-up: a waiting Activity's deadline has passed, so the timer asks for it to be
    /// reconciled again. The timer is the only sender, so there is no caller to answer.
    InternalWakeActivity { activity: ObjectKey },

    /// Ask for the Job at `job` to be claimed by `worker`. The answer is the row carrying the claim: a
    /// claim only names a holder and its hold, and settling the job afterwards is what says it ran-only-once.
    /// A job already held under a live claim, or already settled, is refused.
    ClaimJob {
        job: ObjectKey,
        worker: String,
        reply: Reply<Job>,
    },

    /// Renew the hold `worker` has on the Job at `job`, resetting its lease to the job's heartbeat window.
    /// Only the current holder before its lease ends may renew; the same fence as a settlement applies.
    RenewJobClaim {
        job: ObjectKey,
        worker: String,
        reply: Reply<Job>,
    },

    /// Report the outcome of a claimed Job. The answer is the settled row: a completion only lands while the
    /// claim still holds — same worker, lease not run out — so a worker that lost its lease cannot overwrite
    /// the outcome of the one that took the work over.
    CompleteJob {
        job: ObjectKey,
        worker: String,
        output: Value,
        reply: Reply<Job>,
    },

    /// Report the Job at `job` as failed by `worker`, under the same claim fence as a completion.
    FailJob {
        job: ObjectKey,
        worker: String,
        error: String,
        cause: Option<String>,
        reply: Reply<Job>,
    },

    /// An internal wake-up: a claimed Job's lease has run out, so the timer asks for it to be reconciled
    /// again and the job can be released back to `Pending`. The timer is the only sender, so there is no
    /// caller to answer.
    InternalWakeJob { job: ObjectKey },
}

impl Request {
    /// Refuse whichever request this is through the channel it carries: the informer answers a request
    /// nobody took, and only the variant knows which typed reply that answer goes to.
    pub(crate) fn reject(&self, error: ExecutionError) {
        match self {
            Self::CreateFlow { reply, .. } => reply.reject(error),
            Self::PublishFlowVersion { reply, .. } => reply.reject(error),
            Self::CreateExecution { reply, .. } => reply.reject(error),
            Self::DeleteExecution { reply, .. } => reply.reject(error),
            Self::CancelExecution { reply, .. } => reply.reject(error),
            Self::ClaimJob { reply, .. } => reply.reject(error),
            Self::RenewJobClaim { reply, .. } => reply.reject(error),
            Self::CompleteJob { reply, .. } => reply.reject(error),
            Self::FailJob { reply, .. } => reply.reject(error),
            Self::InternalWakeExecution { .. }
            | Self::InternalWakeActivity { .. }
            | Self::InternalWakeJob { .. } => {}
        }
    }
}
