use crate::error::ExecutionError;
use crate::execution::Execution;
use crate::flow::Flow;
use crate::flow_version::FlowVersion;
use crate::object::ObjectName;
use crate::runtime::Reply;

/// What an external caller asks the engine for.
///
/// §5.3 item 2 keeps requests off the log — a request is an intent, and what becomes durable is the change
/// it produces — but not out of the chain: it enters at the informer, exactly where a change does, so the
/// reconcilers decide what answers it rather than a caller naming the work itself.
///
/// The reply travels with the request so each kind is answered with its own type: a create with the Flow it
/// wrote, a publish with the version it appended, an execution with the row that pins its version. A
/// reconciler takes a request by copying that reply into the task that answers it.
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
    /// one, otherwise the version the Flow points at when the create is decided. A name that is already
    /// taken is refused: an Execution is one run, so a repeated create may not quietly answer with another.
    CreateExecution {
        name: ObjectName,
        flow: ObjectName,
        version: Option<u64>,
        reply: Reply<Execution>,
    },
}

impl Request {
    /// Refuse whichever request this is through the channel it carries: the informer answers a request
    /// nobody took, and only the variant knows which typed reply that answer goes to.
    pub(crate) fn reject(&self, error: ExecutionError) {
        match self {
            Self::CreateFlow { reply, .. } => reply.reject(error),
            Self::PublishFlowVersion { reply, .. } => reply.reject(error),
            Self::CreateExecution { reply, .. } => reply.reject(error),
        }
    }
}
