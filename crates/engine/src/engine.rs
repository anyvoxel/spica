use std::sync::Arc;

use serde_json::Value;
use tokio::sync::mpsc;
use tracing::info;

use spica_logstream::LogStream;
use spica_protocol::{
    Activity, Execution, Fiber, Flow, FlowVersion, GeneratedSuffix, Job, JobState, ObjectKey,
    ObjectKind, ObjectName, PlainName,
};
use spica_storage::{ActivityFilter, JobFilter, Storage};

use crate::behaviors::activity::ActivityTaskDispatcher;
use crate::behaviors::execution::ExecutionTaskDispatcher;
use crate::behaviors::fiber::FiberTaskDispatcher;
use crate::behaviors::flow::FlowTaskDispatcher;
use crate::behaviors::job::JobTaskDispatcher;
use crate::error::ExecutionError;
use crate::request::Request;
use crate::runtime::applier::EventApplier;
use crate::runtime::controller::Controller;
use crate::runtime::deps::Deps;
use crate::runtime::dispatch::TaskDispatcher;
use crate::runtime::informer::Informer;
use crate::runtime::scheduler::Scheduler;
use crate::runtime::{Enqueuer, Reply};

/// Builds a running [`Engine`] over a log stream and a projection.
///
/// The log is a type parameter so an engine built over one concrete backend keeps static dispatch; it
/// defaults to `dyn LogStream`, so an erased handle remains a valid argument.
pub struct EngineBuilder<L: LogStream + ?Sized + 'static = dyn LogStream> {
    logstream: Arc<L>,
    storage: Arc<dyn Storage>,
    dispatchers: Vec<Arc<dyn TaskDispatcher>>,
    workers: usize,
}

impl<L: LogStream + ?Sized + 'static> EngineBuilder<L> {
    /// Wire the engine to its durable seams. The dispatchers the engine ships — the ones that answer Flow
    /// and Execution requests and queue the work that runs frames, Activities and Jobs — are installed here, and
    /// [`dispatcher`](EngineBuilder::dispatcher) adds to them: an engine that does not recognize a subject
    /// is an engine that cannot maintain it.
    pub fn new(logstream: Arc<L>, storage: Arc<dyn Storage>) -> Self {
        Self {
            logstream,
            storage,
            dispatchers: vec![
                Arc::new(FlowTaskDispatcher),
                Arc::new(ExecutionTaskDispatcher),
                Arc::new(FiberTaskDispatcher),
                Arc::new(ActivityTaskDispatcher),
                Arc::new(JobTaskDispatcher),
            ],
            workers: default_workers(),
        }
    }

    pub fn dispatcher(mut self, dispatcher: Arc<dyn TaskDispatcher>) -> Self {
        self.dispatchers.push(dispatcher);
        self
    }

    /// How many executors the runtime runs. §5.3 lets them work in parallel, and the conflict rule — not
    /// the count — is what keeps one object to one task, so this only bounds how much the engine takes on
    /// at once. At least one: a runtime with no executor would never run anything.
    pub fn worker_count(mut self, workers: usize) -> Self {
        self.workers = workers.max(1);
        self
    }

    /// Recover the object view from the log and start the runtime.
    pub async fn build(self) -> Result<Engine, ExecutionError> {
        let (request_sender, request_receiver) = mpsc::unbounded_channel();
        let deps = Deps::new(Arc::clone(&self.storage)).with_request_sender(request_sender.clone());
        // The queue the pool takes jobs from comes out of the scheduler: handing work out is its decision,
        // and the pool is handed the other end of it.
        let (scheduler, jobs) = Scheduler::new(deps.clone(), Arc::clone(&self.logstream));
        let enqueuer = Enqueuer::new(Arc::clone(&scheduler));
        let informer = Arc::new(Informer::new(self.dispatchers, enqueuer));
        let applier = EventApplier::new(
            deps.clone(),
            Arc::clone(&self.logstream),
            Arc::clone(&informer),
            scheduler,
        );
        let mut controller = Controller::new(deps, informer, applier, self.workers);
        // §5.3 item 3: the engine a caller gets back is already caught up with the log, so a restart is
        // complete before the first request can arrive — and a log that cannot be replayed is a build that
        // fails, rather than a runtime that serves from half a projection.
        controller.resync().await?;

        let (shutdown_sender, shutdown_receiver) = mpsc::unbounded_channel();
        tokio::spawn(controller.run(request_receiver, shutdown_receiver, jobs));
        info!("the engine runtime started");
        Ok(Engine {
            request_sender,
            storage: self.storage,
            _shutdown: shutdown_sender,
        })
    }
}

/// One executor per core, when the platform will say how many there are.
fn default_workers() -> usize {
    std::thread::available_parallelism().map_or(4, usize::from)
}

/// A running engine: the handle a caller keeps to request objects and to observe them.
///
/// Dropping it stops the runtime, because nothing else keeps the chain alive.
#[derive(Clone)]
pub struct Engine {
    request_sender: mpsc::UnboundedSender<Request>,
    storage: Arc<dyn Storage>,
    _shutdown: mpsc::UnboundedSender<()>,
}

impl Engine {
    /// Ask for a Flow named `name`, running `definition` as its first version. §5.3 item 2 gives requests
    /// their own way in: the request reaches [`FlowTaskDispatcher`], which turns it into the task that
    /// creates the flow and v1 — and from there the create is scheduled and made idempotent like any other
    /// work.
    ///
    /// Returns the Flow the entry carries — its name, uid, timestamps and `latest_version`, already naming
    /// v1 — once that entry is durable on the log, not once it is visible: the projection catches up by
    /// applying that entry, so a read straight after may still see the old row. A name already taken is an
    /// error naming the object it collided with.
    pub async fn create_flow(
        &self,
        name: impl Into<String>,
        definition: impl Into<String>,
    ) -> Result<Flow, ExecutionError> {
        let name = ObjectName::new(name)?;
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::CreateFlow {
                name,
                definition: definition.into(),
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Ask for a new version of the Flow named `flow`. The publish takes the flow's key, so it queues
    /// behind any other work on that flow and cannot race with it. Like a create, it returns once the entry
    /// is durable (but not necessarily applied), and a flow that does not exist is an error.
    ///
    /// Returns the version the publish appended: its number, checksum and owner are the row the entry
    /// carries, readable as a definition by that number once the projection catches up.
    ///
    /// The request is at-least-once: a publish whose answer never arrived may already have appended its
    /// version, and asking again publishes another one. The versions read back are what tells the caller
    /// which publishes landed.
    pub async fn publish_flow_version(
        &self,
        flow: impl Into<String>,
        definition: impl Into<String>,
    ) -> Result<FlowVersion, ExecutionError> {
        let flow = ObjectName::new(flow)?;
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::PublishFlowVersion {
                flow,
                definition: definition.into(),
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Ask for an Execution named `name`, running one version of `flow`. `version` names the version to
    /// run; without one, the create pins whatever the Flow points at when the task decides it. `input` is
    /// the data the run starts with; without one it starts from `{}`, ASL's default input.
    ///
    /// Returns the Execution the entry carries — pinned to the version's name and uid, `Running`, with the
    /// input it was started with — once that entry is durable on the log. An absent flow, an unpublished
    /// version, or a name already taken is an error. A published definition is already validated; failures
    /// evaluating its expressions surface on the run's own status.
    ///
    /// The answer is at-least-once in the same way: a create whose answer never arrived left a run behind,
    /// so the retry is refused as [`AlreadyExists`](ExecutionError::AlreadyExists) rather than creating a
    /// second one.
    pub async fn create_execution(
        &self,
        name: impl Into<String>,
        flow: impl Into<String>,
        version: Option<u64>,
        input: Option<Value>,
    ) -> Result<Execution, ExecutionError> {
        let name = ObjectName::new(name)?;
        let flow = ObjectName::new(flow)?;
        let input = input.unwrap_or_else(|| Value::Object(serde_json::Map::new()));
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::CreateExecution {
                name,
                flow,
                version,
                input,
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Ask for the Execution named `name` to be deleted.
    ///
    /// Deletion is asynchronous: the request only marks the run, and what removes rows is the run and its
    /// Activity converging on the mark, each object its own reconciler. So the returned row carries a
    /// `deletion_timestamp` and the run stays readable — and may still finish its current step — until it is
    /// gone. A name that is absent, or a run that is already being deleted, is an error.
    pub async fn delete_execution(
        &self,
        name: impl Into<String>,
    ) -> Result<Execution, ExecutionError> {
        let name = ObjectName::new(name)?;
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::DeleteExecution { name, reply })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Ask for the Execution named `name` to be cancelled.
    ///
    /// Cancelling is a process, not a write: the request records `spec.stop`, and the run and its
    /// Activities converge on it — no new state is activated, the running one is told to stop, and the run
    /// ends `Cancelled` once nothing it owns is still running. So the answer carries the row with the cause,
    /// and the run's state is what says the process finished. A name that is absent, a run being deleted, a
    /// run that already finished, or one that is already being cancelled is an error.
    pub async fn cancel_execution(
        &self,
        name: impl Into<String>,
    ) -> Result<Execution, ExecutionError> {
        let name = ObjectName::new(name)?;
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::CancelExecution { name, reply })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Read the Execution's current row. A name that is not a valid label names no object, so it reads as
    /// absent rather than as an error.
    pub async fn get_execution(&self, name: &str) -> Result<Option<Execution>, ExecutionError> {
        let Ok(name) = ObjectName::new(name) else {
            return Ok(None);
        };
        self.storage
            .get_execution(&ObjectKey::new(ObjectKind::Execution, name))
            .await
    }

    /// Read the root frame of an Execution. The address is derived from the run's name, so a name that is
    /// not a valid label names no object and reads as absent.
    pub async fn get_fiber(&self, execution: &str) -> Result<Option<Fiber>, ExecutionError> {
        let Ok(execution) = ObjectName::new(execution) else {
            return Ok(None);
        };
        self.storage
            .get_fiber(&ObjectKey::new(ObjectKind::Fiber, execution.clone()))
            .await
    }

    /// Every Activity of one Execution, in address order. A name that names no run reads as empty.
    pub async fn list_activities(&self, execution: &str) -> Result<Vec<Activity>, ExecutionError> {
        let Ok(name) = ObjectName::new(execution) else {
            return Ok(Vec::new());
        };
        let Some(execution) = self
            .storage
            .get_execution(&ObjectKey::new(ObjectKind::Execution, name))
            .await?
        else {
            return Ok(Vec::new());
        };
        self.storage
            .list_activities(ActivityFilter::in_execution(execution.meta.reference()))
            .await
    }

    /// Every Job of one Execution, in address order. A name that names no run reads as empty.
    pub async fn list_jobs(&self, execution: &str) -> Result<Vec<Job>, ExecutionError> {
        let Ok(name) = ObjectName::new(execution) else {
            return Ok(Vec::new());
        };
        let Some(execution) = self
            .storage
            .get_execution(&ObjectKey::new(ObjectKind::Execution, name))
            .await?
        else {
            return Ok(Vec::new());
        };
        self.storage
            .list_jobs(JobFilter::in_execution(execution.meta.reference()))
            .await
    }

    /// Read a Job's current row. A Job's name is derived rather than caller-chosen, so the row's own key is
    /// how it is addressed.
    pub async fn get_job(&self, job: &ObjectKey) -> Result<Option<Job>, ExecutionError> {
        self.storage.get_job(job).await
    }

    /// Claim up to `max_jobs` waiting Jobs of `resource` for `worker`. A job whose Task declares
    /// `HeartbeatSeconds` is held only until that many seconds pass without a renewal.
    ///
    /// Polling is a convenience over [`claim_job`](Engine::claim_job): it reads the projection for
    /// candidates, but the claim itself still goes through each Job's own key. Two workers polling at once
    /// may both see the same row, but only one claim is accepted — the other is refused, and the poll
    /// carries on with the rest rather than failing.
    // TODO: expose a server-side Resource-keyed ClaimJobs request where one reconcile selects multiple
    // claimable Jobs; this client-side read-then-claim loop is only temporary. To narrow conflicts, either
    // scope reads to the resource and serialize selection per resource, or narrow the read set semantically:
    // under a best-effort claim contract only the selected Job keys (and any shared resource invariant) need
    // to be read, since unselected jobs do not affect the claims. A read-for-update lock on selected rows
    // can later reduce recomputation. Overlapping batches and retry herds are still to be designed.
    pub async fn poll_jobs(
        &self,
        worker: &str,
        resource: &str,
        max_jobs: usize,
    ) -> Result<Vec<Job>, ExecutionError> {
        let candidates = self
            .storage
            .list_jobs(JobFilter::all())
            .await?
            .into_iter()
            .filter(|job| job.spec.resource == resource && job.status.state == JobState::Pending)
            .take(max_jobs)
            .map(|job| job.meta.key())
            .collect::<Vec<_>>();
        let mut claimed = Vec::new();
        for job in candidates {
            match self.claim_job(job, worker).await {
                Ok(row) => claimed.push(row),
                // Taken by another worker after the read, or stopped by its step: not this poll's to force.
                Err(ExecutionError::InvalidRequest(_) | ExecutionError::NotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(claimed)
    }

    /// Claim one Job for `worker`. The claim is the fence: only this worker, before its hold ends, may
    /// complete, fail, or renew the job. Returns the row as claimed — its `spec.arguments` is the payload
    /// the worker runs.
    pub async fn claim_job(&self, job: ObjectKey, worker: &str) -> Result<Job, ExecutionError> {
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::ClaimJob {
                job,
                worker: worker.to_string(),
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Renew `worker`'s hold on the claimed Job at `job`, resetting its lease to the job's heartbeat window.
    /// The same claim fence as [`complete_job`](Engine::complete_job) applies; a job whose Task declares no
    /// heartbeat is refused.
    pub async fn renew_job_claim(
        &self,
        job: ObjectKey,
        worker: &str,
    ) -> Result<Job, ExecutionError> {
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::RenewJobClaim {
                job,
                worker: worker.to_string(),
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Settle a claimed Job with `output`. A job not claimed by `worker`, or whose lease has run out, is
    /// refused: the work went back to the pool and another worker may hold it now.
    pub async fn complete_job(
        &self,
        job: ObjectKey,
        worker: &str,
        output: Value,
    ) -> Result<Job, ExecutionError> {
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::CompleteJob {
                job,
                worker: worker.to_string(),
                output,
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Settle a claimed Job as failed. `error` is the name a catching Task state would match; `cause` is
    /// the detail it reports. The same claim fence as [`complete_job`](Engine::complete_job) applies.
    pub async fn fail_job(
        &self,
        job: ObjectKey,
        worker: &str,
        error: impl Into<String>,
        cause: Option<String>,
    ) -> Result<Job, ExecutionError> {
        let (reply, answer) = Reply::channel();
        self.request_sender
            .send(Request::FailJob {
                job,
                worker: worker.to_string(),
                error: error.into(),
                cause,
                reply,
            })
            .map_err(|_| ExecutionError::Stopped)?;
        answer.await.map_err(|_| ExecutionError::Stopped)?
    }

    /// Every Execution, in address order: the same order a restart's synthetic round hands them to the
    /// dispatchers.
    pub async fn list_executions(&self) -> Result<Vec<Execution>, ExecutionError> {
        self.storage.list_executions().await
    }

    /// Read the Flow's current row. A name that is not a valid label names no object, so it reads as
    /// absent rather than as an error.
    pub async fn get_flow(&self, name: &str) -> Result<Option<Flow>, ExecutionError> {
        let Ok(name) = ObjectName::new(name) else {
            return Ok(None);
        };
        self.storage
            .get_flow(&ObjectKey::new(ObjectKind::Flow, name))
            .await
    }

    /// Every Flow, in address order: the same order a restart's synthetic round hands them to the
    /// dispatchers.
    pub async fn list_flows(&self) -> Result<Vec<Flow>, ExecutionError> {
        self.storage.list_flows().await
    }

    /// Read one version of a Flow's definition. A version is immutable, so what this returns never changes
    /// afterwards; a name that is not a label reads as absent.
    pub async fn get_flow_version(
        &self,
        flow: &str,
        version: u64,
    ) -> Result<Option<FlowVersion>, ExecutionError> {
        let Ok(flow) = ObjectName::new(flow) else {
            return Ok(None);
        };
        self.storage
            .get_flow_version(&ObjectKey::new(
                ObjectKind::FlowVersion,
                ObjectName::generated_version(flow.base(), version),
            ))
            .await
    }

    /// Every version of one Flow, oldest first. The order comes from the version number each row carries,
    /// not from the address: a version's name sorts lexically, which would put `v10` next to `v1`.
    pub async fn list_flow_versions(&self, flow: &str) -> Result<Vec<FlowVersion>, ExecutionError> {
        let Ok(flow) = PlainName::new(flow) else {
            return Ok(Vec::new());
        };
        let mut versions = self
            .storage
            .list_flow_versions()
            .await?
            .into_iter()
            .filter(|version| {
                version.meta.name.base() == &flow
                    && matches!(
                        version.meta.name.suffix(),
                        Some(GeneratedSuffix::Version(_))
                    )
            })
            .collect::<Vec<_>>();
        versions.sort_by_key(|version| version.spec.version);
        Ok(versions)
    }
}
