//! Resolving the compiled definition a frame runs.

use spica_asl::CompiledStateMachine;
use spica_protocol::{Execution, Fiber, ObjectKey, ObjectKind, ObjectRef};

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

/// Why a frame's machine could not be produced.
pub(crate) enum MachineError {
    /// The chain no longer matches a compiled machine: an owner is missing or recreated.
    Inconsistent(String),
    Storage(ExecutionError),
}

impl From<ExecutionError> for MachineError {
    fn from(error: ExecutionError) -> Self {
        Self::Storage(error)
    }
}

/// Whether the owner chain above `fiber` is still active. `Ok(false)` means an owner is being deleted,
/// so the frame's work should stop without recording a new outcome.
pub(crate) async fn chain_is_active(
    ctx: &mut ReconcileCtx,
    fiber: &Fiber,
) -> Result<bool, MachineError> {
    Ok(active_execution(ctx, fiber).await?.is_some())
}

/// The compiled machine the frame's run is pinned to, or `None` when an owner on its chain is being
/// deleted.
///
/// The frame reads the compiled machine from the version its run pinned; walking the owning steps and
/// frames first catches a recreated owner by uid instead of trusting a stale chain.
pub(crate) async fn resolve_machine(
    ctx: &mut ReconcileCtx,
    fiber: &Fiber,
) -> Result<Option<CompiledStateMachine>, MachineError> {
    let Some(execution) = active_execution(ctx, fiber).await? else {
        return Ok(None);
    };
    let flow_version = execution.spec.flow_version;
    let version_key = ObjectKey::new(flow_version.kind, flow_version.name.clone());
    let Some(version) = ctx.txn().get_flow_version(&version_key).await? else {
        return Err(MachineError::Inconsistent(format!(
            "the pinned version {version_key} no longer exists"
        )));
    };
    if version.meta.uid != flow_version.uid {
        return Err(MachineError::Inconsistent(format!(
            "the pinned version {version_key} was recreated after this run was pinned to it"
        )));
    }
    Ok(Some(version.spec.compiled))
}

/// Walk the frame's owner chain to its execution, validating every link by uid and checking that no owner
/// is being deleted. Returns the execution when the chain is intact.
async fn active_execution(
    ctx: &mut ReconcileCtx,
    fiber: &Fiber,
) -> Result<Option<Execution>, MachineError> {
    let mut frame = fiber.clone();
    loop {
        let Some(owner) = frame.meta.owner.clone() else {
            return Err(MachineError::Inconsistent(format!(
                "the frame {} names no owner",
                frame.meta.key()
            )));
        };
        match owner.kind {
            ObjectKind::Execution => return active_execution_by_ref(ctx, &owner).await,
            ObjectKind::Activity => {
                let activity_key = ObjectKey::new(ObjectKind::Activity, owner.name.clone());
                let Some(activity) = ctx.txn().get_activity(&activity_key).await? else {
                    return Err(MachineError::Inconsistent(format!(
                        "the step {activity_key} that opened this frame no longer exists"
                    )));
                };
                if activity.meta.uid != owner.uid {
                    return Err(MachineError::Inconsistent(format!(
                        "the step {activity_key} was recreated after this frame was opened"
                    )));
                }
                if activity.meta.deletion_timestamp.is_some() {
                    return Ok(None);
                }
                let Some(parent) = activity.meta.owner.clone() else {
                    return Err(MachineError::Inconsistent(format!(
                        "the step {activity_key} names no fiber"
                    )));
                };
                if parent.kind != ObjectKind::Fiber {
                    return Err(MachineError::Inconsistent(format!(
                        "the step {activity_key} is owned by a {}, but a step belongs to a fiber",
                        parent.kind
                    )));
                }
                let parent_key = ObjectKey::new(ObjectKind::Fiber, parent.name.clone());
                let Some(parent_frame) = ctx.txn().get_fiber(&parent_key).await? else {
                    return Err(MachineError::Inconsistent(format!(
                        "the fiber {parent_key} that opened this frame no longer exists"
                    )));
                };
                if parent_frame.meta.uid != parent.uid {
                    return Err(MachineError::Inconsistent(format!(
                        "the fiber {parent_key} was recreated after this frame was opened"
                    )));
                }
                if parent_frame.meta.deletion_timestamp.is_some() {
                    return Ok(None);
                }
                frame = parent_frame;
            }
            _ => {
                return Err(MachineError::Inconsistent(format!(
                    "the owner of {} is a {}, but a frame belongs to an execution or a step",
                    frame.meta.key(),
                    owner.kind
                )));
            }
        }
    }
}

async fn active_execution_by_ref(
    ctx: &mut ReconcileCtx,
    owner: &ObjectRef,
) -> Result<Option<Execution>, MachineError> {
    let execution_key = ObjectKey::new(ObjectKind::Execution, owner.name.clone());
    let Some(execution) = ctx.txn().get_execution(&execution_key).await? else {
        return Err(MachineError::Inconsistent(format!(
            "the run {execution_key} no longer exists"
        )));
    };
    if execution.meta.uid != owner.uid {
        return Err(MachineError::Inconsistent(format!(
            "the run {execution_key} was recreated after this frame was opened"
        )));
    }
    if execution.meta.deletion_timestamp.is_some() {
        return Ok(None);
    }
    Ok(Some(execution))
}
