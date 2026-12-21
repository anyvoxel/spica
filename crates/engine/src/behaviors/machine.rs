//! Resolving the definition a frame runs.

use spica_asl::{MapState, ParallelState, State, StateMachine};
use spica_protocol::{Activity, Fiber, ObjectKey, ObjectKind, ObjectRef};

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

/// Why a frame's machine could not be produced.
pub(crate) enum MachineError {
    /// The definition is not readable as a machine: an owner is missing, recreated, or unparsable.
    Inconsistent(String),
    Storage(ExecutionError),
}

impl From<ExecutionError> for MachineError {
    fn from(error: ExecutionError) -> Self {
        Self::Storage(error)
    }
}

/// The machine a frame runs, or `None` when an owner on its chain is being deleted.
///
/// A root frame runs the definition its run pinned. A frame opened by a Map state runs that state's
/// `ItemProcessor`, and one opened by a Parallel state runs the branch its slot names: walking the
/// frame's owning Activities names the state of the parent machine that opened each level, so the child's
/// definition is rebuilt from the parent's row rather than copied into the child. That is also what lets a
/// recreated parent be caught by uid instead of trusting a stale copy.
pub(crate) async fn resolve_machine(
    ctx: &mut ReconcileCtx,
    fiber: &Fiber,
) -> Result<Option<StateMachine>, MachineError> {
    // Each step the walk passes, paired with the slot of the frame it opened: the slot names the branch a
    // Parallel step's child must run.
    let mut opened_by: Vec<(Activity, Option<u64>)> = Vec::new();
    let mut frame = fiber.clone();
    let base = loop {
        let Some(owner) = frame.meta.owner.clone() else {
            return Err(MachineError::Inconsistent(format!(
                "the frame {} names no owner",
                frame.meta.key()
            )));
        };
        match owner.kind {
            ObjectKind::Execution => break root_machine(ctx, &owner).await?,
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
                opened_by.push((activity, frame.spec.slot));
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
    };
    let Some(mut machine) = base else {
        return Ok(None);
    };
    // The walk visited the innermost frame first; the machine is rebuilt from the root outwards.
    for (activity, slot) in opened_by.iter().rev() {
        machine = child_machine(&machine, activity, *slot)?;
    }
    Ok(Some(machine))
}

/// The definition a root frame runs: the version its run pinned, read through the run so a recreated or
/// repointed run is caught.
async fn root_machine(
    ctx: &mut ReconcileCtx,
    owner: &ObjectRef,
) -> Result<Option<StateMachine>, MachineError> {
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
    let version_key = ObjectKey::new(
        execution.spec.flow_version.kind,
        execution.spec.flow_version.name.clone(),
    );
    let Some(version) = ctx.txn().get_flow_version(&version_key).await? else {
        return Err(MachineError::Inconsistent(format!(
            "the pinned version {version_key} no longer exists"
        )));
    };
    if version.meta.uid != execution.spec.flow_version.uid {
        return Err(MachineError::Inconsistent(format!(
            "the pinned version {version_key} was recreated after this run was pinned to it"
        )));
    }
    match serde_json::from_str(&version.spec.definition) {
        Ok(machine) => Ok(Some(machine)),
        Err(error) => Err(MachineError::Inconsistent(format!(
            "the definition of {version_key} is not a state machine: {error}"
        ))),
    }
}

/// The machine a state the Activity ran opened a child frame for: a Map's `ItemProcessor`, or the
/// Parallel branch named by the child's slot.
fn child_machine(
    machine: &StateMachine,
    activity: &Activity,
    slot: Option<u64>,
) -> Result<StateMachine, MachineError> {
    let Some(state) = machine.states.get(&activity.spec.state) else {
        return Err(MachineError::Inconsistent(format!(
            "the state {:?} is not defined",
            activity.spec.state
        )));
    };
    match state {
        State::Map(map) => item_processor_machine(map, activity),
        State::Parallel(parallel) => branch_machine(parallel, activity, slot),
        _ => Err(MachineError::Inconsistent(format!(
            "the step {} opened a frame for the state {:?}, which is neither a Map nor a Parallel state",
            activity.meta.key(),
            activity.spec.state
        ))),
    }
}

/// The machine a Map state's processor defines, taken from the state the Activity ran.
fn item_processor_machine(
    map: &MapState,
    activity: &Activity,
) -> Result<StateMachine, MachineError> {
    let Some(processor) = &map.item_processor else {
        return Err(MachineError::Inconsistent(format!(
            "the Map state {:?} defines no ItemProcessor",
            activity.spec.state
        )));
    };
    if !processor.states.contains_key(&processor.start_at) {
        return Err(MachineError::Inconsistent(format!(
            "the ItemProcessor of the Map state {:?} starts at {:?}, which it does not define",
            activity.spec.state, processor.start_at
        )));
    }
    Ok(StateMachine {
        start_at: processor.start_at.clone(),
        comment: None,
        version: None,
        timeout_seconds: None,
        states: processor.states.clone(),
    })
}

/// The machine the Parallel branch the child's slot names defines, taken from the state the Activity ran.
fn branch_machine(
    parallel: &ParallelState,
    activity: &Activity,
    slot: Option<u64>,
) -> Result<StateMachine, MachineError> {
    let Some(slot) = slot else {
        return Err(MachineError::Inconsistent(format!(
            "the step {} opened a frame for the Parallel state {:?} without a branch slot",
            activity.meta.key(),
            activity.spec.state
        )));
    };
    let branch = usize::try_from(slot)
        .ok()
        .and_then(|index| parallel.branches.get(index));
    let Some(branch) = branch else {
        return Err(MachineError::Inconsistent(format!(
            "the step {} opened a frame for branch {slot} of the Parallel state {:?}, which defines {} branches",
            activity.meta.key(),
            activity.spec.state,
            parallel.branches.len()
        )));
    };
    if !branch.states.contains_key(&branch.start_at) {
        return Err(MachineError::Inconsistent(format!(
            "the branch {slot} of the Parallel state {:?} starts at {:?}, which it does not define",
            activity.spec.state, branch.start_at
        )));
    }
    Ok(StateMachine {
        start_at: branch.start_at.clone(),
        comment: None,
        version: None,
        timeout_seconds: None,
        states: branch.states.clone(),
    })
}
