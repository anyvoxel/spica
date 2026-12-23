//! Resolving the compiled definition a frame runs.

use spica_asl::CompiledStateMachine;
use spica_protocol::{Execution, Fiber, ObjectKey};

use crate::error::ExecutionError;
use crate::runtime::ReconcileCtx;

/// Why a frame's machine could not be produced.
pub(crate) enum MachineError {
    /// The pinned execution or version is missing or recreated.
    Inconsistent(String),
    Storage(ExecutionError),
}

impl From<ExecutionError> for MachineError {
    fn from(error: ExecutionError) -> Self {
        Self::Storage(error)
    }
}

/// The compiled definition a frame runs and the execution whose pinned version carries it.
pub(crate) struct ResolvedMachine {
    pub(crate) execution: Execution,
    pub(crate) machine: CompiledStateMachine,
}

/// The compiled machine the frame's run is pinned to.
///
/// Resolving a machine checks only the pinned identities: the execution the frame names and the version it
/// pinned must still exist with the same uid.
pub(crate) async fn resolve_machine(
    ctx: &mut ReconcileCtx<'_>,
    fiber: &Fiber,
) -> Result<ResolvedMachine, MachineError> {
    let execution_ref = &fiber.spec.execution;
    let execution_key = ObjectKey::from(execution_ref);
    let Some(execution) = ctx.txn().get_execution(&execution_key).await? else {
        return Err(MachineError::Inconsistent(format!(
            "the run {execution_key} no longer exists"
        )));
    };
    if execution.meta.uid != execution_ref.uid() {
        return Err(MachineError::Inconsistent(format!(
            "the run {execution_key} was recreated after this frame was opened"
        )));
    }
    let flow_version = execution.spec.flow_version.clone();
    let version_key = ObjectKey::from(&flow_version);
    let Some(version) = ctx.txn().get_flow_version(&version_key).await? else {
        return Err(MachineError::Inconsistent(format!(
            "the pinned version {version_key} no longer exists"
        )));
    };
    if version.meta.uid != flow_version.uid() {
        return Err(MachineError::Inconsistent(format!(
            "the pinned version {version_key} was recreated after this run was pinned to it"
        )));
    }
    Ok(ResolvedMachine {
        execution,
        machine: version.spec.compiled,
    })
}
