//! The execution-oriented form of a state machine: a definition compiled once, with every transition
//! resolved to the full path of its target and nested `Map`/`Parallel` scopes flattened into one table.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    AssignObject, Catcher, ChoiceCondition, ChoiceState, IntOrExpr, JsonataExpr, MapItems,
    MapState, MapToleratedFailureCount, MapToleratedFailurePercentage, ParallelState, PassState,
    Retrier, State, StateMachine, StatePath, TaskHeartbeatSeconds, TaskState, TaskTimeoutSeconds,
    Transition, WaitDelay, WaitSeconds, WaitState, WaitTimestamp,
};

/// The upper bound ASL places on a relative Wait duration, in seconds.
pub const MAX_WAIT_SECONDS: i64 = 99_999_999;

/// The upper bound ASL places on a timeout, in seconds.
pub const MAX_TIMEOUT_SECONDS: i64 = 99_999_999;

/// A state machine compiled for execution: every transition already points at the full path of its
/// target, and every nested scope is flattened into `states`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledStateMachine {
    pub start_at: StatePath,
    pub timeout_seconds: Option<i64>,
    pub states: BTreeMap<StatePath, CompiledState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "Type")]
pub enum CompiledState {
    Pass(CompiledPassState),
    Wait(CompiledWaitState),
    Succeed(CompiledSucceedState),
    Fail(CompiledFailState),
    Task(CompiledTaskState),
    Choice(CompiledChoiceState),
    Parallel(CompiledParallelState),
    Map(Box<CompiledMapState>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledPassState {
    pub output: Option<Value>,
    pub assign: Option<AssignObject>,
    pub transition: CompiledTransition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompiledTransition {
    Next(StatePath),
    End,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledWaitState {
    pub output: Option<Value>,
    pub assign: Option<AssignObject>,
    pub transition: CompiledTransition,
    pub delay: CompiledWaitDelay,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum CompiledWaitDelay {
    Seconds(CompiledWaitSeconds),
    Timestamp(CompiledWaitTimestamp),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompiledWaitSeconds {
    Literal(i64),
    Expr(JsonataExpr),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompiledWaitTimestamp {
    Literal(i64),
    Expr(JsonataExpr),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledChoiceState {
    pub output: Option<Value>,
    pub assign: Option<AssignObject>,
    pub default: Option<StatePath>,
    pub choices: Vec<CompiledChoiceRule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledChoiceRule {
    pub condition: CompiledChoiceCondition,
    pub next: StatePath,
    pub assign: Option<AssignObject>,
    pub output: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompiledChoiceCondition {
    Bool(bool),
    Expr(JsonataExpr),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledSucceedState {
    pub output: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledFailState {
    pub cause: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledTaskState {
    pub output: Option<Value>,
    pub assign: Option<AssignObject>,
    pub transition: CompiledTransition,
    pub arguments: Option<Value>,
    pub resource: String,
    pub timeout_seconds: Option<CompiledTaskTimeoutSeconds>,
    pub heartbeat_seconds: Option<CompiledTaskHeartbeatSeconds>,
    pub retry: Vec<CompiledRetrier>,
    pub catch: Vec<CompiledCatcher>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompiledTaskTimeoutSeconds {
    Literal(i64),
    Expr(JsonataExpr),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompiledTaskHeartbeatSeconds {
    Literal(i64),
    Expr(JsonataExpr),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledMapState {
    pub output: Option<Value>,
    pub assign: Option<AssignObject>,
    pub transition: CompiledTransition,
    pub item_processor: StatePath,
    pub items: Option<MapItems>,
    #[serde(default)]
    pub item_selector: Option<Value>,
    #[serde(default)]
    pub max_concurrency: CompiledMapMaxConcurrency,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerated_failure_count: Option<MapToleratedFailureCount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerated_failure_percentage: Option<MapToleratedFailurePercentage>,
    pub retry: Vec<CompiledRetrier>,
    pub catch: Vec<CompiledCatcher>,
}

/// A compiled `MaxConcurrency`: a literal, or an expression evaluated once when the Map starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompiledMapMaxConcurrency {
    Literal(i64),
    Expr(JsonataExpr),
}

impl Default for CompiledMapMaxConcurrency {
    fn default() -> Self {
        Self::Literal(0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledParallelState {
    pub output: Option<Value>,
    pub assign: Option<AssignObject>,
    pub transition: CompiledTransition,
    pub branches: Vec<StatePath>,
    pub arguments: Option<Value>,
    pub retry: Vec<CompiledRetrier>,
    pub catch: Vec<CompiledCatcher>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledRetrier {
    pub error_equals: Vec<String>,
    pub interval_seconds: i64,
    pub max_attempts: i64,
    pub backoff_rate: serde_json::Number,
    pub max_delay_seconds: Option<i64>,
    pub jitter_strategy: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledCatcher {
    pub error_equals: Vec<String>,
    pub next: StatePath,
    pub assign: Option<AssignObject>,
    pub output: Option<Value>,
}

/// Why a definition could not be compiled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompileError {
    path: StatePath,
    message: String,
}

impl CompileError {
    fn new(path: StatePath, message: impl Into<String>) -> Self {
        Self {
            path,
            message: message.into(),
        }
    }

    /// The full path of the state the error was found in; the root table path for a machine-level error.
    pub fn path(&self) -> &StatePath {
        &self.path
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for CompileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CompileError {}

impl StateMachine {
    /// Compile the raw definition into its execution-oriented form, resolving every transition inside its
    /// own `States` table and flattening nested scopes.
    pub fn compile(&self) -> Result<CompiledStateMachine, CompileError> {
        let root = StatePath::root();
        if let Some(seconds) = self.timeout_seconds
            && !(1..=MAX_TIMEOUT_SECONDS).contains(&seconds)
        {
            return Err(CompileError::new(
                root.clone(),
                format!(
                    "the TimeoutSeconds of the state machine is {seconds}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
                ),
            ));
        }
        if !self.states.contains_key(&self.start_at) {
            return Err(CompileError::new(
                root,
                format!(
                    "the state machine starts at {:?}, which is not defined",
                    self.start_at
                ),
            ));
        }
        let mut compiler = Compiler::default();
        compiler.compile_scope(&root, &self.states)?;
        Ok(CompiledStateMachine {
            start_at: root.state(&self.start_at),
            timeout_seconds: self.timeout_seconds,
            states: compiler.states,
        })
    }
}

#[derive(Default)]
struct Compiler {
    states: BTreeMap<StatePath, CompiledState>,
}

impl Compiler {
    fn compile_scope(
        &mut self,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<(), CompileError> {
        let mut entries: Vec<_> = states.iter().collect();
        entries.sort_by_key(|(name, _)| *name);
        for (name, state) in entries {
            let path = table.state(name);
            let compiled = self.compile_state(&path, name, state, table, states)?;
            self.states.insert(path, compiled);
        }
        Ok(())
    }

    fn compile_state(
        &mut self,
        path: &StatePath,
        name: &str,
        state: &State,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledState, CompileError> {
        match state {
            State::Pass(pass) => Ok(CompiledState::Pass(
                self.compile_pass(pass, name, path, table, states)?,
            )),
            State::Wait(wait) => Ok(CompiledState::Wait(
                self.compile_wait(wait, name, path, table, states)?,
            )),
            State::Succeed(succeed) => Ok(CompiledState::Succeed(CompiledSucceedState {
                output: succeed.output.clone(),
            })),
            State::Fail(fail) => Ok(CompiledState::Fail(CompiledFailState {
                cause: fail.cause.clone(),
                error: fail.error.clone(),
            })),
            State::Task(task) => Ok(CompiledState::Task(
                self.compile_task(task, name, path, table, states)?,
            )),
            State::Choice(choice) => Ok(CompiledState::Choice(
                self.compile_choice(choice, name, path, table, states)?,
            )),
            State::Parallel(parallel) => Ok(CompiledState::Parallel(
                self.compile_parallel(parallel, name, path, table, states)?,
            )),
            State::Map(map) => Ok(CompiledState::Map(Box::new(
                self.compile_map(map, name, path, table, states)?,
            ))),
        }
    }

    fn compile_pass(
        &self,
        pass: &PassState,
        name: &str,
        path: &StatePath,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledPassState, CompileError> {
        Ok(CompiledPassState {
            output: pass.output.clone(),
            assign: pass.assign.clone(),
            transition: resolve_transition(&pass.transition, name, path, table, states)?,
        })
    }

    fn compile_wait(
        &self,
        wait: &WaitState,
        name: &str,
        path: &StatePath,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledWaitState, CompileError> {
        let delay = match &wait.delay {
            WaitDelay::Seconds(WaitSeconds::Int(seconds)) => {
                if !(0..=MAX_WAIT_SECONDS).contains(seconds) {
                    return Err(CompileError::new(
                        path.clone(),
                        format!(
                            "the Seconds of {name:?} is {seconds}, which is not an integer from 0 to {MAX_WAIT_SECONDS}"
                        ),
                    ));
                }
                CompiledWaitDelay::Seconds(CompiledWaitSeconds::Literal(*seconds))
            }
            WaitDelay::Seconds(WaitSeconds::Expr(expression)) => {
                CompiledWaitDelay::Seconds(CompiledWaitSeconds::Expr(expression.clone()))
            }
            WaitDelay::Timestamp(WaitTimestamp::Literal(text)) => {
                let instant = chrono::DateTime::parse_from_rfc3339(text).map_err(|error| {
                    CompileError::new(
                        path.clone(),
                        format!(
                            "the Timestamp of {name:?} is {text:?}, which is not an RFC3339 timestamp: {error}"
                        ),
                    )
                })?;
                CompiledWaitDelay::Timestamp(CompiledWaitTimestamp::Literal(instant.timestamp()))
            }
            WaitDelay::Timestamp(WaitTimestamp::Expr(expression)) => {
                CompiledWaitDelay::Timestamp(CompiledWaitTimestamp::Expr(expression.clone()))
            }
        };
        Ok(CompiledWaitState {
            output: wait.output.clone(),
            assign: wait.assign.clone(),
            transition: resolve_transition(&wait.transition, name, path, table, states)?,
            delay,
        })
    }

    fn compile_task(
        &self,
        task: &TaskState,
        name: &str,
        path: &StatePath,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledTaskState, CompileError> {
        let timeout_seconds = compile_task_timeout(&task.timeout_seconds, name, path)?;
        let heartbeat_seconds =
            compile_task_heartbeat(&task.heartbeat_seconds, &task.timeout_seconds, name, path)?;
        Ok(CompiledTaskState {
            output: task.output.clone(),
            assign: task.assign.clone(),
            transition: resolve_transition(&task.transition, name, path, table, states)?,
            arguments: task.arguments.clone(),
            resource: task.resource.clone(),
            timeout_seconds,
            heartbeat_seconds,
            retry: compile_retries(&task.retry),
            catch: compile_catchers(&task.catch, name, path, table, states)?,
        })
    }

    fn compile_choice(
        &self,
        choice: &ChoiceState,
        name: &str,
        path: &StatePath,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledChoiceState, CompileError> {
        let default = choice
            .default
            .as_deref()
            .map(|target| resolve_target(target, name, path, table, states))
            .transpose()?;
        let mut choices = Vec::with_capacity(choice.choices.len());
        for (index, rule) in choice.choices.iter().enumerate() {
            let condition = match &rule.condition {
                Some(ChoiceCondition::Bool(condition)) => CompiledChoiceCondition::Bool(*condition),
                Some(ChoiceCondition::Expr(expression)) => {
                    CompiledChoiceCondition::Expr(expression.clone())
                }
                None => {
                    return Err(CompileError::new(
                        path.clone(),
                        format!("the rule {index} of the state {name:?} declares no Condition"),
                    ));
                }
            };
            choices.push(CompiledChoiceRule {
                condition,
                next: resolve_target(&rule.next, name, path, table, states)?,
                assign: rule.assign.clone(),
                output: rule.output.clone(),
            });
        }
        Ok(CompiledChoiceState {
            output: choice.output.clone(),
            assign: choice.assign.clone(),
            default,
            choices,
        })
    }

    fn compile_map(
        &mut self,
        map: &MapState,
        name: &str,
        path: &StatePath,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledMapState, CompileError> {
        let Some(processor) = &map.item_processor else {
            return Err(CompileError::new(
                path.clone(),
                format!("the Map state {name:?} defines no ItemProcessor"),
            ));
        };
        if !processor.states.contains_key(&processor.start_at) {
            return Err(CompileError::new(
                path.clone(),
                format!(
                    "the ItemProcessor of the Map state {name:?} starts at {:?}, which it does not define",
                    processor.start_at
                ),
            ));
        }
        let processor_table = path.item_processor();
        self.compile_scope(&processor_table, &processor.states)?;
        let max_concurrency = match map.max_concurrency() {
            IntOrExpr::Int(limit) => CompiledMapMaxConcurrency::Literal(limit),
            IntOrExpr::Expr(expression) => CompiledMapMaxConcurrency::Expr(expression),
        };
        Ok(CompiledMapState {
            output: map.output.clone(),
            assign: map.assign.clone(),
            transition: resolve_transition(&map.transition, name, path, table, states)?,
            item_processor: processor_table.state(&processor.start_at),
            items: map.items.clone(),
            item_selector: map.item_selector.clone(),
            max_concurrency,
            tolerated_failure_count: map.tolerated_failure_count.clone(),
            tolerated_failure_percentage: map.tolerated_failure_percentage.clone(),
            retry: compile_retries(&map.retry),
            catch: compile_catchers(&map.catch, name, path, table, states)?,
        })
    }

    fn compile_parallel(
        &mut self,
        parallel: &ParallelState,
        name: &str,
        path: &StatePath,
        table: &StatePath,
        states: &HashMap<String, State>,
    ) -> Result<CompiledParallelState, CompileError> {
        if parallel.branches.is_empty() {
            return Err(CompileError::new(
                path.clone(),
                format!("the Parallel state {name:?} defines no branch"),
            ));
        }
        let mut branches = Vec::with_capacity(parallel.branches.len());
        for (index, branch) in parallel.branches.iter().enumerate() {
            if !branch.states.contains_key(&branch.start_at) {
                return Err(CompileError::new(
                    path.clone(),
                    format!(
                        "the branch {index} of the Parallel state {name:?} starts at {:?}, which it does not define",
                        branch.start_at
                    ),
                ));
            }
            let branch_table = path.branch(index);
            self.compile_scope(&branch_table, &branch.states)?;
            branches.push(branch_table.state(&branch.start_at));
        }
        Ok(CompiledParallelState {
            output: parallel.output.clone(),
            assign: parallel.assign.clone(),
            transition: resolve_transition(&parallel.transition, name, path, table, states)?,
            branches,
            arguments: parallel.arguments.clone(),
            retry: compile_retries(&parallel.retry),
            catch: compile_catchers(&parallel.catch, name, path, table, states)?,
        })
    }
}

fn resolve_transition(
    transition: &Transition,
    name: &str,
    path: &StatePath,
    table: &StatePath,
    states: &HashMap<String, State>,
) -> Result<CompiledTransition, CompileError> {
    match transition {
        Transition::Next(target) => Ok(CompiledTransition::Next(resolve_target(
            target, name, path, table, states,
        )?)),
        Transition::End => Ok(CompiledTransition::End),
    }
}

fn resolve_target(
    target: &str,
    name: &str,
    path: &StatePath,
    table: &StatePath,
    states: &HashMap<String, State>,
) -> Result<StatePath, CompileError> {
    if states.contains_key(target) {
        Ok(table.state(target))
    } else {
        Err(CompileError::new(
            path.clone(),
            format!("the state {name:?} goes to {target:?}, which is not defined"),
        ))
    }
}

fn compile_catchers(
    catchers: &Option<Vec<Catcher>>,
    name: &str,
    path: &StatePath,
    table: &StatePath,
    states: &HashMap<String, State>,
) -> Result<Vec<CompiledCatcher>, CompileError> {
    catchers
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|catcher| {
            Ok(CompiledCatcher {
                error_equals: catcher.error_equals.clone(),
                next: resolve_target(&catcher.next, name, path, table, states)?,
                assign: catcher.assign.clone(),
                output: catcher.output.clone(),
            })
        })
        .collect()
}

fn compile_retries(retries: &Option<Vec<Retrier>>) -> Vec<CompiledRetrier> {
    retries
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|retrier| CompiledRetrier {
            error_equals: retrier.error_equals.clone(),
            interval_seconds: retrier.interval_seconds(),
            max_attempts: retrier.max_attempts(),
            backoff_rate: retrier.backoff_rate.clone().unwrap_or_else(|| {
                serde_json::Number::from_f64(2.0).expect("2.0 is representable")
            }),
            max_delay_seconds: retrier.max_delay_seconds,
            jitter_strategy: retrier.jitter_strategy.clone(),
        })
        .collect()
}

fn compile_task_timeout(
    timeout: &Option<TaskTimeoutSeconds>,
    name: &str,
    path: &StatePath,
) -> Result<Option<CompiledTaskTimeoutSeconds>, CompileError> {
    let Some(timeout) = timeout else {
        return Ok(None);
    };
    match timeout {
        IntOrExpr::Int(seconds) => {
            if !(1..=MAX_TIMEOUT_SECONDS).contains(seconds) {
                return Err(CompileError::new(
                    path.clone(),
                    format!(
                        "the TimeoutSeconds of {name:?} is {seconds}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
                    ),
                ));
            }
            Ok(Some(CompiledTaskTimeoutSeconds::Literal(*seconds)))
        }
        IntOrExpr::Expr(expression) => {
            Ok(Some(CompiledTaskTimeoutSeconds::Expr(expression.clone())))
        }
    }
}

fn compile_task_heartbeat(
    heartbeat: &Option<TaskHeartbeatSeconds>,
    timeout: &Option<TaskTimeoutSeconds>,
    name: &str,
    path: &StatePath,
) -> Result<Option<CompiledTaskHeartbeatSeconds>, CompileError> {
    let Some(heartbeat) = heartbeat else {
        return Ok(None);
    };
    match heartbeat {
        IntOrExpr::Int(seconds) => {
            if !(1..=MAX_TIMEOUT_SECONDS).contains(seconds) {
                return Err(CompileError::new(
                    path.clone(),
                    format!(
                        "the HeartbeatSeconds of {name:?} is {seconds}, which is not a positive integer no greater than {MAX_TIMEOUT_SECONDS}"
                    ),
                ));
            }
            if let Some(TaskTimeoutSeconds::Int(timeout)) = timeout
                && seconds >= timeout
            {
                return Err(CompileError::new(
                    path.clone(),
                    format!(
                        "the HeartbeatSeconds of {name:?} is {seconds}, which is not less than its TimeoutSeconds {timeout}"
                    ),
                ));
            }
            Ok(Some(CompiledTaskHeartbeatSeconds::Literal(*seconds)))
        }
        IntOrExpr::Expr(expression) => {
            Ok(Some(CompiledTaskHeartbeatSeconds::Expr(expression.clone())))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CompiledChoiceCondition, CompiledWaitSeconds, CompiledWaitTimestamp};

    fn compile(definition: &str) -> Result<CompiledStateMachine, CompileError> {
        serde_json::from_str::<StateMachine>(definition)
            .expect("the fixture is a valid raw machine")
            .compile()
    }

    #[test]
    fn transitions_resolve_to_full_paths_and_nested_scopes_flatten() {
        let compiled = compile(
            r#"{
              "StartAt": "Init",
              "TimeoutSeconds": 30,
              "States": {
                "Init": {
                  "Type": "Task",
                  "Resource": "work",
                  "TimeoutSeconds": 10,
                  "Retry": [{"ErrorEquals": ["E"]}],
                  "Catch": [{"ErrorEquals": ["E"], "Next": "Fan"}],
                  "Next": "Fan"
                },
                "Fan": {
                  "Type": "Parallel",
                  "Branches": [
                    {"StartAt": "B", "States": {"B": {"Type": "Pass", "End": true}}},
                    {"StartAt": "B", "States": {"B": {"Type": "Pass", "Next": "C"}, "C": {"Type": "Pass", "End": true}}}
                  ],
                  "Next": "Items"
                },
                "Items": {
                  "Type": "Map",
                  "ItemProcessor": {
                    "StartAt": "Work",
                    "States": {
                      "Work": {"Type": "Succeed"}
                    }
                  },
                  "End": true
                }
              }
            }"#,
        )
        .expect("the fixture compiles");

        assert_eq!(compiled.start_at, StatePath::root().state("Init"));
        assert_eq!(compiled.timeout_seconds, Some(30));
        let init_path = StatePath::root().state("Init");
        let fan_path = StatePath::root().state("Fan");
        let CompiledState::Task(init) = &compiled.states[&init_path] else {
            panic!("Init is a Task");
        };
        assert_eq!(init.transition, CompiledTransition::Next(fan_path.clone()));
        assert_eq!(init.retry.len(), 1);
        assert_eq!(init.retry[0].interval_seconds, 1);
        assert_eq!(init.retry[0].max_attempts, 3);
        assert_eq!(init.catch[0].next, fan_path);

        let CompiledState::Parallel(fan) = &compiled.states[&fan_path] else {
            panic!("Fan is a Parallel");
        };
        let branch0 = fan_path.branch(0).state("B");
        let branch1 = fan_path.branch(1).state("B");
        assert_eq!(fan.branches, vec![branch0.clone(), branch1.clone()]);
        assert_eq!(
            fan.transition,
            CompiledTransition::Next(StatePath::root().state("Items"))
        );
        let CompiledState::Pass(branch1_b) = &compiled.states[&branch1] else {
            panic!("branch 1 B is a Pass");
        };
        assert_eq!(
            branch1_b.transition,
            CompiledTransition::Next(fan_path.branch(1).state("C"))
        );
        assert!(compiled.states.contains_key(&fan_path.branch(1).state("C")));

        let items_path = StatePath::root().state("Items");
        let CompiledState::Map(items) = &compiled.states[&items_path] else {
            panic!("Items is a Map");
        };
        let processor = items_path.item_processor().state("Work");
        assert_eq!(items.item_processor, processor);
        assert!(compiled.states.contains_key(&processor));
        assert_eq!(compiled.states.len(), 7);
    }

    #[test]
    fn a_map_item_selector_is_compiled_and_older_compiled_maps_read_as_none() {
        let compiled = compile(
            r#"{
              "StartAt": "M",
              "States": {
                "M": {
                  "Type": "Map",
                  "ItemSelector": {"sku": "{% $states.context.Map.Item.Value.sku %}"},
                  "ItemProcessor": {
                    "StartAt": "W",
                    "States": {"W": {"Type": "Pass", "End": true}}
                  },
                  "End": true
                }
              }
            }"#,
        )
        .expect("ItemSelector is supported");
        let map_path = StatePath::root().state("M");
        let CompiledState::Map(map) = &compiled.states[&map_path] else {
            panic!("M is a Map");
        };
        assert_eq!(
            map.item_selector,
            Some(serde_json::json!({
                "sku": "{% $states.context.Map.Item.Value.sku %}"
            }))
        );

        let mut older = serde_json::to_value(map).expect("the compiled map encodes");
        older
            .as_object_mut()
            .expect("a compiled map is an object")
            .remove("item_selector");
        let restored: CompiledMapState =
            serde_json::from_value(older).expect("a compiled map without ItemSelector reads");
        assert_eq!(restored.item_selector, None);
    }

    /// MaxConcurrency is preserved as a literal or expression; a compiled map from before the field existed
    /// reads as unlimited.
    #[test]
    fn max_concurrency_is_compiled_and_older_compiled_maps_default_to_unlimited() {
        let compiled = compile(
            r#"{
              "StartAt": "M",
              "States": {
                "M": {
                  "Type": "Map",
                  "MaxConcurrency": "{% $states.input.limit %}",
                  "ItemProcessor": {
                    "StartAt": "W",
                    "States": {"W": {"Type": "Pass", "End": true}}
                  },
                  "End": true
                }
              }
            }"#,
        )
        .expect("MaxConcurrency is supported");
        let map_path = StatePath::root().state("M");
        let CompiledState::Map(map) = &compiled.states[&map_path] else {
            panic!("M is a Map");
        };
        assert_eq!(
            map.max_concurrency,
            CompiledMapMaxConcurrency::Expr(
                JsonataExpr::new("{% $states.input.limit %}").expect("the expression is wrapped")
            )
        );

        let mut older = serde_json::to_value(map).expect("the compiled map encodes");
        older
            .as_object_mut()
            .expect("a compiled map is an object")
            .remove("max_concurrency");
        let restored: CompiledMapState =
            serde_json::from_value(older).expect("a compiled map without MaxConcurrency reads");
        assert_eq!(
            restored.max_concurrency,
            CompiledMapMaxConcurrency::Literal(0)
        );

        let compiled = compile(
            r#"{
              "StartAt": "M",
              "States": {
                "M": {
                  "Type": "Map",
                  "MaxConcurrency": 3,
                  "ItemProcessor": {
                    "StartAt": "W",
                    "States": {"W": {"Type": "Pass", "End": true}}
                  },
                  "End": true
                }
              }
            }"#,
        )
        .expect("a literal MaxConcurrency is supported");
        let CompiledState::Map(map) = &compiled.states[&StatePath::root().state("M")] else {
            panic!("M is a Map");
        };
        assert_eq!(map.max_concurrency, CompiledMapMaxConcurrency::Literal(3));
    }

    #[test]
    fn choice_resolves_each_target_in_its_own_scope_and_requires_conditions() {
        let compiled = compile(
            r#"{
              "StartAt": "Choose",
              "States": {
                "Choose": {
                  "Type": "Choice",
                  "Default": "No",
                  "Choices": [
                    {"Condition": true, "Next": "Yes"},
                    {"Condition": "{% $states.input.flag %}", "Next": "No"}
                  ]
                },
                "Yes": {"Type": "Succeed"},
                "No": {"Type": "Fail"}
              }
            }"#,
        )
        .expect("the fixture compiles");
        let choose_path = StatePath::root().state("Choose");
        let CompiledState::Choice(choice) = &compiled.states[&choose_path] else {
            panic!("Choose is a Choice");
        };
        assert_eq!(choice.default, Some(StatePath::root().state("No")));
        assert_eq!(choice.choices[0].next, StatePath::root().state("Yes"));
        assert_eq!(
            choice.choices[0].condition,
            CompiledChoiceCondition::Bool(true)
        );
        assert!(matches!(
            choice.choices[1].condition,
            CompiledChoiceCondition::Expr(_)
        ));

        let error = compile(
            r#"{
              "StartAt": "Choose",
              "States": {"Choose": {"Type": "Choice", "Choices": [{"Next": "No"}]}, "No": {"Type": "Succeed"}}
            }"#,
        )
        .expect_err("a rule without a Condition is refused");
        assert!(error.message().contains("declares no Condition"), "{error}");
    }

    #[test]
    fn targets_must_exist_and_stay_in_the_same_states_table() {
        let error = compile(
            r#"{
              "StartAt": "Outer",
              "States": {
                "Outer": {"Type": "Pass", "Next": "Ghost"},
                "Fan": {
                  "Type": "Parallel",
                  "Branches": [{"StartAt": "Inner", "States": {"Inner": {"Type": "Pass", "Next": "Outer"}}}],
                  "Next": "Outer"
                }
              }
            }"#,
        )
        .expect_err("a branch cannot transition to an outer state");
        assert!(error.message().contains("Ghost") || error.message().contains("Outer"));
        assert!(
            error.path().to_string().contains("/States/Fan"),
            "{error:?}"
        );

        let ghost = compile(
            r#"{"StartAt": "Outer", "States": {"Outer": {"Type": "Pass", "Next": "Ghost"}}}"#,
        )
        .expect_err("a missing target is refused");
        assert!(ghost.message().contains("Ghost"), "{ghost}");
        assert!(ghost.message().contains("which is not defined"), "{ghost}");
    }

    #[test]
    fn start_at_targets_and_container_entries_are_validated() {
        let missing_start =
            compile(r#"{"StartAt": "Nope", "States": {}}"#).expect_err("StartAt must name a state");
        assert!(
            missing_start.message().contains("Nope")
                && missing_start.message().contains("not defined"),
            "{missing_start}"
        );

        let no_processor =
            compile(r#"{"StartAt": "M", "States": {"M": {"Type": "Map", "End": true}}}"#)
                .expect_err("a Map needs an ItemProcessor");
        assert!(
            no_processor.message().contains("ItemProcessor"),
            "{no_processor}"
        );

        let bad_processor_start = compile(
            r#"{"StartAt": "M", "States": {"M": {"Type": "Map", "ItemProcessor": {"StartAt": "Nope", "States": {}}, "End": true}}}"#,
        )
        .expect_err("the ItemProcessor start must exist");
        assert!(
            bad_processor_start.message().contains("ItemProcessor")
                && bad_processor_start.message().contains("Nope"),
            "{bad_processor_start}"
        );

        let no_branch = compile(
            r#"{"StartAt": "P", "States": {"P": {"Type": "Parallel", "Branches": [], "End": true}}}"#,
        )
        .expect_err("a Parallel needs a branch");
        assert!(no_branch.message().contains("no branch"), "{no_branch}");

        let bad_branch_start = compile(
            r#"{"StartAt": "P", "States": {"P": {"Type": "Parallel", "Branches": [{"StartAt": "Nope", "States": {}}], "End": true}}}"#,
        )
        .expect_err("a branch start must exist");
        assert!(
            bad_branch_start.message().contains("Nope")
                && bad_branch_start.message().contains("branch 0"),
            "{bad_branch_start}"
        );
    }

    #[test]
    fn tolerated_failure_fields_compile_and_older_compiled_maps_omit_them() {
        let compiled = compile(
            r#"{
              "StartAt": "M",
              "States": {
                "M": {
                  "Type": "Map",
                  "ToleratedFailureCount": "{% $states.input.failures %}",
                  "ToleratedFailurePercentage": 12.5,
                  "ItemProcessor": {
                    "StartAt": "W",
                    "States": {"W": {"Type": "Pass", "End": true}}
                  },
                  "End": true
                }
              }
            }"#,
        )
        .expect("the tolerated failure thresholds compile");
        let CompiledState::Map(map) = &compiled.states[&StatePath::root().state("M")] else {
            panic!("M is a Map");
        };
        assert_eq!(
            map.tolerated_failure_count,
            Some(IntOrExpr::Expr(
                JsonataExpr::new("{% $states.input.failures %}")
                    .expect("the expression is wrapped")
            ))
        );
        assert_eq!(
            map.tolerated_failure_percentage,
            Some(MapToleratedFailurePercentage::Number(
                serde_json::Number::from_f64(12.5).expect("12.5 is representable")
            ))
        );

        let mut older = serde_json::to_value(map).expect("the compiled map encodes");
        let older = older.as_object_mut().expect("a compiled map is an object");
        older.remove("tolerated_failure_count");
        older.remove("tolerated_failure_percentage");
        let restored: CompiledMapState =
            serde_json::from_value(serde_json::Value::Object(older.clone()))
                .expect("an older compiled map reads");
        assert_eq!(restored.tolerated_failure_count, None);
        assert_eq!(restored.tolerated_failure_percentage, None);
    }

    #[test]
    fn a_state_machine_timeout_is_compiled_and_validated() {
        let compiled = compile(
            r#"{"StartAt": "P", "TimeoutSeconds": 30, "States": {"P": {"Type": "Pass", "End": true}}}"#,
        )
        .expect("a positive state machine timeout compiles");
        assert_eq!(compiled.timeout_seconds, Some(30));

        for seconds in [0, -1, MAX_TIMEOUT_SECONDS + 1] {
            let error = compile(&format!(
                r#"{{"StartAt": "P", "TimeoutSeconds": {seconds}, "States": {{"P": {{"Type": "Pass", "End": true}}}}}}"#
            ))
            .expect_err("a timeout outside the positive range is refused");
            assert!(
                error
                    .message()
                    .contains("not a positive integer no greater than 99999999"),
                "{error}"
            );
        }
    }

    #[test]
    fn literal_ranges_are_checked_at_compile_time() {
        let seconds = compile(
            r#"{"StartAt": "W", "States": {"W": {"Type": "Wait", "Seconds": -1, "End": true}}}"#,
        )
        .expect_err("negative Wait Seconds is refused");
        assert!(
            seconds
                .message()
                .contains("not an integer from 0 to 99999999"),
            "{seconds}"
        );

        let timestamp = compile(
            r#"{"StartAt": "W", "States": {"W": {"Type": "Wait", "Timestamp": "tomorrow", "End": true}}}"#,
        )
        .expect_err("a bad literal Timestamp is refused");
        assert!(
            timestamp.message().contains("not an RFC3339 timestamp"),
            "{timestamp}"
        );

        let timeout = compile(
            r#"{"StartAt": "T", "States": {"T": {"Type": "Task", "Resource": "r", "TimeoutSeconds": 0, "End": true}}}"#,
        )
        .expect_err("a non-positive task timeout is refused");
        assert!(
            timeout
                .message()
                .contains("not a positive integer no greater than 99999999"),
            "{timeout}"
        );

        let heartbeat = compile(
            r#"{"StartAt": "T", "States": {"T": {"Type": "Task", "Resource": "r", "HeartbeatSeconds": 0, "End": true}}}"#,
        )
        .expect_err("a non-positive task heartbeat is refused");
        assert!(
            heartbeat
                .message()
                .contains("not a positive integer no greater than 99999999"),
            "{heartbeat}"
        );

        let heartbeat = compile(
            r#"{"StartAt": "T", "States": {"T": {"Type": "Task", "Resource": "r", "TimeoutSeconds": 10, "HeartbeatSeconds": 10, "End": true}}}"#,
        )
        .expect_err("a heartbeat not shorter than the timeout is refused");
        assert!(
            heartbeat
                .message()
                .contains("not less than its TimeoutSeconds"),
            "{heartbeat}"
        );
    }

    #[test]
    fn a_task_heartbeat_is_compiled_and_can_be_shorter_than_a_literal_timeout() {
        let compiled = compile(
            r#"{"StartAt": "T", "States": {"T": {
                "Type": "Task", "Resource": "r",
                "TimeoutSeconds": 30, "HeartbeatSeconds": 10,
                "End": true
            }}}"#,
        )
        .expect("a heartbeat shorter than the timeout compiles");
        let CompiledState::Task(task) = &compiled.states[&StatePath::root().state("T")] else {
            panic!("T is a Task");
        };
        assert_eq!(
            task.heartbeat_seconds,
            Some(CompiledTaskHeartbeatSeconds::Literal(10))
        );

        let compiled = compile(
            r#"{"StartAt": "T", "States": {"T": {
                "Type": "Task", "Resource": "r",
                "HeartbeatSeconds": "{% $states.input.heartbeat %}",
                "End": true
            }}}"#,
        )
        .expect("a heartbeat expression compiles");
        let CompiledState::Task(task) = &compiled.states[&StatePath::root().state("T")] else {
            panic!("T is a Task");
        };
        assert!(matches!(
            task.heartbeat_seconds,
            Some(CompiledTaskHeartbeatSeconds::Expr(_))
        ));
    }

    #[test]
    fn wait_literals_are_folded_and_compiled_machines_round_trip() {
        let compiled = compile(
            r#"{
              "StartAt": "W",
              "States": {
                "W": {"Type": "Wait", "Timestamp": "1970-01-01T00:01:40Z", "End": true},
                "V": {"Type": "Wait", "Seconds": 3, "End": true}
              }
            }"#,
        )
        .expect("the fixture compiles");
        let w = StatePath::root().state("W");
        let v = StatePath::root().state("V");
        let CompiledState::Wait(wait_w) = &compiled.states[&w] else {
            panic!("W is a Wait");
        };
        assert_eq!(
            wait_w.delay,
            CompiledWaitDelay::Timestamp(CompiledWaitTimestamp::Literal(100))
        );
        let CompiledState::Wait(wait_v) = &compiled.states[&v] else {
            panic!("V is a Wait");
        };
        assert_eq!(
            wait_v.delay,
            CompiledWaitDelay::Seconds(CompiledWaitSeconds::Literal(3))
        );

        let encoded = serde_json::to_string(&compiled).expect("the compiled machine encodes");
        let decoded: CompiledStateMachine =
            serde_json::from_str(&encoded).expect("the compiled machine decodes");
        assert_eq!(compiled, decoded);
    }
}
