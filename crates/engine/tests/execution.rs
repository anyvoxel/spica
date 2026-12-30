//! An Execution goes from a request to a row through the whole chain, so these tests drive the engine the
//! way a caller does — ask, then read — instead of reaching into the runtime.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use spica_engine::{
    ActivityState, ChangeKind, Completion, Continuation, Ending, EngineBuilder, ExecutionError,
    ExecutionState, JobClaim, JobState, LogStream, Object, ObjectUid,
};
use spica_protocol::{ActivityRuntime, TerminationCode};

use spica_testing::{
    ActivityLookup, activity_until, engine, execution_gone, execution_until, flow_once_at,
    job_until, log_events, open_log, open_storage, read_event,
};

/// A Pass that ends the run and passes its input through: an Execution of it hands its input to the
/// Activity and reads that same input back as the run's output.
const INITIAL: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#;

/// A Pass whose literal `Output` replaces whatever the run was started with.
const LITERAL: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Output":{"total":3},"End":true}}}"#;

/// A definition whose `Output` projects a field from the run's input with JSONata.
const JSONATA: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Output":{"total":"{% $states.input.order %}"},"End":true}}}"#;

/// A Task that hands its request to the worker pool and ends the run with what the worker reports.
const TASK_STATE: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Task","Resource":"take-orders","End":true}}}"#;

/// A Task that retries once after one second through the same Job row.
const TASK_RETRY: &str = r#"{"StartAt":"Init","States":{"Init":{
    "Type":"Task",
    "Resource":"take-orders",
    "Retry":[{"ErrorEquals":["States.ALL"],"IntervalSeconds":1,"MaxAttempts":1}],
    "End":true
}}}"#;

/// A Task whose claim is held only for one second without a renewal.
const TASK_HEARTBEAT: &str = r#"{"StartAt":"Init","States":{"Init":{
    "Type":"Task",
    "Resource":"take-orders",
    "HeartbeatSeconds":1,
    "End":true
}}}"#;

/// A Task whose claim is held for two seconds, long enough to renew across a full window without
/// depending on where in the second the claim landed.
const TASK_LONG_HEARTBEAT: &str = r#"{"StartAt":"Init","States":{"Init":{
    "Type":"Task",
    "Resource":"take-orders",
    "HeartbeatSeconds":2,
    "End":true
}}}"#;

/// A Task whose attempt fails after one second even when a worker holds it.
const TASK_TIMEOUT: &str = r#"{"StartAt":"Init","States":{"Init":{
    "Type":"Task",
    "Resource":"take-orders",
    "TimeoutSeconds":1,
    "End":true
}}}"#;

/// A Wait that suspends for one second before continuing to an After state that reads both its output and
/// the variable it assigned.
const WAIT_WITH_NEXT: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Wait","Seconds":1,
        "Output":{"order":"{% $states.input.order %}"},
        "Assign":{"memo":"waited"},
        "Next":"After"},
    "After":{"Type":"Pass","Output":{
        "order":"{% $states.input.order %}",
        "memo":"{% $memo %}"
    },"End":true}
}}"#;

/// A Wait whose zero-second delay completes without suspending and replaces its input with a literal output.
const WAIT_ZERO: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":0,"Output":{"waited":true},"End":true}}}"#;

/// A Wait whose delay is a JSONata expression reading the input.
const WAIT_EXPRESSION: &str = r#"{"StartAt":"Init","States":{"Init":{
    "Type":"Wait",
    "Seconds":"{% $states.input.delay %}",
    "End":true
}}}"#;

/// A Wait long enough to observe and cancel while it is suspended.
const WAIT_LONG: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":60,"End":true}}}"#;

/// A state machine whose run outlives its one-second timeout while waiting.
const EXECUTION_TIMEOUT: &str = r#"{"StartAt":"Init","TimeoutSeconds":1,"States":{"Init":{"Type":"Wait","Seconds":60,"End":true}}}"#;

/// A state machine whose two-second timeout is still ahead when a restart happens while it waits.
const EXECUTION_TIMEOUT_ACROSS_RESTART: &str = r#"{"StartAt":"Init","TimeoutSeconds":2,"States":{"Init":{"Type":"Wait","Seconds":60,"End":true}}}"#;

/// A Wait long enough for a restart to happen while its deadline is still ahead.
const WAIT_ACROSS_RESTART: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Wait","Seconds":2,"End":true}}}"#;

/// A `Succeed` that ends the run without its own `Output`: the input it entered with is the run's
/// output.
const SUCCEED_STATE: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Succeed"}}}"#;

/// A definition whose `Succeed` projects a field from the run's input with JSONata before ending it.
const SUCCEED_JSONATA: &str = r#"{"StartAt":"Init","States":{"Init":{"Type":"Succeed","Output":{"total":"{% $states.input.order %}"}}}}"#;

/// A `Choice` whose rules are both satisfied: the first rule's target must run, and the second's must not.
const CHOICE_FIRST_MATCH: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Choice","Choices":[
        {"Condition":"{% $states.input.order = 'a' %}","Next":"First"},
        {"Condition":true,"Next":"Second"}
    ]},
    "First":{"Type":"Succeed","Output":{"path":"first"}},
    "Second":{"Type":"Succeed","Output":{"path":"second"}}
}}"#;

/// A `Choice` whose matched rule assigns a variable, while the state-level `Assign` must stay unread.
const CHOICE_RULE_ASSIGN: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Choice",
        "Choices":[{"Condition":true,"Assign":{"discount":20},"Next":"Done"}],
        "Assign":{"discount":0}},
    "Done":{"Type":"Succeed","Output":{"discount":"{% $discount %}"}}
}}"#;

/// A `Choice` whose matched rule declares no `Output`: the input passes through, and the state-level
/// `Output` must stay unread.
const CHOICE_RULE_NO_OUTPUT: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Choice",
        "Choices":[{"Condition":true,"Next":"Done"}],
        "Output":{"chosen":"state"}},
    "Done":{"Type":"Succeed"}
}}"#;

/// A `Choice` no rule matches: the state-level `Assign`/`Output` apply on the way to the `Default`.
const CHOICE_DEFAULT: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Choice",
        "Choices":[{"Condition":false,"Next":"Never"}],
        "Default":"Fallback",
        "Output":{"chosen":"default"},
        "Assign":{"memo":"d"}},
    "Never":{"Type":"Succeed"},
    "Fallback":{"Type":"Succeed","Output":{
        "memo":"{% $memo %}","chosen":"{% $states.input.chosen %}"
    }}
}}"#;

/// A `Choice` no rule matches and with no `Default`: the run fails as `States.NoChoiceMatched`.
const CHOICE_NO_MATCH: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Choice","Choices":[{"Condition":false,"Next":"Never"}]},
    "Never":{"Type":"Succeed"}
}}"#;

/// A `Choice` rule whose condition evaluates to a string rather than a boolean.
const CHOICE_NON_BOOLEAN: &str = r#"{"StartAt":"Init","States":{
    "Init":{"Type":"Choice","Choices":[
        {"Condition":"{% $states.input.order %}","Next":"Never"}
    ]},
    "Never":{"Type":"Succeed"}
}}"#;

/// A `Fail` that ends the run without touching the data: the error and cause are what the caller reads.
const FAIL_STATE: &str = r#"{"StartAt":"Init","States":{"Init":{
    "Type":"Fail","Error":"ErrorA","Cause":"Invalid response."
}}}"#;

/// A `Map` whose `ItemProcessor` is a Pass: each item comes back as the result at its own position.
const MAP_ITEMS: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
        "End":true}
}}"#;

/// A `Map` whose `ItemProcessor` always fails: an item's failure is the run's failure when none is
/// tolerated.
const MAP_ITEM_FAILS: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "ItemProcessor":{"StartAt":"Work","States":{"Work":{
            "Type":"Fail","Error":"Boom","Cause":"the item was rejected"
        }}},
        "End":true}
}}"#;

/// A `Map` whose items and tolerated failure count come from its input; an item named `"bad"` fails.
const MAP_TOLERATED_FAILURES: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "Items":"{% $states.input.items %}",
        "ToleratedFailureCount":"{% $states.input.allowed %}",
        "ItemProcessor":{"StartAt":"Work","States":{
            "Work":{"Type":"Choice",
                "Choices":[{"Condition":"{% $states.input = 'bad' %}","Next":"Bad"}],
                "Default":"Ok"},
            "Bad":{"Type":"Fail","Error":"Boom","Cause":"the item was rejected"},
            "Ok":{"Type":"Pass","End":true}
        }},
        "End":true}
}}"#;

/// A bounded `Map` whose `"bad"` item takes a second to fail while the other item waits a minute; once
/// the failure exceeds the zero tolerance, `Completing` must terminate the waiting item promptly.
const MAP_TOLERATED_FAILURE_WAIT: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "Items":["bad","long"],
        "MaxConcurrency":2,
        "ToleratedFailureCount":0,
        "ItemProcessor":{"StartAt":"Work","States":{
            "Work":{"Type":"Choice",
                "Choices":[{"Condition":"{% $states.input = 'bad' %}","Next":"BadWait"}],
                "Default":"Wait"},
            "BadWait":{"Type":"Wait","Seconds":1,"Next":"Bad"},
            "Bad":{"Type":"Fail","Error":"Boom","Cause":"the item was rejected"},
            "Wait":{"Type":"Wait","Seconds":60,"End":true}
        }},
        "End":true}
}}"#;

/// A `Map` whose ItemSelector builds each item's input from the Map input, item context and index.
const MAP_ITEM_SELECTOR: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "Items":"{% $states.input.items %}",
        "ItemSelector":{
            "orderId":"{% $states.input.orderId %}",
            "index":"{% $states.context.Map.Item.Index %}",
            "sku":"{% $states.context.Map.Item.Value.sku %}"
        },
        "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
        "End":true}
}}"#;

/// A `Map` whose concurrency limit and items both come from its input.
const MAP_MAX_CONCURRENCY: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "Items":"{% $states.input.items %}",
        "MaxConcurrency":"{% $states.input.limit %}",
        "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Pass","End":true}}},
        "End":true}
}}"#;

/// A bounded `Map` whose item processor waits long enough for a test to observe how many items run at
/// once.
const MAP_BOUNDED_WAIT: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map",
        "Items":["a","b","c"],
        "MaxConcurrency":2,
        "ItemProcessor":{"StartAt":"Work","States":{"Work":{"Type":"Wait","Seconds":60,"End":true}}},
        "End":true}
}}"#;

/// A `Parallel` whose two branches each transform their input: the run ends with both results in branch
/// order.
const PARALLEL_BRANCHES: &str = r#"{"StartAt":"Fan","States":{
    "Fan":{"Type":"Parallel","Branches":[
        {"StartAt":"A","States":{"A":{"Type":"Pass",
            "Output":{"branch":"a","order":"{% $states.input.order %}"},"End":true}}},
        {"StartAt":"B","States":{"B":{"Type":"Pass",
            "Output":{"branch":"b","order":"{% $states.input.order %}"},"End":true}}}
    ],"End":true}
}}"#;

/// A `Parallel` whose second branch always fails: any branch's failure is the run's failure.
const PARALLEL_BRANCH_FAILS: &str = r#"{"StartAt":"Fan","States":{
    "Fan":{"Type":"Parallel","Branches":[
        {"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}},
        {"StartAt":"B","States":{"B":{"Type":"Fail","Error":"Boom","Cause":"the branch was rejected"}}}
    ],"End":true}
}}"#;

/// How many Created entries for `run-1` the log carries. The run's own progress adds Modified entries, so
/// counting the whole log would measure the runtime rather than the request under test.
async fn run_creations(logstream: &Arc<dyn LogStream>) -> usize {
    log_events(logstream)
        .await
        .into_iter()
        .filter(|event| {
            event.kind == ChangeKind::Created
                && matches!(
                    &event.object,
                    Object::Execution(execution) if execution.meta.name.as_str() == "run-1"
                )
        })
        .count()
}

/// How many Deleted entries for one run, its frame and its Activities the log carries: one per object, and
/// nothing more than once.
async fn deletions_of(logstream: &Arc<dyn LogStream>, execution: &str) -> (usize, usize, usize) {
    let mut executions = 0;
    let mut fibers = 0;
    let mut activities = 0;
    for event in log_events(logstream).await {
        if event.kind != ChangeKind::Deleted {
            continue;
        }
        match &event.object {
            Object::Execution(row) if row.meta.name.as_str() == execution => executions += 1,
            Object::Fiber(row) if row.meta.name.as_str() == execution => fibers += 1,
            Object::Activity(row)
                if row.meta.name.is_generated() && row.meta.name.base().as_str() == execution =>
            {
                activities += 1;
            }
            _ => {}
        }
    }
    (executions, fibers, activities)
}

/// An Execution names a version, not a flow: the version's owner already names its flow and pins that
/// incarnation, so the row itself carries only the version reference.
#[tokio::test]
async fn a_created_execution_names_the_version_it_runs() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    let created = engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");
    assert_eq!(created.status.state, ExecutionState::Running);
    assert_eq!(
        created.spec.input,
        json!({}),
        "without an input the run starts from ASL's default"
    );

    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded { output: json!({}) }),
        "the Pass passed the input through as its output"
    );
    assert_eq!(
        created.spec.flow_version.name().as_str(),
        "orders.v1",
        "without a version, the create pins the one the flow names"
    );
    assert_ne!(created.meta.uid, ObjectUid::from(0u128), "a uid was minted");

    let flow = engine
        .get_flow("orders")
        .await
        .expect("the read succeeds")
        .expect("orders was created");
    let version = engine
        .get_flow_version("orders", 1)
        .await
        .expect("the read succeeds")
        .expect("v1 was written with the flow");
    assert_eq!(
        created.spec.flow_version.uid(),
        version.meta.uid,
        "the row pins the version's own incarnation"
    );
    assert_eq!(
        version.meta.owner.uid(),
        flow.meta.uid,
        "the flow is reached through the version's owner"
    );

    let executions = engine.list_executions().await.expect("the read succeeds");
    assert_eq!(executions, [completed]);

    let activities = engine
        .list_activities("run-1")
        .await
        .expect("the read succeeds");
    assert_eq!(activities.len(), 1, "the run has one step");
    assert_eq!(
        activities[0].spec.execution,
        created.meta.reference(),
        "the step carries the run it belongs to"
    );
    assert!(
        engine
            .list_activities("ghost")
            .await
            .expect("the read succeeds")
            .is_empty(),
        "a name that names no run lists no step"
    );
    assert!(
        engine
            .list_activities("Not A Label")
            .await
            .expect("the read succeeds")
            .is_empty(),
        "a name that is no label lists no step"
    );
}

/// An explicit version is the one pinned even after the flow moves on: a caller re-running history asks
/// for that definition, not the newest one.
#[tokio::test]
async fn an_execution_pins_the_version_it_was_created_with() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    engine
        .publish_flow_version("orders", LITERAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 2).await;

    let latest = engine
        .create_execution("run-latest", "orders", None, None)
        .await
        .expect("the request is accepted");
    let pinned = engine
        .create_execution("run-pinned", "orders", Some(1), None)
        .await
        .expect("the request is accepted");

    assert_eq!(latest.spec.flow_version.name().as_str(), "orders.v2");
    assert_eq!(pinned.spec.flow_version.name().as_str(), "orders.v1");
    assert_ne!(
        latest.spec.flow_version.uid(),
        pinned.spec.flow_version.uid(),
        "each execution carries the version it actually runs"
    );

    let latest = execution_until(&engine, "run-latest", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        latest.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 3})
        }),
        "the latest run executes v2's definition"
    );
    let pinned = execution_until(&engine, "run-pinned", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        pinned.status.state,
        ExecutionState::Completed(Completion::Succeeded { output: json!({}) }),
        "the pinned run executes v1's definition, not the newest"
    );
}

/// A run carries its input to the first Activity and reads that Activity's output back, which is what
/// makes a Pass a run rather than a row.
#[tokio::test]
async fn a_run_hands_its_input_to_the_start_state_and_reads_its_output_back() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    let created = engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    assert_eq!(created.spec.input, json!({"order": "a"}));

    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"order": "a"})
        })
    );

    let activity = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the run activated its start state");
    let ActivityState::Completed { output, .. } = &activity.status.state else {
        panic!("the start state completed");
    };
    assert_eq!(
        activity.spec.state,
        spica_asl::StatePath::root().state("Init")
    );
    assert_eq!(activity.spec.input, json!({"order": "a"}));
    assert_eq!(output, &json!({"order": "a"}));
    let frame = engine
        .get_fiber("run-1")
        .await
        .expect("the read succeeds")
        .expect("the run opened its frame");
    let owner = &activity.meta.owner;
    assert_eq!(
        owner.uid(),
        frame.meta.uid,
        "the activity belongs to the frame that activated it"
    );
}

/// A literal `Output` replaces the input: the run's result is the Activity's, not the input echoed back.
#[tokio::test]
async fn a_literal_output_replaces_the_input() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", LITERAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 3})
        })
    );
}

/// A JSONata `Output` is evaluated against the run's input, and what it produces is the run's output.
#[tokio::test]
async fn a_jsonata_output_is_evaluated_by_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", JSONATA)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": "a"})
        })
    );
}

/// A `Succeed` ends the run successfully, and without an `Output` of its own it hands the input it
/// entered with back as the run's result.
#[tokio::test]
async fn a_succeed_state_ends_the_run_with_the_input_passed_through() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", SUCCEED_STATE)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"order": "a"})
        })
    );
    let activity = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the run activated its start state");
    let ActivityState::Completed {
        output,
        continuation,
        ..
    } = &activity.status.state
    else {
        panic!("the succeed state completed");
    };
    assert_eq!(output, &json!({"order": "a"}));
    assert_eq!(continuation, &Continuation::End(Ending::Succeed));
}

/// A JSONata `Output` on a `Succeed` is evaluated against the run's input, and what it produces is the
/// run's result.
#[tokio::test]
async fn a_succeed_output_is_evaluated_by_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", SUCCEED_JSONATA)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": "a"})
        })
    );
}

/// A `Succeed` is reachable like any other state: a `Pass` naming it as `Next` hands the run over, and it
/// ends the run there.
#[tokio::test]
async fn a_run_reaches_a_succeed_state_through_next() {
    const CHAIN: &str = r#"{"StartAt":"Init","States":{
        "Init":{"Type":"Pass","Next":"Done"},
        "Done":{"Type":"Succeed"}
    }}"#;
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHAIN)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"order": "a"})
        })
    );
    let done = engine
        .activity("run-1", "Done")
        .await
        .expect("the read succeeds")
        .expect("the run activated the next state");
    let ActivityState::Completed { continuation, .. } = &done.status.state else {
        panic!("the succeed state completed");
    };
    assert_eq!(continuation, &Continuation::End(Ending::Succeed));
}

/// An `Output` that cannot be evaluated is the state's failure: ASL reports it as a query evaluation
/// error rather than ending the run successfully.
#[tokio::test]
async fn a_succeed_output_that_cannot_be_evaluated_fails_the_run() {
    const BROKEN: &str = r#"{"StartAt":"Init","States":{"Init":{
        "Type":"Succeed","Output":"{% $notAFunction() %}"
    }}}"#;
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", BROKEN)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    let ExecutionState::Completed(Completion::Failed { error, cause }) = &completed.status.state
    else {
        panic!("the run completed");
    };
    assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
    assert!(
        cause
            .as_deref()
            .is_some_and(|cause| cause.contains("could not be evaluated")),
        "the cause says which field failed: {cause:?}"
    );
}

/// A run follows `Next` from one state to the next, and each state's output becomes the next state's input.
#[tokio::test]
async fn a_run_follows_next_to_the_end() {
    const CHAIN: &str = r#"{"StartAt":"Init","States":{
        "Init":{"Type":"Pass","Output":{"order":"{% $states.input.order %}"},"Next":"After"},
        "After":{"Type":"Pass","Output":{"memo":"{% $states.input.order & \"-done\" %}"},"End":true}
    }}"#;
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHAIN)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"memo": "a-done"})
        })
    );
    let init = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the start state ran");
    let ActivityState::Completed { continuation, .. } = &init.status.state else {
        panic!("the start state completed");
    };
    assert_eq!(
        continuation,
        &Continuation::Next(spica_asl::StatePath::root().state("After"))
    );
    let after = engine
        .activity("run-1", "After")
        .await
        .expect("the read succeeds")
        .expect("the run activated the next state");
    let ActivityState::Completed { output, .. } = &after.status.state else {
        panic!("the next state completed");
    };
    assert_eq!(after.spec.input, json!({"order": "a"}));
    assert_eq!(output, &json!({"memo": "a-done"}));
}

/// An assignment is in scope for the states that follow it: the run merges what the Activity recorded and
/// snapshots the scope again when it activates the next one.
#[tokio::test]
async fn an_assignment_is_in_scope_for_the_states_that_follow() {
    const CHAIN: &str = r#"{"StartAt":"Init","States":{
        "Init":{"Type":"Pass","Assign":{"memo":"{% $states.input.order & \"-memo\" %}"},"Next":"After"},
        "After":{"Type":"Pass","Output":{"memo":"{% $memo %}"},"End":true}
    }}"#;
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHAIN)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"memo": "a-memo"})
        })
    );
    let frame = engine
        .get_fiber("run-1")
        .await
        .expect("the read succeeds")
        .expect("the run opened its frame");
    assert_eq!(
        frame.status.variables.get("memo"),
        Some(&json!("a-memo")),
        "the frame keeps the variables its states assigned"
    );
    let init = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the start state ran");
    let ActivityState::Completed { assigned, .. } = &init.status.state else {
        panic!("the start state completed");
    };
    assert_eq!(
        assigned.as_ref().expect("Init assigned").get("memo"),
        Some(&json!("a-memo"))
    );
    let after = engine
        .activity("run-1", "After")
        .await
        .expect("the read succeeds")
        .expect("the run activated the next state");
    assert_eq!(
        after.spec.variables.get("memo"),
        Some(&json!("a-memo")),
        "the next state entered with what the previous one assigned"
    );
}

/// A definition the engine cannot compile is refused when the flow is created, so no run can ever pin
/// it.
#[tokio::test]
async fn a_definition_the_engine_cannot_run_is_refused_at_publish() {
    let (engine, _, _dirs) = engine().await;
    let invalid = r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","Next":"Ghost"}}}"#;

    let error = engine
        .create_flow("orders", invalid)
        .await
        .expect_err("the invalid definition is refused");
    assert!(
        matches!(error, ExecutionError::InvalidRequest(_)),
        "a bad definition is an invalid request: {error:?}"
    );
    assert!(
        error.to_string().contains("Ghost"),
        "the refusal names what the definition asked for: {error}"
    );
    assert!(
        engine
            .list_flows()
            .await
            .expect("the read succeeds")
            .is_empty(),
        "a refused definition leaves no flow to run"
    );
}

/// A Task hands its work to a Job: the run waits until a worker claims it and reports its end, and the
/// result is what the run ends with.
#[tokio::test]
async fn a_task_state_runs_through_a_job() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", TASK_STATE)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    let created = engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");

    let job = job_until(&engine, "run-1", |job| {
        job.status.state == JobState::Pending
    })
    .await;
    assert_eq!(job.spec.resource, "take-orders");
    assert_eq!(job.spec.arguments, json!({"order": "a"}));
    assert_eq!(
        job.spec.execution,
        created.meta.reference(),
        "the job carries the run its step belongs to"
    );

    let claimed = engine
        .claim_job(job.meta.key(), "workers-a")
        .await
        .expect("the job is claimed");
    assert!(
        matches!(claimed.status.state, JobState::Running { .. }),
        "the worker holds the job under its lease"
    );

    engine
        .complete_job(claimed.meta.key(), "workers-a", json!({"total": 3}))
        .await
        .expect("the completion is accepted");

    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 3})
        }),
        "the worker's result is the run's output"
    );
}

/// A Task retry reuses the same Job row — name, uid and owner stay put — and once the job resets to the
/// next attempt a new worker can claim it while the earlier worker's settlement is refused.
#[tokio::test]
async fn a_task_retry_reuses_the_same_job_and_fences_the_old_worker() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", TASK_RETRY)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");

    let first = job_until(&engine, "run-1", |job| {
        job.status.state == JobState::Pending && job.spec.attempt == 1
    })
    .await;
    let key = first.meta.key();
    let name = first.meta.name.clone();
    let uid = first.meta.uid;
    let claimed = engine
        .claim_job(key.clone(), "workers-a")
        .await
        .expect("the first attempt is claimed");
    engine
        .fail_job(
            claimed.meta.key(),
            "workers-a",
            "States.TaskFailed",
            Some("rejected".to_string()),
        )
        .await
        .expect("the first attempt fails");

    let retried = job_until(&engine, "run-1", |job| {
        job.meta.key() == key
            && job.spec.attempt == 2
            && job.status.attempt == 2
            && job.status.state == JobState::Pending
    })
    .await;
    assert_eq!(retried.meta.name, name);
    assert_eq!(retried.meta.uid, uid);
    assert_eq!(retried.meta.owner, first.meta.owner);

    let reclaimed = engine
        .claim_job(key.clone(), "workers-b")
        .await
        .expect("the second attempt is claimed");
    assert!(
        engine
            .complete_job(key.clone(), "workers-a", json!({"total": 1}))
            .await
            .is_err(),
        "the earlier worker cannot settle the new attempt"
    );
    engine
        .complete_job(reclaimed.meta.key(), "workers-b", json!({"total": 4}))
        .await
        .expect("the second attempt completes");

    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 4})
        }),
    );
}

/// Renewing a heartbeat claim resets its lease, so a worker that keeps renewing holds the job past the
/// heartbeat window and another worker cannot take it.
#[tokio::test]
async fn a_renewed_heartbeat_claim_keeps_the_worker_holding_the_job() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", TASK_LONG_HEARTBEAT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");

    let job = job_until(&engine, "run-1", |job| {
        job.status.state == JobState::Pending
    })
    .await;
    assert_eq!(
        job.spec.heartbeat_seconds,
        Some(2),
        "the Task heartbeat becomes the job's lease window"
    );
    let key = job.meta.key();
    let claimed = engine
        .claim_job(key.clone(), "workers-a")
        .await
        .expect("the job is claimed");
    let JobState::Running {
        claim: JobClaim { lease_until, .. },
    } = &claimed.status.state
    else {
        panic!("the claim runs the job");
    };
    let mut previous = lease_until.expect("a heartbeat claim carries a lease");

    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let renewed = engine
            .renew_job_claim(key.clone(), "workers-a")
            .await
            .expect("the renewal is accepted");
        let JobState::Running {
            claim: JobClaim {
                worker,
                lease_until,
            },
        } = &renewed.status.state
        else {
            panic!("the renewal keeps the job running");
        };
        assert_eq!(worker, "workers-a");
        let lease_until = lease_until.expect("a heartbeat claim carries a lease");
        assert!(
            lease_until >= previous,
            "the renewal resets the lease forward"
        );
        previous = lease_until;
        assert!(
            engine.claim_job(key.clone(), "workers-b").await.is_err(),
            "the renewed lease still fences other workers"
        );
    }

    engine
        .complete_job(key, "workers-a", json!({"total": 3}))
        .await
        .expect("the completion is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 3})
        })
    );
}

/// A claim the worker stops renewing is released to the pool: another worker claims the same attempt and
/// the earlier worker's settlement is refused.
#[tokio::test]
async fn an_unrenewed_heartbeat_lease_releases_the_job_to_another_worker() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", TASK_HEARTBEAT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");

    let job = job_until(&engine, "run-1", |job| {
        job.status.state == JobState::Pending
    })
    .await;
    let key = job.meta.key();
    engine
        .claim_job(key.clone(), "workers-a")
        .await
        .expect("the first worker claims the job");

    let released = job_until(&engine, "run-1", |job| {
        job.meta.key() == key && job.status.state == JobState::Pending
    })
    .await;
    assert_eq!(released.spec.attempt, 1);
    assert_eq!(released.status.attempt, 1, "the release keeps the attempt");

    let reclaimed = engine
        .claim_job(key.clone(), "workers-b")
        .await
        .expect("the second worker claims the released job");
    assert_eq!(reclaimed.spec.attempt, 1);
    assert_eq!(reclaimed.status.attempt, 1);
    assert!(
        engine
            .complete_job(key.clone(), "workers-a", json!({"total": 1}))
            .await
            .is_err(),
        "the earlier worker cannot settle after losing its lease"
    );
    engine
        .complete_job(key, "workers-b", json!({"total": 4}))
        .await
        .expect("the second worker completes the job");

    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"total": 4})
        })
    );
}

/// TimeoutSeconds still ends the attempt as `States.Timeout` while a worker holds the job; the heartbeat
/// lease changes who may settle a claim, not when work fails.
#[tokio::test]
async fn a_task_timeout_fails_the_attempt_even_while_a_worker_holds_the_job() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", TASK_TIMEOUT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");

    let job = job_until(&engine, "run-1", |job| {
        job.status.state == JobState::Pending
    })
    .await;
    engine
        .claim_job(job.meta.key(), "workers-a")
        .await
        .expect("the job is claimed");

    let failed = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Failed { error, .. }) = &failed.status.state else {
        panic!("the run failed: {:?}", failed.status.state);
    };
    assert_eq!(error.as_deref(), Some("States.Timeout"));
}

/// A definition's TimeoutSeconds bounds the whole run: a Wait still suspended when the deadline passes is
/// stopped and the Execution ends Terminated with the timeout code.
#[tokio::test]
async fn a_state_machine_timeout_terminates_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", EXECUTION_TIMEOUT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    activity_until(&engine, "run-1", "Init", |activity| {
        matches!(activity.status.runtime, Some(ActivityRuntime::Wait(_)))
    })
    .await;

    let terminated = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Terminated { termination } = &terminated.status.state else {
        panic!("the run ended terminated: {:?}", terminated.status.state);
    };
    assert_eq!(termination.code, TerminationCode::Timeout);
    assert!(
        termination.reason.contains("deadline"),
        "the reason names the deadline: {}",
        termination.reason
    );

    let activity = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the wait ran");
    let ActivityState::Terminated { termination } = &activity.status.state else {
        panic!("the activity was terminated: {:?}", activity.status.state);
    };
    assert_eq!(termination.code, TerminationCode::Timeout);
}

/// A restart re-derives the deadline from the run's row and re-arms the timer, so a run whose deadline
/// is still ahead is terminated once it passes.
#[tokio::test]
async fn a_restart_rearms_a_run_from_its_deadline() {
    let log_dir = tempfile::tempdir().expect("a temporary directory is available");
    let storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let recovered_storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let logstream = open_log(&log_dir);
    let engine = EngineBuilder::new(Arc::clone(&logstream), open_storage(&storage_dir))
        .build()
        .await
        .expect("the engine builds");
    engine
        .create_flow("orders", EXECUTION_TIMEOUT_ACROSS_RESTART)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    activity_until(&engine, "run-1", "Init", |activity| {
        matches!(activity.status.runtime, Some(ActivityRuntime::Wait(_)))
    })
    .await;
    drop(engine);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let recovered =
        EngineBuilder::new(Arc::clone(&logstream), open_storage(&recovered_storage_dir))
            .build()
            .await
            .expect("the engine rebuilds from the log");
    let terminated = execution_until(&recovered, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Terminated { termination } = &terminated.status.state else {
        panic!("the run ended terminated: {:?}", terminated.status.state);
    };
    assert_eq!(termination.code, TerminationCode::Timeout);
}

/// A Wait suspends its Activity until the deadline, then continues to the next state with its evaluated
/// output and assigned variable.
#[tokio::test]
async fn a_wait_state_suspends_until_its_deadline_then_continues() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", WAIT_WITH_NEXT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let waiting = activity_until(&engine, "run-1", "Init", |activity| {
        matches!(activity.status.runtime, Some(ActivityRuntime::Wait(_)))
    })
    .await;
    assert_eq!(waiting.status.state, ActivityState::Running);
    let Some(ActivityRuntime::Wait(runtime)) = &waiting.status.runtime else {
        panic!("the wait recorded when it can continue");
    };
    let until = runtime.until;
    assert!(
        (waiting.meta.updated_at..=waiting.meta.updated_at + 1).contains(&until),
        "the deadline is one second after the wait began"
    );

    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"order": "a", "memo": "waited"})
        })
    );
    let init = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the wait ran");
    let ActivityState::Completed {
        output,
        continuation,
        assigned,
    } = &init.status.state
    else {
        panic!("the wait completed: {:?}", init.status.state);
    };
    assert_eq!(output, &json!({"order": "a"}));
    assert_eq!(
        continuation,
        &Continuation::Next(spica_asl::StatePath::root().state("After"))
    );
    assert_eq!(
        assigned.as_ref().expect("the wait assigned").get("memo"),
        Some(&json!("waited"))
    );
    assert!(
        init.meta.updated_at >= until,
        "the wait completed no earlier than its deadline"
    );
    let after = engine
        .activity("run-1", "After")
        .await
        .expect("the read succeeds")
        .expect("the next state ran after the wait");
    let ActivityState::Completed { output, .. } = &after.status.state else {
        panic!("the next state completed");
    };
    assert_eq!(output, &json!({"order": "a", "memo": "waited"}));
}

/// A Wait whose deadline is already due completes on its first look, including when the delay is a
/// JSONata expression.
#[tokio::test]
async fn a_wait_that_is_already_due_completes_without_suspending() {
    for (definition, input, expected) in [
        (WAIT_ZERO, json!({}), json!({"waited": true})),
        (WAIT_EXPRESSION, json!({"delay": 0}), json!({"delay": 0})),
    ] {
        let (engine, _, _dirs) = engine().await;
        engine
            .create_flow("orders", definition)
            .await
            .expect("the request is accepted");
        flow_once_at(&engine, "orders", 1).await;

        engine
            .create_execution("run-1", "orders", None, Some(input))
            .await
            .expect("the request is accepted");
        let completed = execution_until(&engine, "run-1", |execution| {
            matches!(execution.status.state, ExecutionState::Completed(_))
        })
        .await;
        assert_eq!(
            completed.status.state,
            ExecutionState::Completed(Completion::Succeeded { output: expected }),
            "{definition}"
        );
        let activity = engine
            .activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .expect("the wait ran");
        let ActivityState::Completed { continuation, .. } = &activity.status.state else {
            panic!("the wait completed");
        };
        assert_eq!(continuation, &Continuation::End(Ending::Succeed));
    }
}

/// Cancelling an execution while its Activity waits ends the wait without writing an outcome.
#[tokio::test]
async fn cancelling_an_execution_while_it_waits_cancels_its_activity() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", WAIT_LONG)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");
    activity_until(&engine, "run-1", "Init", |activity| {
        matches!(activity.status.runtime, Some(ActivityRuntime::Wait(_)))
    })
    .await;

    engine
        .cancel_execution("run-1")
        .await
        .expect("the request is accepted");
    let cancelled = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Cancelled)
    })
    .await;
    assert_eq!(cancelled.status.state, ExecutionState::Cancelled);

    let activity = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the waiting activity stays readable until deletion");
    assert_eq!(
        activity.status.state,
        ActivityState::Cancelled,
        "a stop while waiting cancels the wait instead of completing it"
    );
}

/// A restart rebuilds a waiting Activity from its row and re-arms the timer, so its wait still completes
/// at the recorded deadline.
#[tokio::test]
async fn a_restart_rearms_a_waiting_activity_from_its_deadline() {
    let log_dir = tempfile::tempdir().expect("a temporary directory is available");
    let storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let recovered_storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let logstream = open_log(&log_dir);
    let engine = EngineBuilder::new(Arc::clone(&logstream), open_storage(&storage_dir))
        .build()
        .await
        .expect("the engine builds");
    engine
        .create_flow("orders", WAIT_ACROSS_RESTART)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let waiting = activity_until(&engine, "run-1", "Init", |activity| {
        matches!(activity.status.runtime, Some(ActivityRuntime::Wait(_)))
    })
    .await;
    assert_eq!(waiting.status.state, ActivityState::Running);
    let Some(ActivityRuntime::Wait(runtime)) = &waiting.status.runtime else {
        panic!("the wait recorded when it can continue");
    };
    let until = runtime.until;
    assert!(
        (waiting.meta.updated_at..=waiting.meta.updated_at + 2).contains(&until),
        "the deadline is two seconds after the wait began"
    );
    drop(engine);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let recovered =
        EngineBuilder::new(Arc::clone(&logstream), open_storage(&recovered_storage_dir))
            .build()
            .await
            .expect("the engine rebuilds from the log");
    let completed = execution_until(&recovered, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"order": "a"})
        })
    );
    let activity = recovered
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the replay rebuilt the activity");
    let ActivityState::Completed { continuation, .. } = &activity.status.state else {
        panic!("the wait completed after the restart");
    };
    assert_eq!(continuation, &Continuation::End(Ending::Succeed));
    assert!(
        activity.meta.updated_at >= until,
        "the restarted wait completed no earlier than its recorded deadline"
    );
}

/// A `Fail` state completes the run as a failure with the error and cause it declared, and its Activity is a
/// completed step — the definition's verdict travels in the ending, not in the step's state.
#[tokio::test]
async fn a_fail_state_completes_the_run_as_a_failure_with_its_error_and_cause() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", FAIL_STATE)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({})))
        .await
        .expect("the request is accepted");

    let failed = execution_until(&engine, "run-1", |execution| {
        matches!(
            execution.status.state,
            ExecutionState::Completed(Completion::Failed { .. })
        )
    })
    .await;
    assert_eq!(
        failed.status.state,
        ExecutionState::Completed(Completion::Failed {
            error: Some("ErrorA".to_string()),
            cause: Some("Invalid response.".to_string()),
        })
    );

    let activity = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the run activated its start state");
    let ActivityState::Completed { continuation, .. } = &activity.status.state else {
        panic!("the step completed: {:?}", activity.status.state);
    };
    assert_eq!(
        continuation,
        &Continuation::End(Ending::Fail {
            error: Some("ErrorA".to_string()),
            cause: Some("Invalid response.".to_string()),
        })
    );
}

/// A Choice picks the first rule whose condition holds: the rules after it are not consulted, so their
/// targets never run.
#[tokio::test]
async fn a_choice_picks_the_first_matching_rule() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHOICE_FIRST_MATCH)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"path": "first"})
        })
    );
    let init = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the run activated its start state");
    let ActivityState::Completed { continuation, .. } = &init.status.state else {
        panic!("the choice state completed");
    };
    assert_eq!(
        continuation,
        &Continuation::Next(spica_asl::StatePath::root().state("First"))
    );
    assert!(
        engine
            .activity("run-1", "Second")
            .await
            .expect("the read succeeds")
            .is_none(),
        "the rule after the first match was never consulted"
    );
}

/// The matched rule's `Assign` is the one that applies, and the state-level `Assign` stays unread: the
/// next state sees the rule's value.
#[tokio::test]
async fn a_matched_rule_assigns_instead_of_the_state() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHOICE_RULE_ASSIGN)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"discount": 20.0})
        })
    );
    let init = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the run activated its start state");
    let ActivityState::Completed { assigned, .. } = &init.status.state else {
        panic!("the choice state completed");
    };
    assert_eq!(
        assigned
            .as_ref()
            .expect("the rule assigned")
            .get("discount"),
        Some(&json!(20)),
        "the matched rule's Assign is recorded, not the state's"
    );
}

/// A matched rule that declares no `Output` passes the input through: the state-level `Output` is only for
/// the `Default` path.
#[tokio::test]
async fn a_matched_rule_without_output_passes_the_input_through() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHOICE_RULE_NO_OUTPUT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"order": "a"})
        }),
        "the input passed through, not the state-level Output"
    );
}

/// When no rule matches, the Default is taken and the state-level `Assign`/`Output` apply on the way.
#[tokio::test]
async fn a_choice_with_no_matching_rule_takes_the_default() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHOICE_DEFAULT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    assert_eq!(
        completed.status.state,
        ExecutionState::Completed(Completion::Succeeded {
            output: json!({"memo": "d", "chosen": "default"})
        }),
        "the Default path applies the state-level Assign and Output"
    );
    assert!(
        engine
            .activity("run-1", "Never")
            .await
            .expect("the read succeeds")
            .is_none(),
        "the rule that did not match did not run"
    );
}

/// With no rule matching and no `Default`, the run fails with the error ASL defines for it.
#[tokio::test]
async fn a_choice_with_no_match_and_no_default_fails_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHOICE_NO_MATCH)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({})))
        .await
        .expect("the request is accepted");
    let failed = execution_until(&engine, "run-1", |execution| {
        matches!(
            execution.status.state,
            ExecutionState::Completed(Completion::Failed { .. })
        )
    })
    .await;

    let ExecutionState::Completed(Completion::Failed { error, cause }) = &failed.status.state
    else {
        panic!("the run completed: {:?}", failed.status.state);
    };
    assert_eq!(error.as_deref(), Some("States.NoChoiceMatched"));
    assert!(
        cause
            .as_deref()
            .is_some_and(|cause| cause.contains("no Default")),
        "the cause says why nothing was chosen: {cause:?}"
    );
}

/// A condition that yields something other than a boolean is an evaluation error, not a match.
#[tokio::test]
async fn a_choice_condition_that_is_not_a_boolean_fails_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", CHOICE_NON_BOOLEAN)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let failed = execution_until(&engine, "run-1", |execution| {
        matches!(
            execution.status.state,
            ExecutionState::Completed(Completion::Failed { .. })
        )
    })
    .await;

    let ExecutionState::Completed(Completion::Failed { error, cause }) = &failed.status.state
    else {
        panic!("the run completed: {:?}", failed.status.state);
    };
    assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
    assert!(
        cause
            .as_deref()
            .is_some_and(|cause| cause.contains("did not evaluate to a boolean")),
        "the cause says what was wrong with the condition: {cause:?}"
    );
}

/// A Choice the engine cannot compile is refused when its flow is created: every consulted rule must
/// declare a `Condition` and name a defined target.
#[tokio::test]
async fn a_choice_definition_the_engine_cannot_run_is_refused_at_publish() {
    const NO_CONDITION: &str = r#"{"StartAt":"Init","States":{
        "Init":{"Type":"Choice","Choices":[{"Next":"Never"}]},
        "Never":{"Type":"Succeed"}
    }}"#;
    const GHOST_TARGET: &str = r#"{"StartAt":"Init","States":{
        "Init":{"Type":"Choice","Choices":[{"Condition":true,"Next":"Ghost"}]}
    }}"#;

    for (index, (definition, expected)) in [
        (NO_CONDITION, "declares no Condition"),
        (GHOST_TARGET, "which is not defined"),
    ]
    .into_iter()
    .enumerate()
    {
        let (engine, _, _dirs) = engine().await;
        let flow = format!("orders-{index}");
        let error = engine
            .create_flow(&flow, definition)
            .await
            .expect_err("the invalid definition is refused");
        assert!(matches!(error, ExecutionError::InvalidRequest(_)));
        assert!(
            error.to_string().contains(expected),
            "the refusal names what is wrong with the definition: {error}"
        );
    }
}

/// A `Map` runs its `ItemProcessor` once per item and the run ends with the results in item order.
#[tokio::test]
async fn a_map_runs_its_item_processor_for_every_item_and_returns_the_results() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_ITEMS)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!(["a", "b", "c"])))
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Succeeded { output }) = &done.status.state else {
        panic!("the run completed: {:?}", done.status.state);
    };
    assert_eq!(*output, json!(["a", "b", "c"]));
}

/// A Map's ItemSelector shapes the input each item's processor receives, with the results kept in
/// item order.
#[tokio::test]
async fn a_map_item_selector_shapes_the_input_of_every_item() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_ITEM_SELECTOR)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution(
            "run-1",
            "orders",
            None,
            Some(json!({
                "orderId": "O-100",
                "items": [{"sku": "A"}, {"sku": "B"}]
            })),
        )
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Succeeded { output }) = &done.status.state else {
        panic!("the run completed: {:?}", done.status.state);
    };
    assert_eq!(
        *output,
        json!([
            {"orderId": "O-100", "index": 0.0, "sku": "A"},
            {"orderId": "O-100", "index": 1.0, "sku": "B"}
        ])
    );
}

/// A bounded Map runs every item through limit-sized batches and the run ends with the results in item
/// order.
#[tokio::test]
async fn a_map_with_max_concurrency_runs_every_item_and_returns_the_results() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_MAX_CONCURRENCY)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution(
            "run-1",
            "orders",
            None,
            Some(json!({"items": ["a", "b", "c", "d"], "limit": 2})),
        )
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Succeeded { output }) = &done.status.state else {
        panic!("the run completed: {:?}", done.status.state);
    };
    assert_eq!(*output, json!(["a", "b", "c", "d"]));
}

/// A bounded Map runs at most its limit of items at once: with two slots and long-running items only two
/// item Activities exist, and the third opens only after a slot frees.
#[tokio::test]
async fn a_bounded_map_runs_only_its_limit_of_items_at_once() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_BOUNDED_WAIT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");

    let mut observed = false;
    for _ in 0..200 {
        let activities = engine
            .list_activities("run-1")
            .await
            .expect("the read succeeds");
        let items = activities
            .iter()
            .filter(|activity| activity.spec.state.state_name() == "Work")
            .count();
        let planned = activities
            .iter()
            .find(|activity| activity.spec.state.state_name() == "Each")
            .and_then(|activity| match &activity.status.runtime {
                Some(ActivityRuntime::Map(runtime)) => Some(runtime.progress.started),
                _ => None,
            });
        if items == 2 && planned == Some(2) {
            observed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(observed, "the Map planned three items and opened two");

    tokio::time::sleep(Duration::from_millis(100)).await;
    let activities = engine
        .list_activities("run-1")
        .await
        .expect("the read succeeds");
    assert_eq!(
        activities
            .iter()
            .filter(|activity| activity.spec.state.state_name() == "Work")
            .count(),
        2,
        "the third item waits for a free slot"
    );

    engine
        .cancel_execution("run-1")
        .await
        .expect("the request is accepted");
    let cancelled = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    assert_eq!(cancelled.status.state, ExecutionState::Cancelled);
}

/// A `MaxConcurrency` expression that does not evaluate to a non-negative integer fails the run as ASL's
/// query evaluation error before opening any item frame.
#[tokio::test]
async fn a_map_with_an_invalid_max_concurrency_expression_fails_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_MAX_CONCURRENCY)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution(
            "run-1",
            "orders",
            None,
            Some(json!({"items": ["a", "b"], "limit": "many"})),
        )
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Failed { error, cause }) = &done.status.state else {
        panic!("the run failed: {:?}", done.status.state);
    };
    assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
    let cause = cause.as_deref().expect("the failure explains itself");
    assert!(
        cause.contains("MaxConcurrency"),
        "the cause names the field: {cause}"
    );
}

/// An item that fails without a tolerated-failure threshold fails the run with that item's error and
/// cause.
#[tokio::test]
async fn a_map_fails_the_run_when_an_item_fails() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_ITEM_FAILS)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!(["a", "b"])))
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Failed { error, cause }) = &done.status.state else {
        panic!("the run failed: {:?}", done.status.state);
    };
    assert_eq!(error.as_deref(), Some("Boom"));
    assert_eq!(cause.as_deref(), Some("the item was rejected"));
}

/// A Map tolerates failed items up to its configured count: the run succeeds with only the successful
/// items' outputs in item order.
#[tokio::test]
async fn a_map_tolerates_failures_up_to_its_threshold() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_TOLERATED_FAILURES)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution(
            "run-1",
            "orders",
            None,
            Some(json!({"items": ["a", "bad", "c"], "allowed": 1})),
        )
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Succeeded { output }) = &done.status.state else {
        panic!("the run completed: {:?}", done.status.state);
    };
    assert_eq!(*output, json!(["a", "c"]));
}

/// A `ToleratedFailureCount` expression that does not evaluate to a non-negative integer fails the run as
/// ASL's query evaluation error before opening any item frame.
#[tokio::test]
async fn a_map_with_an_invalid_tolerated_failure_expression_fails_the_run() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_TOLERATED_FAILURES)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution(
            "run-1",
            "orders",
            None,
            Some(json!({"items": ["a", "b"], "allowed": "many"})),
        )
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Failed { error, cause }) = &done.status.state else {
        panic!("the run failed: {:?}", done.status.state);
    };
    assert_eq!(error.as_deref(), Some("States.QueryEvaluationError"));
    let cause = cause.as_deref().expect("the failure explains itself");
    assert!(
        cause.contains("ToleratedFailureCount"),
        "the cause names the field: {cause}"
    );
    let activities = engine
        .list_activities("run-1")
        .await
        .expect("the read succeeds");
    assert!(
        activities
            .iter()
            .all(|activity| activity.spec.state.state_name() != "Work"),
        "no item frame was opened"
    );
}

/// Exceeding the tolerated failures enters `Completing`, which terminates the still-waiting item under
/// `Cleanup` so the run fails promptly instead of waiting for its minute to pass.
#[tokio::test]
async fn a_map_terminates_waiting_items_when_tolerated_failures_are_exceeded() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", MAP_TOLERATED_FAILURE_WAIT)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Failed { error, cause }) = &done.status.state else {
        panic!("the run failed: {:?}", done.status.state);
    };
    assert_eq!(error.as_deref(), Some("Boom"));
    assert_eq!(cause.as_deref(), Some("the item was rejected"));

    let activities = engine
        .list_activities("run-1")
        .await
        .expect("the read succeeds");
    let waiting = activities
        .iter()
        .find(|activity| activity.spec.state.state_name() == "Wait")
        .expect("the waiting item's Activity exists");
    let ActivityState::Terminated { termination } = &waiting.status.state else {
        panic!(
            "the waiting item was terminated: {:?}",
            waiting.status.state
        );
    };
    assert_eq!(termination.code, TerminationCode::Cleanup);
    assert!(
        termination.reason.contains("failed"),
        "the reason explains why: {}",
        termination.reason
    );
}

/// A `Parallel` runs every branch and the run ends with their results in branch order.
#[tokio::test]
async fn a_parallel_runs_every_branch_and_returns_the_results() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", PARALLEL_BRANCHES)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "o"})))
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Succeeded { output }) = &done.status.state else {
        panic!("the run completed: {:?}", done.status.state);
    };
    assert_eq!(
        *output,
        json!([
            {"branch": "a", "order": "o"},
            {"branch": "b", "order": "o"}
        ])
    );
}

/// A branch that fails fails the run with that branch's error and cause.
#[tokio::test]
async fn a_parallel_fails_the_run_when_a_branch_fails() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", PARALLEL_BRANCH_FAILS)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;

    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "o"})))
        .await
        .expect("the request is accepted");

    let done = execution_until(&engine, "run-1", |execution| {
        execution.status.state.is_terminal()
    })
    .await;
    let ExecutionState::Completed(Completion::Failed { error, cause }) = &done.status.state else {
        panic!("the run failed: {:?}", done.status.state);
    };
    assert_eq!(error.as_deref(), Some("Boom"));
    assert_eq!(cause.as_deref(), Some("the branch was rejected"));
}

#[tokio::test]
async fn creating_an_execution_of_an_absent_flow_is_refused() {
    let (engine, logstream, _dirs) = engine().await;

    let error = engine
        .create_execution("run-1", "ghost", None, None)
        .await
        .expect_err("the flow does not exist");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        engine
            .get_execution("run-1")
            .await
            .expect("the read succeeds")
            .is_none(),
        "a refused create leaves no row"
    );
    assert!(
        read_event(&logstream, 1).await.is_none(),
        "a refused create appended nothing"
    );
}

#[tokio::test]
async fn a_version_that_was_never_published_is_refused() {
    let (engine, logstream, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");

    let error = engine
        .create_execution("run-1", "orders", Some(9), None)
        .await
        .expect_err("the version does not exist");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        engine
            .list_executions()
            .await
            .expect("the read succeeds")
            .is_empty(),
        "a refused create leaves no row"
    );
    assert!(
        read_event(&logstream, 3).await.is_none(),
        "the flow's create is the only batch on the log"
    );
}

#[tokio::test]
async fn creating_the_same_execution_twice_keeps_the_first_run() {
    let (engine, logstream, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    let created = engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");

    let error = engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect_err("the name is taken");
    assert!(matches!(error, ExecutionError::AlreadyExists(_)));

    let again = engine
        .get_execution("run-1")
        .await
        .expect("the read succeeds")
        .expect("run-1 is still there");
    assert_eq!(
        again.meta.uid, created.meta.uid,
        "the repeated request left the existing run alone"
    );
    assert_eq!(
        run_creations(&logstream).await,
        1,
        "the repeated request appended no second Execution"
    );
}

#[tokio::test]
async fn a_name_that_is_not_a_label_is_refused() {
    let (engine, logstream, _dirs) = engine().await;

    let error = engine
        .create_execution("Not A Label", "orders", None, None)
        .await
        .expect_err("the name is refused before it reaches the chain");
    assert!(matches!(error, ExecutionError::InvalidRequest(_)));

    assert!(
        engine
            .get_execution("Not A Label")
            .await
            .expect("the read succeeds")
            .is_none(),
        "no object can carry a name that is not a label"
    );
    assert!(
        read_event(&logstream, 1).await.is_none(),
        "a refused name appended nothing"
    );
}

#[tokio::test]
async fn a_restart_rebuilds_executions_from_the_log() {
    let log_dir = tempfile::tempdir().expect("a temporary directory is available");
    let storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let recovered_storage_dir = tempfile::tempdir().expect("a temporary directory is available");
    let logstream = open_log(&log_dir);
    let engine = EngineBuilder::new(Arc::clone(&logstream), open_storage(&storage_dir))
        .build()
        .await
        .expect("the engine builds");
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, Some(json!({"order": "a"})))
        .await
        .expect("the request is accepted");
    let completed = execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    let activity = engine
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the run activated its start state");
    let frame = engine
        .get_fiber("run-1")
        .await
        .expect("the read succeeds")
        .expect("the run opened its frame");
    drop(engine);

    // A fresh projection: what comes back can only come from the log.
    let recovered =
        EngineBuilder::new(Arc::clone(&logstream), open_storage(&recovered_storage_dir))
            .build()
            .await
            .expect("the engine rebuilds from the log");

    let run = recovered
        .get_execution("run-1")
        .await
        .expect("the read succeeds")
        .expect("the replay rebuilt the execution");
    assert_eq!(run, completed, "the row survived the restart unchanged");
    let rebuilt = recovered
        .activity("run-1", "Init")
        .await
        .expect("the read succeeds")
        .expect("the replay rebuilt the activity");
    assert_eq!(
        rebuilt, activity,
        "the activity survived the restart unchanged"
    );
    let rebuilt_frame = recovered
        .get_fiber("run-1")
        .await
        .expect("the read succeeds")
        .expect("the replay rebuilt the frame");
    assert_eq!(
        rebuilt_frame, frame,
        "the frame survived the restart unchanged"
    );
}

/// Deleting a run is asynchronous: the request answers with the mark, and the run and its Activity then
/// remove themselves — the run last, once the Activity it owned is gone.
#[tokio::test]
async fn deleting_an_execution_removes_it_and_its_activity() {
    let (engine, logstream, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");
    execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    let marked = engine
        .delete_execution("run-1")
        .await
        .expect("the request is accepted");
    assert!(
        marked.meta.deletion_timestamp.is_some(),
        "the answer is the row carrying the mark"
    );

    execution_gone(&engine, "run-1").await;
    assert!(
        engine
            .activity("run-1", "Init")
            .await
            .expect("the read succeeds")
            .is_none(),
        "the activity went with its run"
    );
    assert!(
        engine
            .list_activities("run-1")
            .await
            .expect("the read succeeds")
            .is_empty(),
        "nothing of the run is left behind"
    );
    assert_eq!(
        deletions_of(&logstream, "run-1").await,
        (1, 1, 1),
        "the run, its frame and its activity each remove themselves exactly once"
    );
}

/// There is nothing to mark when the run does not exist, and a refusal writes nothing.
#[tokio::test]
async fn deleting_an_absent_execution_is_refused() {
    let (engine, logstream, _dirs) = engine().await;

    let error = engine
        .delete_execution("ghost")
        .await
        .expect_err("there is nothing to delete");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        read_event(&logstream, 1).await.is_none(),
        "a refused delete appended nothing"
    );
}

/// Once the old run is gone, its name is free: a recreated run is a new incarnation, not the old row.
#[tokio::test]
async fn a_deleted_execution_name_can_be_reused() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    let created = engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");

    engine
        .delete_execution("run-1")
        .await
        .expect("the request is accepted");
    execution_gone(&engine, "run-1").await;

    let recreated = engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the name is free again");
    assert_ne!(
        recreated.meta.uid, created.meta.uid,
        "the recreated run is a new incarnation"
    );
    execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;
    let activities = engine
        .list_activities("run-1")
        .await
        .expect("the read succeeds");
    assert_eq!(activities.len(), 1, "the recreated run has one step");
    assert_eq!(
        activities[0].spec.execution,
        recreated.meta.reference(),
        "the step lists under the recreated run, not the deleted one"
    );
}

/// Cancelling names a run that exists: an absent one is an error rather than a silent no-op, and nothing
/// is appended.
#[tokio::test]
async fn cancelling_an_absent_execution_is_refused() {
    let (engine, logstream, _dirs) = engine().await;

    let error = engine
        .cancel_execution("ghost")
        .await
        .expect_err("there is nothing to cancel");
    assert!(matches!(error, ExecutionError::NotFound(_)));

    assert!(
        read_event(&logstream, 1).await.is_none(),
        "a refused cancel appended nothing"
    );
}

/// A run that already finished has nothing left to stop: the cancel is refused, and the recorded outcome
/// stands.
#[tokio::test]
async fn cancelling_a_finished_execution_is_refused() {
    let (engine, _, _dirs) = engine().await;
    engine
        .create_flow("orders", INITIAL)
        .await
        .expect("the request is accepted");
    flow_once_at(&engine, "orders", 1).await;
    engine
        .create_execution("run-1", "orders", None, None)
        .await
        .expect("the request is accepted");
    execution_until(&engine, "run-1", |execution| {
        matches!(execution.status.state, ExecutionState::Completed(_))
    })
    .await;

    let error = engine
        .cancel_execution("run-1")
        .await
        .expect_err("the run has already finished");
    assert!(matches!(error, ExecutionError::InvalidRequest(_)));

    let row = engine
        .get_execution("run-1")
        .await
        .expect("the read succeeds")
        .expect("the run is still there");
    assert!(matches!(row.status.state, ExecutionState::Completed(_)));
    assert!(
        row.spec.stop.is_none(),
        "the refused cancel left the spec alone"
    );
}
