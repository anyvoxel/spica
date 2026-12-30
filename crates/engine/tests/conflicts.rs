//! Launch concurrent Executions across flat, nested and stopping workloads, and count how often their
//! commits still collide on the committer, so the width of the read set can be observed rather than guessed.

use std::fmt::Debug;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use spica_engine::{Engine, EngineBuilder, Execution, ExecutionError, ExecutionState, JobState};
use spica_testing::{TestDirs, flow_once_at, open_log, open_storage};
use tokio::sync::{Barrier, watch};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;

/// A Task makes every run list its owned Jobs while it creates or settles them.
const TASK_FLOW: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Task","Resource":"take-orders","End":true}}}"#;

/// A Map whose items each fan out into two Task branches: parent Activities list their child Fibers while
/// those children update themselves, and every leaf still owns only its own Job.
const NESTED_FLOW: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map","ItemProcessor":{"StartAt":"Fan","States":{
        "Fan":{"Type":"Parallel","Branches":[
            {"StartAt":"Left","States":{"Left":{"Type":"Task","Resource":"take-orders","End":true}}},
            {"StartAt":"Right","States":{"Right":{"Type":"Task","Resource":"take-orders","End":true}}}
        ],"End":true}
    }},"End":true}
}}"#;

const RUNTIME_WORKERS: usize = 8;
const JOB_BATCH: usize = 4;
const POLL_INTERVAL: Duration = Duration::from_millis(5);
const CANCEL_WORK_STAGGER: Duration = Duration::from_millis(1);

const BASELINE_EXECUTIONS: usize = 32;
const BASELINE_WORKERS: usize = 4;
const NESTED_EXECUTIONS: usize = 8;
const NESTED_ITEMS: usize = 3;
const NESTED_WORKERS: usize = 8;
const CANCEL_ROUNDS: usize = 4;
const CANCEL_EXECUTIONS: usize = 4;
const CANCEL_ITEMS: usize = 4;
const CANCEL_WORKERS: usize = 8;
const CANCEL_RUNNING_JOBS: usize = CANCEL_WORKERS;

const TEST_TIMEOUT: Duration = Duration::from_secs(60);
const WORKER_STOP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ConflictCounts {
    committed_history: usize,
    pending_session: usize,
    retried: usize,
    max_retry: usize,
    exhausted: usize,
}

struct ConflictCounter {
    counts: Arc<Mutex<ConflictCounts>>,
}

#[derive(Default)]
struct EventFields {
    message: Option<String>,
    retry: Option<usize>,
}

impl Visit for EventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "retry" {
            self.retry = usize::try_from(value).ok();
        }
    }
}

impl<S: Subscriber> Layer<S> for ConflictCounter {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = EventFields::default();
        event.record(&mut fields);
        let Some(message) = fields.message.as_deref() else {
            return;
        };
        let mut counts = self.counts.lock().expect("the counter is never poisoned");
        match message {
            "commit conflicts with committed history" => counts.committed_history += 1,
            "commit waits for an earlier pending session" => counts.pending_session += 1,
            "commit conflicted; waiting for the projection before retrying" => {
                counts.retried += 1;
                counts.max_retry = counts.max_retry.max(fields.retry.unwrap_or(0));
            }
            "reconcile retries exhausted" => counts.exhausted += 1,
            _ => {}
        }
    }
}

/// Worker loops claim Jobs and settle them, tolerating the refusals a concurrent stop legitimately produces.
struct Workers {
    stop: Arc<AtomicBool>,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl Workers {
    fn spawn(
        engine: &Engine,
        prefix: &str,
        count: usize,
        resource: &'static str,
        work_stagger: Duration,
        gate: Option<watch::Receiver<bool>>,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let handles = (0..count)
            .map(|index| {
                let engine = engine.clone();
                let stop = Arc::clone(&stop);
                let mut gate = gate.clone();
                // Spread settlements across the stop propagation window instead of all racing at one
                // instant; a uniform delay can land entirely before or after the competing write.
                let work_delay = work_stagger * index as u32;
                let worker = format!("{prefix}-{index}");
                tokio::spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let claimed = engine
                            .poll_jobs(&worker, resource, JOB_BATCH)
                            .await
                            .expect("polling jobs succeeds");
                        if !claimed.is_empty() {
                            if let Some(gate) = gate.as_mut() {
                                while !*gate.borrow() {
                                    if gate.changed().await.is_err() {
                                        break;
                                    }
                                }
                            }
                            for job in claimed {
                                if !work_delay.is_zero() {
                                    tokio::time::sleep(work_delay).await;
                                }
                                match engine
                                    .complete_job(
                                        job.meta.key(),
                                        &worker,
                                        json!({"handled": index}),
                                    )
                                    .await
                                {
                                    Ok(_) => {}
                                    Err(
                                        ExecutionError::InvalidRequest(_)
                                        | ExecutionError::NotFound(_),
                                    ) => {}
                                    Err(error) => panic!("a claimed job settles: {error}"),
                                }
                            }
                        }
                        tokio::time::sleep(POLL_INTERVAL).await;
                    }
                })
            })
            .collect();
        Self { stop, handles }
    }

    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        for handle in self.handles {
            tokio::time::timeout(WORKER_STOP_TIMEOUT, handle)
                .await
                .expect("the worker observes the stop")
                .expect("the worker finishes without panicking");
        }
    }
}

fn snapshot_counts(counts: &Arc<Mutex<ConflictCounts>>) -> ConflictCounts {
    counts
        .lock()
        .expect("the counter is never poisoned")
        .clone()
}

fn take_counts(counts: &Arc<Mutex<ConflictCounts>>) -> ConflictCounts {
    std::mem::take(&mut *counts.lock().expect("the counter is never poisoned"))
}

fn report_phase(label: &str, counts: &ConflictCounts) {
    println!(
        "[{label}] committed_history={}, pending_session={}, retried={}, max_retry={}, exhausted={}",
        counts.committed_history,
        counts.pending_session,
        counts.retried,
        counts.max_retry,
        counts.exhausted
    );
    assert_eq!(
        counts.exhausted, 0,
        "[{label}] every conflict resolved within the retry budget: {counts:?}"
    );
}

async fn wait_until_terminal(
    engine: &Engine,
    scenario: &str,
    names: &[String],
    counts: &Arc<Mutex<ConflictCounts>>,
) -> Vec<Execution> {
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let mut rows = Vec::with_capacity(names.len());
            let mut all_terminal = true;
            for name in names {
                let Some(row) = engine
                    .get_execution(name)
                    .await
                    .expect("the read succeeds")
                else {
                    all_terminal = false;
                    continue;
                };
                if !row.status.state.is_terminal() {
                    all_terminal = false;
                }
                rows.push(row);
            }
            if all_terminal {
                break rows;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let observed = snapshot_counts(counts);
        panic!("[{scenario}] every execution becomes terminal before the timeout; observed {observed:?}");
    })
}

async fn wait_for_running_jobs(
    engine: &Engine,
    scenario: &str,
    names: &[String],
    expected: usize,
    counts: &Arc<Mutex<ConflictCounts>>,
) {
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let mut running = 0;
            for name in names {
                running += engine
                    .list_jobs(name)
                    .await
                    .expect("the job listing succeeds")
                    .into_iter()
                    .filter(|job| matches!(job.status.state, JobState::Running { .. }))
                    .count();
            }
            if running >= expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let observed = snapshot_counts(counts);
        panic!("[{scenario}] enough jobs are running before the timeout; observed {observed:?}");
    });
}

#[tokio::test]
async fn many_concurrent_executions_show_how_often_commits_conflict() {
    let counts = Arc::new(Mutex::new(ConflictCounts::default()));
    tracing_subscriber::registry()
        .with(ConflictCounter {
            counts: Arc::clone(&counts),
        })
        .try_init()
        .expect("this test is the only subscriber in its binary");

    let dirs = TestDirs::open();
    let engine = EngineBuilder::new(open_log(&dirs.log), open_storage(&dirs.storage))
        .worker_count(RUNTIME_WORKERS)
        .build()
        .await
        .expect("the engine builds");
    for (flow, definition) in [
        ("baseline", TASK_FLOW),
        ("nested", NESTED_FLOW),
        ("cancel", NESTED_FLOW),
    ] {
        engine
            .create_flow(flow, definition)
            .await
            .expect("the request is accepted");
        flow_once_at(&engine, flow, 1).await;
    }

    // Baseline: flat Tasks only. Every Execution reads only its own owner scope.
    let baseline_names: Vec<_> = (0..BASELINE_EXECUTIONS)
        .map(|index| format!("baseline-{index}"))
        .collect();
    let baseline_workers = Workers::spawn(
        &engine,
        "baseline-worker",
        BASELINE_WORKERS,
        "take-orders",
        Duration::ZERO,
        None,
    );
    let baseline_creations: Vec<_> = (0..BASELINE_EXECUTIONS)
        .map(|index| {
            let engine = engine.clone();
            tokio::spawn(async move {
                engine
                    .create_execution(
                        format!("baseline-{index}"),
                        "baseline",
                        None,
                        Some(json!({"order": index})),
                    )
                    .await
            })
        })
        .collect();
    for creation in baseline_creations {
        creation
            .await
            .expect("the create task finishes")
            .expect("the run is created");
    }
    let baseline_rows = wait_until_terminal(&engine, "baseline", &baseline_names, &counts).await;
    for row in baseline_rows {
        assert!(
            matches!(row.status.state, ExecutionState::Completed(_)),
            "the baseline run completed: {:?}",
            row.status.state
        );
    }
    baseline_workers.stop().await;
    report_phase("baseline", &take_counts(&counts));

    // Nested: Map -> Parallel -> Task. Parent Activities list their children while the children update.
    let items: Vec<_> = (0..NESTED_ITEMS).collect();
    let nested_input = json!(items);
    let nested_names: Vec<_> = (0..NESTED_EXECUTIONS)
        .map(|index| format!("nested-{index}"))
        .collect();
    let nested_workers = Workers::spawn(
        &engine,
        "nested-worker",
        NESTED_WORKERS,
        "take-orders",
        Duration::ZERO,
        None,
    );
    let nested_creations: Vec<_> = (0..NESTED_EXECUTIONS)
        .map(|index| {
            let engine = engine.clone();
            let input = nested_input.clone();
            tokio::spawn(async move {
                engine
                    .create_execution(format!("nested-{index}"), "nested", None, Some(input))
                    .await
            })
        })
        .collect();
    for creation in nested_creations {
        creation
            .await
            .expect("the create task finishes")
            .expect("the run is created");
    }
    let nested_rows = wait_until_terminal(&engine, "nested", &nested_names, &counts).await;
    for row in nested_rows {
        assert!(
            matches!(row.status.state, ExecutionState::Completed(_)),
            "the nested run completed: {:?}",
            row.status.state
        );
    }
    nested_workers.stop().await;
    report_phase("nested", &take_counts(&counts));

    // Cancel: workers claim every Job and wait at a gate; releasing the gate and cancelling all runs
    // together makes Job completions race the Activity stop that records spec.stop on those Jobs.
    let cancel_items: Vec<_> = (0..CANCEL_ITEMS).collect();
    let cancel_input = json!(cancel_items);
    for round in 0..CANCEL_ROUNDS {
        let cancel_names: Vec<_> = (0..CANCEL_EXECUTIONS)
            .map(|index| format!("cancel-{round}-{index}"))
            .collect();
        let (gate_sender, gate) = watch::channel(false);
        let cancel_workers = Workers::spawn(
            &engine,
            &format!("cancel-{round}-worker"),
            CANCEL_WORKERS,
            "take-orders",
            CANCEL_WORK_STAGGER,
            Some(gate),
        );
        let cancel_creations: Vec<_> = cancel_names
            .iter()
            .cloned()
            .map(|name| {
                let engine = engine.clone();
                let input = cancel_input.clone();
                tokio::spawn(async move {
                    engine
                        .create_execution(name, "cancel", None, Some(input))
                        .await
                })
            })
            .collect();
        for creation in cancel_creations {
            creation
                .await
                .expect("the create task finishes")
                .expect("the run is created");
        }
        wait_for_running_jobs(
            &engine,
            &format!("cancel round {round}"),
            &cancel_names,
            CANCEL_RUNNING_JOBS,
            &counts,
        )
        .await;

        let barrier = Arc::new(Barrier::new(CANCEL_EXECUTIONS + 1));
        let cancellations: Vec<_> = cancel_names
            .iter()
            .cloned()
            .map(|name| {
                let engine = engine.clone();
                let barrier = Arc::clone(&barrier);
                tokio::spawn(async move {
                    barrier.wait().await;
                    let result = engine.cancel_execution(name.clone()).await;
                    (name, result)
                })
            })
            .collect();
        barrier.wait().await;
        gate_sender.send_replace(true);

        let mut cancelled = Vec::new();
        for cancellation in cancellations {
            let (name, result) = cancellation.await.expect("the cancel task finishes");
            match result {
                Ok(_) => cancelled.push(name),
                Err(ExecutionError::InvalidRequest(_)) => {}
                Err(error) => panic!("the cancel request for {name} is answered: {error}"),
            }
        }
        assert!(
            !cancelled.is_empty(),
            "round {round} cancels at least one running execution"
        );

        let cancel_rows = wait_until_terminal(
            &engine,
            &format!("cancel round {round}"),
            &cancel_names,
            &counts,
        )
        .await;
        for row in cancel_rows {
            let name = row.meta.name.as_str();
            if cancelled.iter().any(|cancelled| cancelled.as_str() == name) {
                assert_eq!(
                    row.status.state,
                    ExecutionState::Cancelled,
                    "{name} ended cancelled"
                );
            } else {
                assert!(
                    matches!(row.status.state, ExecutionState::Completed(_)),
                    "{name} completed without a stop: {:?}",
                    row.status.state
                );
            }
        }
        cancel_workers.stop().await;
    }
    report_phase(
        &format!("cancel rounds={CANCEL_ROUNDS}"),
        &take_counts(&counts),
    );
}
