//! Measure execution throughput on the durable backends: pure state transitions, flat Tasks with
//! workers, and a nested Map -> Parallel -> Task flow. Each iteration builds a fresh engine and
//! waits until every Execution in the batch is terminal, so the reported rate is end-to-end.
//! Batches scale 128/256/512 and the concurrency knob (engine workers or task workers) sweeps
//! 1/4/8/16 at batch 128, so throughput plateaus reveal a serial bottleneck.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use serde_json::{Value, json};
use spica_engine::{Engine, EngineBuilder, ExecutionError, ExecutionState};
use spica_testing::{TestDirs, flow_once_at, open_log, open_storage};

const PASS_CHAIN_FLOW: &str = r#"{"StartAt":"Step1","States":{
    "Step1":{"Type":"Pass","Next":"Step2"},
    "Step2":{"Type":"Pass","Next":"Step3"},
    "Step3":{"Type":"Pass","Next":"Step4"},
    "Step4":{"Type":"Pass","Next":"Step5"},
    "Step5":{"Type":"Pass","End":true}
}}"#;

const TASK_FLOW: &str =
    r#"{"StartAt":"Init","States":{"Init":{"Type":"Task","Resource":"take-orders","End":true}}}"#;

const NESTED_FLOW: &str = r#"{"StartAt":"Each","States":{
    "Each":{"Type":"Map","ItemProcessor":{"StartAt":"Fan","States":{
        "Fan":{"Type":"Parallel","Branches":[
            {"StartAt":"Left","States":{"Left":{"Type":"Task","Resource":"take-orders","End":true}}},
            {"StartAt":"Right","States":{"Right":{"Type":"Task","Resource":"take-orders","End":true}}}
        ],"End":true}
    }},"End":true}
}}"#;

const BASE_ENGINE_WORKERS: usize = 8;
const BASE_TASK_WORKERS: usize = 8;
const JOB_BATCH: usize = 4;
const POLL_INTERVAL: Duration = Duration::from_millis(1);
const TERMINAL_POLL: Duration = Duration::from_millis(1);
const BENCH_TIMEOUT: Duration = Duration::from_secs(300);
const WORKER_STOP_TIMEOUT: Duration = Duration::from_secs(5);

const BATCHES: [usize; 3] = [128, 256, 512];
const SWEEP_BATCH: usize = 128;
const SWEEP_WORKERS: [usize; 4] = [1, 4, 8, 16];
const NESTED_ITEMS: usize = 3;

struct Workers {
    stop: Arc<AtomicBool>,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl Workers {
    async fn spawn(engine: &Engine, count: usize, resource: &'static str) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let handles = (0..count)
            .map(|index| {
                let engine = engine.clone();
                let stop = Arc::clone(&stop);
                let worker = format!("worker-{index}");
                tokio::spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let claimed = engine
                            .poll_jobs(&worker, resource, JOB_BATCH)
                            .await
                            .expect("polling jobs succeeds");
                        for job in claimed {
                            match engine
                                .complete_job(job.meta.key(), &worker, json!({"handled": index}))
                                .await
                            {
                                Ok(_) => {}
                                Err(
                                    ExecutionError::InvalidRequest(_) | ExecutionError::NotFound(_),
                                ) => {}
                                Err(error) => panic!("a claimed job settles: {error}"),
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

struct Bench {
    runtime: tokio::runtime::Runtime,
    workers: Option<Workers>,
    engine: Engine,
    dirs: TestDirs,
}

impl Bench {
    fn new(
        flow_name: &str,
        definition: &str,
        engine_workers: usize,
        workers: Option<usize>,
    ) -> Self {
        let dirs = TestDirs::open();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_time()
            .build()
            .expect("the benchmark runtime builds");
        let engine = runtime.block_on(async {
            let engine = EngineBuilder::new(open_log(&dirs.log), open_storage(&dirs.storage))
                .worker_count(engine_workers)
                .build()
                .await
                .expect("the engine builds");
            engine
                .create_flow(flow_name, definition)
                .await
                .expect("the flow is created");
            flow_once_at(&engine, flow_name, 1).await;
            engine
        });
        let workers =
            workers.map(|count| runtime.block_on(Workers::spawn(&engine, count, "take-orders")));
        Self {
            runtime,
            workers,
            engine,
            dirs,
        }
    }

    fn run_batch(&self, flow_name: &str, batch: usize, input: Value) {
        self.runtime.block_on(async {
            let names: Vec<_> = (0..batch)
                .map(|index| format!("{flow_name}-{index}"))
                .collect();
            let creations: Vec<_> = names
                .iter()
                .cloned()
                .map(|name| {
                    let engine = self.engine.clone();
                    let input = input.clone();
                    let flow_name = flow_name.to_string();
                    tokio::spawn(async move {
                        engine
                            .create_execution(name, flow_name, None, Some(input))
                            .await
                    })
                })
                .collect();
            for creation in creations {
                creation
                    .await
                    .expect("the create task finishes")
                    .expect("the execution is created");
            }
            tokio::time::timeout(BENCH_TIMEOUT, async {
                loop {
                    let mut all_terminal = true;
                    for name in &names {
                        let Some(row) = self
                            .engine
                            .get_execution(name)
                            .await
                            .expect("the read succeeds")
                        else {
                            all_terminal = false;
                            continue;
                        };
                        assert!(
                            !row.status.state.is_terminal()
                                || matches!(row.status.state, ExecutionState::Completed(_)),
                            "{name} ended without completing: {:?}",
                            row.status.state
                        );
                        if !row.status.state.is_terminal() {
                            all_terminal = false;
                        }
                    }
                    if all_terminal {
                        break;
                    }
                    tokio::time::sleep(TERMINAL_POLL).await;
                }
            })
            .await
            .expect("every execution becomes terminal before the timeout");
        });
    }

    fn shutdown(self) {
        let Self {
            runtime,
            workers,
            engine,
            dirs,
        } = self;
        if let Some(workers) = workers {
            runtime.block_on(workers.stop());
        }
        drop(runtime);
        drop(engine);
        drop(dirs);
    }
}

#[derive(Clone)]
struct Scenario {
    flow_name: &'static str,
    definition: &'static str,
    engine_workers: usize,
    workers: Option<usize>,
    batch: usize,
    input: Value,
}

fn benchmark_batch(c: &mut Criterion, group_name: &str, name: &str, scenario: &Scenario) {
    let mut group = c.benchmark_group(group_name);
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(3));
    group.throughput(Throughput::Elements(scenario.batch as u64));
    group.bench_function(name, |bencher| {
        bencher.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let env = Bench::new(
                    scenario.flow_name,
                    scenario.definition,
                    scenario.engine_workers,
                    scenario.workers,
                );
                let start = Instant::now();
                env.run_batch(scenario.flow_name, scenario.batch, scenario.input.clone());
                total += start.elapsed();
                env.shutdown();
            }
            total
        });
    });
    group.finish();
}

fn engine_throughput(c: &mut Criterion) {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::ERROR)
        .try_init();
    let pass = Scenario {
        flow_name: "pass-chain",
        definition: PASS_CHAIN_FLOW,
        engine_workers: BASE_ENGINE_WORKERS,
        workers: None,
        batch: SWEEP_BATCH,
        input: json!({"value": 1}),
    };
    for batch in BATCHES {
        let scenario = Scenario {
            batch,
            ..pass.clone()
        };
        benchmark_batch(
            c,
            "engine",
            &format!("pass_chain_5_batch_{batch}"),
            &scenario,
        );
    }
    for workers in SWEEP_WORKERS
        .into_iter()
        .filter(|workers| *workers != BASE_ENGINE_WORKERS)
    {
        let scenario = Scenario {
            engine_workers: workers,
            ..pass.clone()
        };
        benchmark_batch(
            c,
            "engine",
            &format!("pass_chain_5_engine_workers_{workers}_batch_{SWEEP_BATCH}"),
            &scenario,
        );
    }

    let task = Scenario {
        flow_name: "task",
        definition: TASK_FLOW,
        engine_workers: BASE_ENGINE_WORKERS,
        workers: Some(BASE_TASK_WORKERS),
        batch: SWEEP_BATCH,
        input: json!({"order": 1}),
    };
    for batch in BATCHES {
        let scenario = Scenario {
            batch,
            ..task.clone()
        };
        benchmark_batch(c, "engine", &format!("task_batch_{batch}"), &scenario);
    }
    for workers in SWEEP_WORKERS
        .into_iter()
        .filter(|workers| *workers != BASE_TASK_WORKERS)
    {
        let scenario = Scenario {
            workers: Some(workers),
            ..task.clone()
        };
        benchmark_batch(
            c,
            "engine",
            &format!("task_workers_{workers}_batch_{SWEEP_BATCH}"),
            &scenario,
        );
    }

    let items: Vec<_> = (0..NESTED_ITEMS).collect();
    let nested = Scenario {
        flow_name: "nested",
        definition: NESTED_FLOW,
        engine_workers: BASE_ENGINE_WORKERS,
        workers: Some(BASE_TASK_WORKERS),
        batch: SWEEP_BATCH,
        input: json!(items),
    };
    for batch in BATCHES {
        let scenario = Scenario {
            batch,
            ..nested.clone()
        };
        benchmark_batch(
            c,
            "engine",
            &format!("nested_map_parallel_task_batch_{batch}"),
            &scenario,
        );
    }
    for workers in SWEEP_WORKERS
        .into_iter()
        .filter(|workers| *workers != BASE_TASK_WORKERS)
    {
        let scenario = Scenario {
            workers: Some(workers),
            ..nested.clone()
        };
        benchmark_batch(
            c,
            "engine",
            &format!("nested_map_parallel_task_workers_{workers}_batch_{SWEEP_BATCH}"),
            &scenario,
        );
    }
}

criterion_group!(benches, engine_throughput);
criterion_main!(benches);
