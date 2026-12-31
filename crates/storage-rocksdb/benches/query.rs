//! Compare the retired execution-prefix Job scan with the parent-to-children index on the same
//! projection. Each fixture holds one Execution with a growing number of Jobs, so the only variable is
//! how many rows a filter has to skip within that Execution.

use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::json;
use spica_protocol::{
    ActivityKind, ExecutionKind, Job, JobKind, JobSpec, JobState, JobStatus, ObjectMeta,
    ObjectName, ObjectRef, ObjectUid,
};
use spica_storage::{JobFilter, Storage};
use spica_storage_rocksdb::RocksDbStorage;

const SAMPLE_SIZE: usize = 30;
const WARM_UP_TIME: Duration = Duration::from_millis(500);
const MEASUREMENT_TIME: Duration = Duration::from_secs(3);

#[derive(Clone, Copy)]
struct Scenario {
    name: &'static str,
    activities: u64,
    jobs_per_activity: u64,
}

const SCENARIOS: [Scenario; 4] = [
    Scenario {
        name: "6_jobs_1_per_activity",
        activities: 6,
        jobs_per_activity: 1,
    },
    Scenario {
        name: "100_jobs_1_per_activity",
        activities: 100,
        jobs_per_activity: 1,
    },
    Scenario {
        name: "1000_jobs_1_per_activity",
        activities: 1000,
        jobs_per_activity: 1,
    },
    Scenario {
        name: "1000_jobs_10_per_activity",
        activities: 100,
        jobs_per_activity: 10,
    },
];

struct Fixture {
    _dir: tempfile::TempDir,
    storage: RocksDbStorage,
    execution: ObjectRef<ExecutionKind>,
    activity: ObjectRef<ActivityKind>,
    jobs: usize,
    jobs_per_activity: usize,
}

impl Fixture {
    fn new(scenario: Scenario, runtime: &tokio::runtime::Runtime) -> Self {
        let execution_name = ObjectName::new("run").expect("the execution name is valid");
        let execution_base = execution_name.base().clone();
        let execution =
            ObjectRef::<ExecutionKind>::new(execution_name.clone(), ObjectUid::from(1u128));
        let activity = ObjectRef::<ActivityKind>::new(
            ObjectName::generated_sequence(&execution_base, 1),
            ObjectUid::from(10u128),
        );
        let dir = tempfile::tempdir().expect("a temporary directory is available");
        let storage = RocksDbStorage::open(dir.path()).expect("the projection opens");
        let mut transaction = storage.begin_write().expect("a transaction opens");
        for activity_index in 0..scenario.activities {
            let owner = ObjectRef::<ActivityKind>::new(
                ObjectName::generated_sequence(&execution_base, activity_index + 1),
                ObjectUid::from(10u128 + u128::from(activity_index)),
            );
            for job_index in 0..scenario.jobs_per_activity {
                let sequence = activity_index * scenario.jobs_per_activity + job_index + 1;
                let name = ObjectName::generated_sequence(&execution_base, sequence);
                let job = Job {
                    meta: ObjectMeta::<JobKind>::new(
                        name,
                        ObjectUid::from(1000u128 + u128::from(sequence)),
                        100,
                        owner.clone(),
                    ),
                    spec: JobSpec {
                        resource: "pool".to_string(),
                        arguments: json!({}),
                        execution: execution.clone(),
                        stop: None,
                        attempt: 1,
                        heartbeat_seconds: None,
                    },
                    status: JobStatus {
                        attempt: 1,
                        state: JobState::Pending,
                    },
                };
                transaction.put_job(&job).expect("the fixture job stages");
            }
        }
        runtime
            .block_on(transaction.commit(0, 0))
            .expect("the fixture commits");
        Self {
            _dir: dir,
            storage,
            execution,
            activity,
            jobs: usize::try_from(scenario.activities * scenario.jobs_per_activity)
                .expect("the fixture size fits usize"),
            jobs_per_activity: usize::try_from(scenario.jobs_per_activity)
                .expect("the fixture size fits usize"),
        }
    }
}

fn assert_queries_agree(
    runtime: &tokio::runtime::Runtime,
    fixture: &Fixture,
    filter: &JobFilter,
    expected: usize,
) {
    let prefix = runtime
        .block_on(
            fixture
                .storage
                .list_jobs_with_execution_prefix(filter.clone()),
        )
        .expect("the prefix scan succeeds");
    let indexed = runtime
        .block_on(fixture.storage.list_jobs(filter.clone()))
        .expect("the indexed query succeeds");
    assert_eq!(prefix.len(), expected);
    assert_eq!(indexed, prefix);
}

fn storage_queries(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("the benchmark runtime builds");
    let fixtures: Vec<_> = SCENARIOS
        .into_iter()
        .map(|scenario| (scenario, Fixture::new(scenario, &runtime)))
        .collect();

    let mut owned = c.benchmark_group("list_jobs_owned_by");
    owned.sample_size(SAMPLE_SIZE);
    owned.warm_up_time(WARM_UP_TIME);
    owned.measurement_time(MEASUREMENT_TIME);
    for (scenario, fixture) in &fixtures {
        let filter = JobFilter::owned_by(fixture.activity.clone());
        assert_queries_agree(&runtime, fixture, &filter, fixture.jobs_per_activity);
        owned.throughput(Throughput::Elements(
            u64::try_from(fixture.jobs_per_activity).expect("the count fits u64"),
        ));
        owned.bench_function(BenchmarkId::new("prefix_scan", scenario.name), |bencher| {
            bencher.iter(|| {
                runtime
                    .block_on(
                        fixture
                            .storage
                            .list_jobs_with_execution_prefix(filter.clone()),
                    )
                    .expect("the prefix scan succeeds")
            });
        });
        owned.bench_function(BenchmarkId::new("child_index", scenario.name), |bencher| {
            bencher.iter(|| {
                runtime
                    .block_on(fixture.storage.list_jobs(filter.clone()))
                    .expect("the indexed query succeeds")
            });
        });
    }
    owned.finish();

    let mut in_execution = c.benchmark_group("list_jobs_in_execution");
    in_execution.sample_size(SAMPLE_SIZE);
    in_execution.warm_up_time(WARM_UP_TIME);
    in_execution.measurement_time(MEASUREMENT_TIME);
    for (scenario, fixture) in &fixtures {
        let filter = JobFilter::in_execution(fixture.execution.clone());
        assert_queries_agree(&runtime, fixture, &filter, fixture.jobs);
        in_execution.throughput(Throughput::Elements(
            u64::try_from(fixture.jobs).expect("the count fits u64"),
        ));
        in_execution.bench_function(BenchmarkId::new("prefix_scan", scenario.name), |bencher| {
            bencher.iter(|| {
                runtime
                    .block_on(
                        fixture
                            .storage
                            .list_jobs_with_execution_prefix(filter.clone()),
                    )
                    .expect("the prefix scan succeeds")
            });
        });
        in_execution.bench_function(BenchmarkId::new("child_index", scenario.name), |bencher| {
            bencher.iter(|| {
                runtime
                    .block_on(fixture.storage.list_jobs(filter.clone()))
                    .expect("the indexed query succeeds")
            });
        });
    }
    in_execution.finish();
}

criterion_group!(benches, storage_queries);
criterion_main!(benches);
