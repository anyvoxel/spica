//! The sample object driven end to end through the public API: a counter is requested, the runtime
//! walks it to its max on its own, and an engine built over a log that already holds work resumes from
//! it.

use std::sync::Arc;
use std::time::Duration;

use spica_engine::{
    Batch, Counter, Engine, EngineBuilder, Event, InMemoryLogStream, InMemoryStorage, LogStream,
};

/// Wait until `name` holds `value`. §5.3 gives the engine no completion notification — progress is
/// observed by reading the projection — so the test polls it.
async fn wait_for(engine: &Engine, name: &str, value: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let counter = engine.get(name).await.expect("the read succeeds");
        if counter
            .as_ref()
            .is_some_and(|counter| counter.value == value)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the counter never reached {value}: {counter:?}"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// How many entries the log stream holds, counted by reading until it runs out.
async fn entries(logstream: &dyn LogStream) -> u64 {
    let mut count = 0;
    while logstream
        .stream_read(count + 1)
        .await
        .expect("the read succeeds")
        .is_some()
    {
        count += 1;
    }
    count
}

/// The request path, and the settle behind it: the chain carries the counter to its max and then stops
/// on its own.
#[tokio::test]
async fn a_requested_counter_walks_to_its_max_and_then_settles() {
    let logstream = Arc::new(InMemoryLogStream::default());
    let engine = EngineBuilder::new(logstream.clone(), Arc::new(InMemoryStorage::default()))
        .build()
        .await
        .expect("the engine builds");

    engine.submit("c", 4).expect("the request is queued");
    wait_for(&engine, "c", 4).await;

    // A counter that has arrived keeps producing tasks — its own last change comes back around the
    // chain — so the entry count is what shows those tasks find nothing left to write.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        entries(logstream.as_ref()).await,
        5,
        "one creation and four advances, and nothing after"
    );
}

/// Requests arriving while the engine is busy are taken anyway: intake does not queue behind execution.
#[tokio::test]
async fn requests_arriving_while_the_engine_runs_are_all_taken() {
    let engine = EngineBuilder::new(
        Arc::new(InMemoryLogStream::default()),
        Arc::new(InMemoryStorage::default()),
    )
    .build()
    .await
    .expect("the engine builds");

    engine.submit("a", 3).expect("the request is queued");
    engine.submit("b", 2).expect("the request is queued");
    wait_for(&engine, "a", 3).await;
    wait_for(&engine, "b", 2).await;
}

/// The restart path: an engine built over a log that already holds an unfinished counter folds it into
/// the projection, scans it, and carries on from where the log left off.
#[tokio::test]
async fn a_restart_resumes_from_what_the_log_already_holds() {
    let logstream = Arc::new(InMemoryLogStream::default());
    let seeded = Counter {
        name: "c".to_string(),
        value: 2,
        max: 4,
    };
    logstream
        .append(&Batch::new(vec![Event::created(seeded)]))
        .await
        .expect("the seeded append succeeds");

    let engine = EngineBuilder::new(logstream.clone(), Arc::new(InMemoryStorage::default()))
        .build()
        .await
        .expect("the engine builds");
    wait_for(&engine, "c", 4).await;

    assert_eq!(
        entries(logstream.as_ref()).await,
        3,
        "the seeded entry plus two advances"
    );
}
