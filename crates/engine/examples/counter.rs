//! Run the sample object for real, outside the tests:
//!
//! ```text
//! cargo run -p spica-engine --example counter
//! ```
//!
//! It watches the two sides §5.3 splits the chain into: the projection, which a caller reads to follow
//! progress, and the log, which records what each round of reconcile wrote. Logging is this crate at
//! `debug`, so every commit shows as it lands.

use std::sync::Arc;
use std::time::Duration;

use spica_engine::{EngineBuilder, InMemoryLogStream, InMemoryStorage, LogStream};
use tokio::time::Instant;

/// The object this example watches, the value it counts up to, and how long the rounds that find nothing
/// to write are given to finish.
const NAME: &str = "c";
const MAX: u64 = 5;
const SETTLE: Duration = Duration::from_millis(20);

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();

    // Both seams are in-process, so nothing outlives this run — but the log is still the authority while
    // it runs, and the second engine below resumes from it.
    let logstream = Arc::new(InMemoryLogStream::default());
    let engine = EngineBuilder::new(logstream.clone(), Arc::new(InMemoryStorage::default()))
        .build()
        .await?;

    println!("requesting `{NAME}` to count up to {MAX}");
    engine.submit(NAME, MAX)?;

    // A request is answered by the state it produces, not by a notification, so progress is watched by
    // reading the projection — which the engine may not have written yet.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen = None;
    loop {
        let counter = engine.get(NAME).await?;
        if let Some(counter) = &counter {
            if seen != Some(counter.value) {
                seen = Some(counter.value);
                println!("  {NAME} = {}/{}", counter.value, counter.max);
            }
            if counter.value == counter.max {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("`{NAME}` never reached {MAX}: {counter:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    // The max does not end the work: the counter's own last change comes back around the chain, and the
    // rounds it raises find nothing left to write. Letting them finish is what makes the log below read
    // as one creation and one advance per step, and nothing after.
    tokio::time::sleep(SETTLE).await;
    println!("settled; the log records every state boundary:");
    dump(logstream.as_ref()).await?;

    // The projection is a cache, so a fresh engine over the same log rebuilds it: §5.3 item 3 replays the
    // log and then hands the reconcilers a synthetic Created event per object. The counter is already at
    // its max, so the round this raises has nothing to write.
    let resumed = EngineBuilder::new(logstream.clone(), Arc::new(InMemoryStorage::default()))
        .build()
        .await?;
    println!(
        "a second engine over the same log rebuilt `{NAME}` as {:?}",
        resumed.get(NAME).await?
    );
    drop(resumed);
    tokio::time::sleep(SETTLE).await;

    drop(engine);
    // Dropping the last handle ends intake, which is what stops the dispatcher; the wait lets the runtime
    // log its own stop before this process goes away.
    tokio::time::sleep(SETTLE).await;
    println!("the engine is gone, and an in-process log dies with it");
    Ok(())
}

/// Print each entry the stream holds, in the order the stream assigned positions.
async fn dump(logstream: &dyn LogStream) -> Result<(), spica_engine::ExecutionError> {
    let mut position = 1;
    while let Some((at, batch)) = logstream.stream_read(position).await? {
        for event in batch.events() {
            println!(
                "  #{at} {:?} {} = {}/{}",
                event.kind, event.counter.name, event.counter.value, event.counter.max
            );
        }
        position = at + 1;
    }
    Ok(())
}
