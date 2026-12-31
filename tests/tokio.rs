//! The adapter for Tokio, on real threads.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{ErrorKind, TokioRuntime};
use support::within_limit;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_cross_threads_in_order() {
    for capacity in [1, 3, 64] {
        let numbers = stream::iter(0..20_000_u64)
            .pipeline()
            .buffer(capacity)
            .map(|x| x + 1);
        let numbers = numbers.buffer(capacity);
        let results: Vec<_> = numbers.try_collect().await.unwrap();
        assert!(results.into_iter().eq(1..=20_000));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_and_a_list_cross_threads() {
    let numbers = |start: u64| {
        stream(async move |out| {
            for x in 0..5_000 {
                out.send(3 * x + start).await;
                if x % 1000 == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            Ok(())
        })
    };
    let inputs = [0, 1, 2].map(|start| numbers(start).keyed(|x| *x).buffer(4));
    let mut merged = merge(inputs);
    let reader = tokio::spawn(async move {
        let mut expected = 0;
        while let Some(x) = merged.try_next().await? {
            assert_eq!(x, expected);
            expected += 1;
        }
        Ok::<_, potok::Error>(expected)
    });
    assert_eq!(reader.await.unwrap().unwrap(), 15_000);
}

/// Tokio does not run a woken task elsewhere while the one that woke it goes on. If the two sides
/// of a buffer did not give way, they would take turns, one whole buffer at a time.
#[tokio::test]
async fn the_side_that_wakes_the_other_gives_way() {
    // Tokio polls the future of the test on another schedule than its tasks, so the reader is one.
    let reader = async {
        let taken = Arc::new(AtomicUsize::new(0));
        let counter = taken.clone();
        let source = stream::repeat_with(move || counter.fetch_add(1, Ordering::SeqCst));
        let mut numbers = source.pipeline().buffer(100);

        assert_eq!(numbers.try_next().await.unwrap(), Some(0));
        let ahead = taken.load(Ordering::SeqCst);
        assert!(
            ahead <= 2,
            "the first record waited until {ahead} were ready"
        );

        while taken.load(Ordering::SeqCst) < 101 {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        assert_eq!(numbers.try_next().await.unwrap(), Some(1));
        assert_eq!(
            taken.load(Ordering::SeqCst),
            102,
            "the free room was used before the next step"
        );
    };
    tokio::spawn(reader).await.unwrap();
}

#[tokio::test]
async fn a_pipeline_can_be_spawned() {
    let numbers = stream::iter([1, 2, 3])
        .keyed(|x| *x)
        .graph(|n| n.combine_latest(n.map(|x| x * 2)))
        .merge(stream::iter([(2, 0)]).keyed(|x| x.0))
        .buffer(1);
    let task = tokio::spawn(numbers.sink(drop));
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn dropping_stops_the_tasks() {
    let alive = Arc::new(());
    let guard = alive.clone();
    let source = stream::iter([1]).chain(stream::pending()).map(move |x| {
        let _ = &guard;
        x
    });
    let mut numbers = source.pipeline().buffer(1);
    assert_eq!(numbers.try_next().await.unwrap(), Some(1));
    drop(numbers);
    tokio::time::timeout(Duration::from_secs(10), async {
        while Arc::strong_count(&alive) > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the task and its source are dropped");
}

/// On a single thread, the task of the buffer runs only when the busy input gives way.
#[test]
fn a_busy_input_lets_the_other_one_start() {
    let on_one_thread = |test: fn() -> futures::future::BoxFuture<'static, ()>| {
        within_limit(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().build();
            runtime.unwrap().block_on(test());
        });
    };
    fn busy() -> Pipeline<impl potok::Source<Key = potok::Unkeyed, Record = i32> + Send> {
        stream::repeat(1).pipeline()
    }
    fn other() -> Pipeline<impl potok::Source<Key = potok::Unkeyed, Record = i32> + Send> {
        stream::iter([2]).pipeline().buffer(1)
    }
    on_one_thread(|| {
        Box::pin(async {
            let mut pairs = busy().combine_latest(other());
            assert_eq!(pairs.try_next().await.unwrap(), Some((1, 2)));
        })
    });
    on_one_thread(|| {
        Box::pin(async {
            let mut pairs = busy().with_latest_from(other());
            assert_eq!(pairs.try_next().await.unwrap(), Some((1, 2)));
        })
    });
    on_one_thread(|| {
        Box::pin(async {
            let mut both = busy().union(other());
            while both.try_next().await.unwrap() != Some(2) {}
        })
    });
}

/// Only another task can stop these, so they must let it run.
#[test]
fn a_busy_pipeline_can_be_cancelled() {
    within_limit(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build();
        runtime.unwrap().block_on(async {
            let numbers = || stream::repeat(1).pipeline();
            let short = Duration::from_millis(10);
            let sink = tokio::time::timeout(short, numbers().sink(drop));
            assert!(sink.await.is_err());
            let sink = tokio::time::timeout(short, numbers().filter(|_| false).sink(drop));
            assert!(sink.await.is_err());
        });
    });
}

/// The program reads in a loop of its own and never waits for anything else. The task is stopped by
/// another one on the same thread.
#[test]
fn a_loop_over_a_busy_pipeline_can_be_cancelled() {
    within_limit(|| {
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        runtime.unwrap().block_on(async {
            let numbers = || {
                stream::iter(0_u64..)
                    .pipeline()
                    .map(|x| x + 1)
                    .map(|x| x - 1)
            };
            let read = Arc::new(AtomicU64::new(0));

            let seen = read.clone();
            let mut records = numbers();
            let records = tokio::spawn(async move {
                while let Some(x) = records.try_next().await.unwrap() {
                    assert_eq!(x, seen.fetch_add(1, Ordering::SeqCst), "none is lost");
                }
            });
            stop(records, &read).await;

            let seen = read.clone();
            let mut events = numbers().into_events();
            let events = tokio::spawn(async move {
                while let Some(event) = events.try_next().await.unwrap() {
                    let x = seen.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(event, Event::Record(potok::Unkeyed, x), "none is lost");
                }
            });
            stop(events, &read).await;
        });
    });

    /// Lets the task read for a few turns, then stops it.
    async fn stop(task: tokio::task::JoinHandle<()>, read: &AtomicU64) {
        while read.load(Ordering::SeqCst) < 1000 && !task.is_finished() {
            tokio::task::yield_now().await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        read.store(0, Ordering::SeqCst);
    }
}

#[test]
fn a_runtime_that_shuts_down_is_not_an_end() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut numbers = stream::iter([1])
        .chain(stream::pending())
        .pipeline()
        .buffer(1);
    assert_eq!(runtime.block_on(numbers.try_next()).unwrap(), Some(1));
    drop(runtime);
    let error = futures::executor::block_on(numbers.try_next()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TaskStopped);
}

#[tokio::test(start_paused = true)]
async fn sleep_uses_the_clock_of_tokio() {
    let start = tokio::time::Instant::now();
    TokioRuntime.sleep(Duration::from_secs(3)).await;
    assert_eq!(start.elapsed(), Duration::from_secs(3));
}

#[tokio::test(start_paused = true)]
async fn now_uses_the_clock_of_tokio() {
    let start = TokioRuntime.now();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(TokioRuntime.now() - start, Duration::from_secs(3));
}

/// The timers of Tokio wake the calls, also in a task that moves between threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_calls_wait_for_tokio() {
    let numbers = stream::iter(0..200_u64).keyed(|x| *x);
    let calls = numbers.map_async(
        |x| async move {
            tokio::time::sleep(Duration::from_millis(x * 7 % 5)).await;
            x * 2
        },
        16,
    );
    let calls = calls.buffer(4).try_collect::<Vec<_>>();
    let results = tokio::time::timeout(Duration::from_secs(10), tokio::spawn(calls));
    let results = results.await.expect("no wake-up is lost").unwrap().unwrap();
    assert_eq!(results, (0..200).map(|x| x * 2).collect::<Vec<_>>());
}

/// The clock of Tokio moves only when nothing else can go on, so the test does not wait for real.
#[tokio::test(start_paused = true)]
async fn retry_pauses_on_tokio() {
    const SECOND: Duration = Duration::from_secs(1);
    let start = tokio::time::Instant::now();
    let mut calls = 0;
    let call = || {
        calls += 1;
        std::future::ready(if calls == 3 { Ok(calls) } else { Err("busy") })
    };
    let result = potok::retry(5, call, |_, failed| Some(SECOND * failed)).await;
    assert_eq!(result, Ok(3));
    assert_eq!(start.elapsed(), SECOND * 3);

    let mut calls = 0;
    let call = || {
        calls += 1;
        std::future::ready(Err::<(), _>("busy"))
    };
    let result = potok::retry(2, call, |_, _| Some(SECOND)).await;
    assert_eq!(result, Err("busy"));
    assert_eq!(calls, 2, "the limit counts all calls");
}

#[tokio::test(start_paused = true)]
async fn a_live_buffer_uses_the_clock_of_tokio() {
    const SECOND: Duration = Duration::from_secs(1);
    let live = || stream::iter(1..).pipeline().live_buffer(2, 5 * SECOND);
    let mut in_time = live();
    tokio::time::sleep(4 * SECOND).await;
    for expected in 1..5 {
        assert_eq!(in_time.try_next().await.unwrap(), Some(expected));
    }
    let mut too_late = live();
    tokio::time::sleep(6 * SECOND).await;
    assert_eq!(too_late.try_next().await.unwrap(), Some(1));
    assert_eq!(too_late.try_next().await.unwrap(), Some(2));
    let error = too_late.try_next().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WaitedTooLong);
    let text = format!("{}: an item waited too long for room", error.step());
    assert_eq!(error.to_string(), text);
}

/// It starts when it is built, so it cannot wait for a runtime.
#[test]
#[should_panic(expected = "runtime")]
fn a_live_buffer_is_built_inside_a_runtime() {
    let _ = stream::iter([1]).pipeline().live_buffer(1, Duration::ZERO);
}

/// The timers of this runtime are not enabled.
#[test]
fn a_live_buffer_that_cannot_wait_ends_with_an_error() {
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    runtime.unwrap().block_on(async {
        let live = |capacity, max_wait| {
            let numbers = stream::iter([1, 2]).pipeline();
            numbers.live_buffer(capacity, max_wait)
        };
        let short = Duration::from_millis(1);
        let has_room = live(2, short).try_collect::<Vec<_>>();
        assert_eq!(has_room.await.unwrap(), [1, 2]);
        // With no time to wait, no timer is needed.
        for (max_wait, kind) in [
            (short, ErrorKind::TaskStopped),
            (Duration::ZERO, ErrorKind::WaitedTooLong),
        ] {
            let mut numbers = live(1, max_wait);
            // The task fills the buffer and finds no room.
            tokio::task::yield_now().await;
            assert_eq!(numbers.try_next().await.unwrap(), Some(1));
            assert_eq!(numbers.try_next().await.unwrap_err().kind(), kind);
        }
    });
}

/// The reader and the task are on two threads, and there is not always room in time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_buffer_loses_nothing_without_an_error() {
    for run in 0..300 {
        let live = stream::iter(0..200_u64).keyed(|x| *x);
        let mut live = live.live_buffer(1 + run % 4, Duration::from_millis(run as u64 % 2));
        let mut seen = 0;
        loop {
            match live.try_next().await {
                Ok(Some(x)) => assert_eq!(x, seen, "in order"),
                Ok(None) => break assert_eq!(seen, 200, "the whole input"),
                Err(error) => {
                    assert_eq!(error.kind(), ErrorKind::WaitedTooLong);
                    break assert_eq!(error.key().unwrap(), seen.to_string());
                }
            }
            seen += 1;
        }
    }
}
