//! Operators return to the runtime although their input always has a record ready.
//!
//! An operator that does not would keep these tests busy forever, so each one runs under a limit
//! on another thread.

mod support;

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures::Stream;
use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::task::{ArcWake, noop_waker_ref, waker};
use potok::prelude::*;
use support::{TestRuntime, within_limit};

/// More than this without giving way is too much. Every test uses operators that stop far earlier.
const TOO_MANY: usize = 1000;

struct Wakes(AtomicUsize);

impl ArcWake for Wakes {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// An endless source that is always ready, and how many items were taken from it.
fn endless<T>(
    item: impl Fn(usize) -> T + Send,
) -> (impl Stream<Item = T> + Send, Arc<AtomicUsize>) {
    let taken = Arc::new(AtomicUsize::new(0));
    let counter = taken.clone();
    let source = stream::repeat_with(move || item(counter.fetch_add(1, Ordering::SeqCst)));
    (source, taken)
}

/// Reads a stream whose source never waits, several times until it gives way.
fn gives_way(name: &str, stream: impl Stream, taken: &AtomicUsize) {
    let mut stream = pin!(stream);
    let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
    let waker = waker(wakes.clone());
    for turn in 1..=5 {
        let before = taken.load(Ordering::SeqCst);
        while let Poll::Ready(item) = stream.as_mut().poll_next(&mut Context::from_waker(&waker)) {
            assert!(item.is_some(), "{name} ended");
        }
        let taken = taken.load(Ordering::SeqCst) - before;
        assert!(taken > 0, "{name} does not go on");
        assert!(taken < TOO_MANY, "{name} took {taken} records in one turn");
        let wakes = wakes.0.load(Ordering::SeqCst);
        assert_eq!(wakes, turn, "{name} asks to be continued");
    }
}

#[test]
fn a_step_that_leaves_out_every_record() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        gives_way("filter", source.pipeline().filter(|_| false), &taken);

        let (source, taken) = endless(|x| x);
        let graph = source.pipeline().graph(|x| x.filter(|_| false));
        gives_way("graph", graph, &taken);

        let (source, taken) = endless(|_| [0; 0]);
        gives_way("flatten", source.pipeline().flatten(), &taken);

        let (source, taken) = endless(|_| [0; 0]);
        let graph = source.pipeline().graph(|x| x.flatten());
        gives_way("flatten in a graph", graph, &taken);
    });
}

/// Each step leaves out so few records in a row that it would not give way on its own.
#[test]
fn many_steps_that_leave_out_some_records() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let steps = source
            .pipeline()
            .filter(|x| x % 100 == 0)
            .filter(|x| x % 10_000 == 0)
            .filter(|x| x % 1_000_000 == 0)
            .filter(|_| false);
        gives_way("a chain", steps, &taken);
    });
}

#[test]
fn a_source_that_sends_only_signals() {
    fn signals() -> (
        Pipeline<impl Stream<Item = potok::EventResult<usize, usize>> + Unpin>,
        Arc<AtomicUsize>,
    ) {
        let (source, taken) = endless(|_| Event::CompleteTo(7));
        (potok::from_events(source), taken)
    }
    within_limit(|| {
        let (source, taken) = signals();
        gives_way("reading", source, &taken);

        // The first signal goes on, and all the others repeat it.
        let empty = || potok::from_events(stream::empty());
        let (source, taken) = signals();
        gives_way("merge, left", source.merge(empty()).into_events(), &taken);
        let (source, taken) = signals();
        gives_way("merge, right", empty().merge(source).into_events(), &taken);
    });
}

/// With results as well, because the task that fills the quiet input may need the thread.
#[test]
fn a_busy_input_beside_a_quiet_one() {
    within_limit(|| {
        let quiet = || stream::pending::<usize>().pipeline();
        let one = || stream::iter([7]).chain(stream::pending()).pipeline();
        let busy = || {
            let (source, taken) = endless(|x| x);
            (source.pipeline(), taken)
        };

        let (source, taken) = busy();
        gives_way("combine, left", source.combine_latest(quiet()), &taken);
        let (source, taken) = busy();
        gives_way("combine, right", quiet().combine_latest(source), &taken);
        let (source, taken) = busy();
        gives_way("combine, results", one().combine_latest(source), &taken);

        let (source, taken) = busy();
        gives_way("latest, main", source.with_latest_from(quiet()), &taken);
        let (source, taken) = busy();
        gives_way("latest, other", quiet().with_latest_from(source), &taken);
        let (source, taken) = busy();
        gives_way("latest, results", source.with_latest_from(one()), &taken);

        let (source, taken) = busy();
        gives_way("union, left", source.union(quiet()), &taken);
        let (source, taken) = busy();
        gives_way("union, right", quiet().union(source), &taken);
    });
}

#[test]
fn a_sink() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let sink = source.pipeline().map(|x| x + 1).sink(drop);
        gives_way("sink", stream::once(sink), &taken);
    });
}

/// The reader goes away while the task before the buffer is busy for the first time.
#[test]
fn a_dropped_buffer_stops_a_busy_task() {
    within_limit(|| {
        for keep in [false, true] {
            let rt = TestRuntime::new(0);
            let (source, taken) = endless(|x| x);
            let buffer = source.pipeline().filter(move |_| keep);
            let mut buffer = Box::pin(buffer.buffer_on(100_000, rt.clone()));
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(buffer.as_mut().poll_next(&mut cx).is_pending());
            for _ in 0..3 {
                assert_eq!(rt.step(), 1, "the task gives way");
            }
            drop(buffer);
            assert_eq!(rt.settle(), 0);
            assert!(taken.load(Ordering::SeqCst) < TOO_MANY);
        }
    });
}

#[test]
fn giving_way_loses_nothing() {
    within_limit(|| {
        let numbers = || stream::iter(0..20_000).pipeline();
        let expected: Vec<_> = (0..20_000).filter(|x| x % 700 == 0).collect();
        let kept = numbers().filter(|x| x % 700 == 0);
        assert_eq!(block_on(kept.try_collect::<Vec<_>>()).unwrap(), expected);

        let some = |x| (x % 700 == 0).then_some(x);
        let flat = numbers().map(some).flatten();
        assert_eq!(block_on(flat.try_collect::<Vec<_>>()).unwrap(), expected);
        let graph = numbers().graph(move |x| x.map(some).flatten());
        assert_eq!(block_on(graph.try_collect::<Vec<_>>()).unwrap(), expected);

        let empty = stream::empty().pipeline();
        let union = numbers().union(empty);
        let all = block_on(union.try_collect::<Vec<_>>()).unwrap();
        assert!(all.into_iter().eq(0..20_000));
        let mut seen = Vec::new();
        block_on(numbers().sink(|x| seen.push(x))).unwrap();
        assert!(seen.into_iter().eq(0..20_000));
    });
}
