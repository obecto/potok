//! Operators return to the runtime although their input always has a record ready.
//!
//! An operator that does not would keep these tests busy forever, so each one runs under a limit
//! on another thread.

mod support;

use std::cell::Cell;
use std::future::{pending, ready};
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

/// Reads a stream whose source never waits, several times until it gives way. It asks for each of
/// them once.
fn gives_way(name: &str, stream: impl Stream, taken: &AtomicUsize) {
    let wakes = wakes_per_turn(name, stream, taken);
    assert_eq!(wakes, [1; 5], "{name} asks to be continued");
}

fn wakes_per_turn(name: &str, stream: impl Stream, taken: &AtomicUsize) -> [usize; 5] {
    let mut stream = pin!(stream);
    let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
    let waker = waker(wakes.clone());
    std::array::from_fn(|_| {
        let before = taken.load(Ordering::SeqCst);
        while let Poll::Ready(item) = stream.as_mut().poll_next(&mut Context::from_waker(&waker)) {
            assert!(item.is_some(), "{name} ended");
        }
        let taken = taken.load(Ordering::SeqCst) - before;
        assert!(taken > 0, "{name} does not go on");
        assert!(taken < TOO_MANY, "{name} took {taken} records in one turn");
        wakes.0.swap(0, Ordering::SeqCst)
    })
}

#[test]
fn a_step_that_leaves_out_every_record() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        gives_way("filter", source.pipeline().filter(|_| false), &taken);

        let (source, taken) = endless(|x| x);
        let graph = source.pipeline().graph(|x| x.filter(|_| false));
        gives_way("graph", graph, &taken);

        let fail = |_| Err::<i32, _>("broken");
        let (source, taken) = endless(|x| x);
        let skipped = source.pipeline().try_map(fail).on_error(|_| Ok(None));
        gives_way("on_error", skipped, &taken);

        let (source, taken) = endless(|x| x);
        let source = source.pipeline();
        let skipped = source.graph(|x| x.try_map(fail).on_error(|_| Ok(None)));
        gives_way("on_error in a graph", skipped, &taken);

        let (source, taken) = endless(|x| x);
        let failing = source.pipeline().try_map_async(|x| ready(fail(x)), 4);
        let skipped = failing.on_error(|_| Ok(None));
        gives_way("on_error of async calls", skipped, &taken);

        let (source, taken) = endless(|x| x);
        gives_way(
            "filter_map",
            source.pipeline().filter_map(|_| None::<()>),
            &taken,
        );

        let (source, taken) = endless(|x| x);
        gives_way("skip", source.pipeline().skip(usize::MAX), &taken);

        let (source, taken) = endless(|x| x);
        gives_way("skip_while", source.pipeline().skip_while(|_| true), &taken);

        let (source, taken) = endless(|_| 1);
        gives_way("changes", source.pipeline().changes().skip(1), &taken);

        let (source, taken) = endless(|_| 1);
        let known = stream::iter([1]).chain(source).pipeline();
        gives_way("unique", known.unique(1).skip(1), &taken);

        let (source, taken) = endless(|_| [0; 0]);
        gives_way("flatten", source.pipeline().flatten(), &taken);

        let (source, taken) = endless(|_| [0; 0]);
        let graph = source.pipeline().graph(|x| x.flatten());
        gives_way("flatten in a graph", graph, &taken);
    });
}

/// The first call never ends, so nothing comes out, however much the step reads. A wake-up can also
/// come from the calls, so there can be several.
#[test]
fn async_calls_that_hold_everything_back() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let calls = source.pipeline().map_async(|_| pending::<()>(), usize::MAX);
        let wakes = wakes_per_turn("map_async", calls, &taken);
        assert!(!wakes.contains(&0), "{wakes:?}");

        let (source, taken) = endless(|time| match time {
            0 => Event::Record(time, ()),
            _ => Event::CompleteTo(time),
        });
        let calls = potok::from_events(source).map_async(|()| pending::<()>(), usize::MAX);
        let wakes = wakes_per_turn("map_async with signals", calls, &taken);
        assert!(!wakes.contains(&0), "{wakes:?}");
    });
}

/// Nothing is left out here. The one who reads has to give way, whatever they do with the records.
#[test]
fn a_step_that_keeps_every_record() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let steps = source.pipeline().map(|x| x + 1).map(|x| x * 2);
        gives_way("a loop", steps, &taken);

        let (source, taken) = endless(|x| x);
        let steps = source.pipeline().map(|x| x + 1).map(|x| x * 2);
        gives_way("a loop over events", steps.into_events(), &taken);

        let (source, taken) = endless(|x| x);
        let steps = source.pipeline().map_async(ready, 4);
        gives_way("a loop over async calls", steps, &taken);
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
        Pipeline<impl potok::Source<Key = usize, Record = usize>>,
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

/// Signals that say nothing new, or that do not count.
#[test]
fn signals_without_a_result() {
    within_limit(|| {
        let signals = || endless(|_| Event::<i32, i32>::CompleteTo(1));
        let (second, taken) = signals();
        let first = potok::from_events(stream::iter([Event::CompleteTo(1)]));
        let mut both = first.concat(potok::from_events(second)).into_events();
        let first = both.poll_next_unpin(&mut Context::from_waker(noop_waker_ref()));
        assert!(matches!(first, Poll::Ready(Some(Ok(Event::CompleteTo(1))))));
        gives_way("concat", both, &taken);

        let (other, taken) = signals();
        let quiet = stream::pending::<i32>().pipeline();
        let until = quiet.take_until(potok::from_events(other));
        gives_way("take_until", until, &taken);
    });
}

/// The busy input gives no result here: its records are skipped, or replace one another.
#[test]
fn a_join_with_a_busy_input() {
    within_limit(|| {
        let one = |time: usize| stream::iter([time]).chain(stream::pending()).keyed(|x| *x);
        let (source, taken) = endless(|x| x);
        let skipped = source.keyed(|x| *x).join_as_of(one(usize::MAX));
        gives_way("join_as_of, main", skipped, &taken);

        let (source, taken) = endless(|x| x);
        let replaced = one(usize::MAX).join_as_of(source.keyed(|x| *x));
        gives_way("join_as_of, other", replaced, &taken);

        let (source, taken) = endless(|_| Event::<usize, usize>::CompleteTo(7));
        let signals = one(usize::MAX).join_as_of(potok::from_events(source));
        gives_way("join_as_of, signals", signals, &taken);
    });
}

#[test]
fn sorting_without_a_result() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let held = source
            .pipeline()
            .sort_by_time(|x| *x, usize::MAX, usize::MAX);
        gives_way("sort_by_time, all held", held, &taken);

        let (source, taken) = endless(|x| if x == 0 { 9_u64 } else { 0 });
        let late = source.pipeline().sort_by_time(|x| *x, 1, 1).on_late(drop);
        gives_way("sort_by_time, all late", late, &taken);
    });
}

#[test]
fn a_window_that_does_not_end() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let window = source.keyed(|x| *x).window(usize::MAX);
        gives_way("window", window.accumulate((), |_, _| ()), &taken);

        let (source, taken) = endless(|x| x);
        let session = source.keyed(|x| *x).session(2);
        gives_way("session", session.accumulate((), |_, _| ()), &taken);

        let (source, taken) = endless(|x| x);
        let window = source
            .keyed(|x| *x)
            .graph(|x| x.window(usize::MAX).accumulate((), |_, _| ()));
        gives_way("window in a graph", window, &taken);
    });
}

/// One record ends all the empty windows before it, whether something reads them or not.
#[test]
fn a_long_gap_in_a_graph() {
    within_limit(|| {
        for keep in [false, true] {
            let ends = stream::iter([0, COUNT]).keyed(|x| *x).graph(|r| {
                let windows = r.window(1).with_empty().accumulate((), |_, _| ());
                let longer = r.window(3).with_empty().accumulate((), |_, _| ());
                windows.combine_latest(longer).filter(move |_| keep)
            });
            let mut ends = pin!(ends);
            let (mut seen, mut in_a_row, mut pauses) = (0, 0, 0);
            loop {
                match ends
                    .as_mut()
                    .poll_next(&mut Context::from_waker(noop_waker_ref()))
                {
                    Poll::Ready(None) => break,
                    Poll::Ready(Some(_)) => (seen, in_a_row) = (seen + 1, in_a_row + 1),
                    Poll::Pending => (in_a_row, pauses) = (0, pauses + 1),
                }
                assert!(in_a_row < TOO_MANY, "{in_a_row} windows in a row");
            }
            assert!(pauses > COUNT / TOO_MANY, "{pauses} pauses");
            assert_eq!(seen > 0, keep);
        }
    });
}

#[test]
fn a_chunk_that_does_not_fill() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        gives_way("chunks", source.pipeline().chunks(usize::MAX), &taken);

        let (source, taken) = endless(|x| x);
        let chunks = source.pipeline().graph(|x| x.chunks(usize::MAX));
        gives_way("chunks in a graph", chunks, &taken);

        let signals = |x| match x {
            0 => Event::Record(0, 0),
            _ => Event::CompleteTo(7),
        };
        let (source, taken) = endless(signals);
        let chunks = potok::from_events(source).chunks(2);
        gives_way("chunks, signals", chunks, &taken);

        let (source, taken) = endless(signals);
        let chunks = potok::from_events(source).graph(|x| x.chunks(2));
        gives_way("chunks in a graph, signals", chunks, &taken);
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

/// All inputs are always ready here, so they take turns, one record each. An input that looked empty
/// once would break the pattern. No step here leaves out many records or uses up lists, as `filter`
/// and `flatten` do: those steps pause on their own.
#[test]
fn an_input_with_a_record_ready_never_looks_empty() {
    fn numbers() -> Pipeline<impl potok::Source<Key = potok::Unkeyed, Record = usize>> {
        stream::iter(0..2000).pipeline()
    }
    fn none() -> Pipeline<impl potok::Source<Key = potok::Unkeyed, Record = usize>> {
        stream::empty().pipeline()
    }
    /// Each main record meets the value that the other input has for it, read in both ways.
    fn check<S, K>(name: &str, other: impl Fn() -> Pipeline<S>)
    where
        S: potok::Source<Key = K, Record = usize>,
    {
        let expected: Vec<_> = (0..2000).map(|x| (x, x)).collect();
        let pairs = numbers().with_latest_from(other());
        let pairs: Vec<_> = block_on(pairs.try_collect()).unwrap();
        assert!(pairs == expected, "{name}, in a loop");
        let mut pairs = Vec::new();
        let sink = numbers().with_latest_from(other()).sink(|x| pairs.push(x));
        block_on(sink).unwrap();
        assert!(pairs == expected, "{name}, in a sink");
    }
    within_limit(|| {
        check("a source", numbers);
        check("map", || numbers().map(|x| x));
        check("keyed", || numbers().keyed(|x| *x));
        check("graph", || numbers().graph(|x| x.map(|x| x)));
        check("union", || numbers().union(none()));
        check("a list for `union`", || union([numbers()]));
        check("a list for `merge`", || {
            let keyed = |start| numbers().keyed(move |x| x + start);
            merge([keyed(0), keyed(5000)])
        });
        check("sort_by_time", || numbers().sort_by_time(|x| *x, 0, 1));
        check("join_as_of", || {
            let keyed = || numbers().keyed(|x| *x);
            keyed().join_as_of(keyed()).map(|(x, _)| x)
        });
        check("with_latest_from", || {
            let one = stream::iter([0]).pipeline();
            numbers().with_latest_from(one).map(|(x, _)| x)
        });
        check("combine_latest", || {
            let one = stream::iter([0]).pipeline();
            // The first record waits for the second input and is not a result of its own.
            one.combine_latest(numbers()).map(|(_, x)| x)
        });

        let even = numbers().map(|x| 2 * x);
        let odd = numbers().map(|x| 2 * x + 1);
        let both: Vec<_> = block_on(even.union(odd).try_collect()).unwrap();
        assert!(both.into_iter().eq(0..4000));

        // The left and the right value grow by one in turn.
        let pairs = numbers().combine_latest(numbers());
        let sums: Vec<_> = block_on(pairs.map(|(a, b)| a + b).try_collect()).unwrap();
        assert!(sums.into_iter().eq(0..3999));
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

        let steps = numbers().map(|x| x + 1).map(|x| x - 1);
        let all = block_on(steps.try_collect::<Vec<_>>()).unwrap();
        assert!(all.into_iter().eq(0..20_000));
        let events = stream::iter(0..20_000).keyed(|x| *x).into_events();
        let all = block_on(events.try_collect::<Vec<_>>()).unwrap();
        assert!(all.into_iter().eq((0..20_000).map(|x| Event::Record(x, x))));

        let empty = stream::empty().pipeline();
        let union = numbers().union(empty);
        let all = block_on(union.try_collect::<Vec<_>>()).unwrap();
        assert!(all.into_iter().eq(0..20_000));
        let mut seen = Vec::new();
        block_on(numbers().sink(|x| seen.push(x))).unwrap();
        assert!(seen.into_iter().eq(0..20_000));
    });
}

#[test]
fn groups_without_a_result() {
    within_limit(|| {
        let (source, taken) = endless(|x| x);
        let groups = source.pipeline().group_by(|x| x % 2, 2);
        gives_way("groups of chunks", groups.chunks(usize::MAX), &taken);

        // Each record starts a group and ends the one before it.
        let (source, taken) = endless(|x| x);
        let groups = source.keyed(|x| *x).group_by(|x| *x, 2).idle(1);
        gives_way("groups that end", groups.sliding(2), &taken);

        let (source, taken) = endless(|x| match x {
            0 => Event::Record(0, 0),
            _ => Event::CompleteTo(7),
        });
        let groups = potok::from_events(source).group_by(|x| *x, 1).chunks(2);
        gives_way("groups, signals", groups, &taken);
    });
}

/// How many groups the tests of many groups have.
const COUNT: usize = 10_000;

/// One record ends all groups before it, and none of them has a result.
#[test]
fn many_groups_that_end_at_once() {
    within_limit(|| {
        let times = (0..=COUNT).map(|x| if x < COUNT { 0_u64 } else { 9 });
        let source = stream::iter(times.enumerate()).keyed(|x| x.1);
        let groups = source.group_by(|x| x.0, COUNT).idle(5).sliding(2);
        let mut groups = pin!(groups);
        let mut turns = 0;
        while groups
            .as_mut()
            .poll_next(&mut Context::from_waker(noop_waker_ref()))
            .is_pending()
        {
            turns += 1;
        }
        // Each group takes two rounds: one for its record and one for its end.
        assert!(turns > 2 * COUNT / TOO_MANY, "{turns} turns");
    });
}

/// The name of a group. It counts how often names are cloned and dropped, on each thread.
#[derive(PartialEq, Eq, Hash)]
struct Name(usize);

thread_local!(static NAMES: Cell<usize> = const { Cell::new(0) });

impl Clone for Name {
    fn clone(&self) -> Self {
        NAMES.set(NAMES.get() + 1);
        Self(self.0)
    }
}

impl Drop for Name {
    fn drop(&mut self) {
        NAMES.set(NAMES.get() + 1);
    }
}

/// The number of all pauses would not show one long poll, so this looks at each poll. A step that
/// only moves the names is seen by its pauses between the end of the input and the next result.
fn the_end_takes_many_polls<T>(
    name: &str,
    groups: impl Stream<Item = T>,
    has_ended: &Cell<bool>,
    results: usize,
) {
    has_ended.set(false);
    let mut groups = pin!(groups);
    let (mut seen, mut pauses) = (0, 0);
    loop {
        let before = NAMES.get();
        let result = groups
            .as_mut()
            .poll_next(&mut Context::from_waker(noop_waker_ref()));
        let handled = NAMES.get() - before;
        assert!(handled < TOO_MANY, "{name} handled {handled} names at once");
        match result {
            Poll::Ready(Some(_)) => seen += 1,
            Poll::Ready(None) => break,
            Poll::Pending if has_ended.get() && seen == 0 => pauses += 1,
            Poll::Pending => {}
        }
    }
    assert_eq!(seen, results, "{name}");
    assert!(pauses > COUNT / TOO_MANY, "{name}: {pauses} pauses");
}

#[test]
fn the_end_of_many_groups() {
    within_limit(|| {
        let has_ended = &Cell::new(false);
        let groups = || {
            let end = stream::poll_fn(|_| {
                has_ended.set(true);
                Poll::Ready(None)
            });
            let source = stream::iter(0..COUNT).chain(end).keyed(|_| 1_u64);
            source.group_by(|x| Name(*x), COUNT)
        };
        the_end_takes_many_polls("chunks", groups().chunks(2), has_ended, COUNT);
        the_end_takes_many_polls("idle chunks", groups().idle(5).chunks(2), has_ended, COUNT);
        the_end_takes_many_polls("windows", groups().window(5).records(2), has_ended, COUNT);
        the_end_takes_many_polls("no results", groups().idle(5).sliding(2), has_ended, 0);
    });
}
