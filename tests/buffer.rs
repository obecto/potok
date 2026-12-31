//! Buffers: room, order, waiting, the end and dropping.

mod support;

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::task::{ArcWake, noop_waker_ref, waker};
use potok::ErrorKind;
use potok::prelude::*;
use proptest::prelude::*;
use support::{OneTask, TestRuntime, delayed};

/// Wakes nobody and panics instead.
struct Broken;

impl ArcWake for Broken {
    fn wake_by_ref(_: &Arc<Self>) {
        panic!("a mistake in a runtime");
    }
}

/// An endless source that counts how many records were taken from it.
fn counted() -> (
    impl futures::Stream<Item = usize> + Send + 'static,
    Arc<AtomicUsize>,
) {
    let taken = Arc::new(AtomicUsize::new(0));
    let counter = taken.clone();
    (
        stream::repeat_with(move || counter.fetch_add(1, Ordering::SeqCst)),
        taken,
    )
}

#[test]
fn a_fast_source_waits_for_a_slow_reader() {
    for capacity in [1, 2, 16] {
        let rt = TestRuntime::new(capacity as u64);
        let (source, taken) = counted();
        let mut numbers = source.pipeline().buffer_on(capacity, rt.clone());
        assert_eq!(rt.settle(), 0, "nothing starts before the first read");
        assert_eq!(taken.load(Ordering::SeqCst), 0);
        for read in 0..50 {
            assert_eq!(rt.run(numbers.try_next()).unwrap(), Some(read));
            rt.settle();
            let waiting = taken.load(Ordering::SeqCst) - (read + 1);
            assert_eq!(
                waiting, capacity,
                "the buffer fills up to its capacity and no further"
            );
        }
    }
}

#[test]
fn several_buffers_add_up() {
    let rt = TestRuntime::new(7);
    let (source, taken) = counted();
    let numbers = source
        .pipeline()
        .buffer_on(3, rt.clone())
        .map(|x| x)
        .buffer_on(4, rt.clone());
    let mut numbers = numbers.map(|x| x);
    for read in 0..20 {
        assert_eq!(rt.run(numbers.try_next()).unwrap(), Some(read));
        assert_eq!(rt.settle(), 2);
        assert_eq!(taken.load(Ordering::SeqCst) - (read + 1), 3 + 4);
    }
}

#[test]
#[should_panic(expected = "room for at least one record")]
fn a_buffer_without_room_is_refused() {
    let _ = stream::iter([1])
        .pipeline()
        .buffer_on(0, TestRuntime::new(0));
}

#[test]
fn dropping_stops_a_task_that_waits_for_room() {
    let rt = TestRuntime::new(1);
    let (source, taken) = counted();
    let mut numbers = source.pipeline().buffer_on(2, rt.clone());
    rt.run(numbers.try_next()).unwrap();
    assert_eq!(rt.settle(), 1);
    let before = taken.load(Ordering::SeqCst);
    drop(numbers);
    assert_eq!(rt.settle(), 0);
    assert_eq!(taken.load(Ordering::SeqCst), before);
}

/// The reader goes while the source, which always has a record ready, makes one. The task must not ask
/// for another, because a source or a step can have side effects.
#[test]
fn nothing_is_read_after_the_reader_has_gone() {
    for (capacity, is_live) in [(2, false), (1000, false), (2, true), (1000, true)] {
        let task = OneTask::new();
        let reader: Arc<Mutex<Option<Box<dyn Any + Send>>>> = Arc::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let (gone, counter) = (reader.clone(), calls.clone());
        let numbers = stream::iter(0..).pipeline().map(move |x| {
            counter.fetch_add(1, Ordering::SeqCst);
            if x == 1 {
                drop(gone.lock().unwrap().take());
            }
        });
        let mut numbers = match is_live {
            false => numbers.buffer_on(capacity, task.clone()).boxed(),
            true => numbers
                .live_buffer_on(capacity, Duration::ZERO, task.clone())
                .boxed(),
        };
        assert!(numbers.next().now_or_never().is_none(), "it only starts");
        *reader.lock().unwrap() = Some(Box::new(numbers));
        for _ in 0..3 {
            task.poll(noop_waker_ref());
        }
        assert!(reader.lock().unwrap().is_none(), "`map` dropped it");
        let calls = calls.load(Ordering::SeqCst);
        assert_eq!(calls, 2, "capacity {capacity}, live: {is_live}");
    }
}

#[test]
fn dropping_stops_tasks_that_wait_for_a_quiet_source() {
    let rt = TestRuntime::new(1);
    let alive = Arc::new(());
    let guard = alive.clone();
    let source = stream::iter([1]).chain(stream::pending()).map(move |x| {
        let _ = &guard;
        x
    });
    let numbers = source
        .pipeline()
        .buffer_on(2, rt.clone())
        .map(|x| x)
        .buffer_on(2, rt.clone());
    let mut numbers = numbers;
    assert_eq!(rt.run(numbers.try_next()).unwrap(), Some(1));
    assert_eq!(rt.settle(), 2);
    drop(numbers);
    assert_eq!(rt.settle(), 0);
    assert_eq!(Arc::strong_count(&alive), 1, "the source is dropped too");
}

#[test]
fn no_task_is_left_after_the_end_or_an_error() {
    for last in [Ok(3), Err("connection lost")] {
        let rt = TestRuntime::new(3);
        let source = stream::iter([Ok(1), Ok(2), last]).pipeline().try_map(|x| x);
        let mut numbers = source.buffer_on(8, rt.clone());
        let results: Vec<_> = rt.run(numbers.by_ref().collect());
        assert_eq!(results[..2].iter().flatten().collect::<Vec<_>>(), [&1, &2]);
        assert_eq!(results[2].as_ref().ok(), last.ok().as_ref());
        assert_eq!(results.len(), 3);
        assert_eq!(rt.settle(), 0);
    }
}

#[test]
fn a_task_that_stops_early_does_not_look_like_the_end() {
    let rt = TestRuntime::new(3);
    let source = stream::iter([1, 2, 3]).pipeline().map(|x| {
        assert!(x != 3, "this panic belongs to the test");
        x
    });
    let results: Vec<_> = rt.run(source.buffer_on(8, rt.clone()).collect());
    let line = line!() - 1;
    assert_eq!(results.iter().flatten().collect::<Vec<_>>(), [&1, &2]);
    let error = results.last().unwrap().as_ref().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TaskStopped);
    assert_eq!(
        (error.step().operator, error.step().location.line()),
        ("buffer", line)
    );
}

/// Each read is dropped unless it has a record at once, also when it has just taken one out.
#[test]
fn a_cancelled_read_loses_nothing() {
    for capacity in [1, 3] {
        let rt = TestRuntime::new(2);
        let numbers = stream::iter(0..50).pipeline();
        let mut numbers = numbers.buffer_on(capacity, rt.clone());
        let mut seen = Vec::new();
        let mut cancelled = 0;
        loop {
            match numbers.try_next().now_or_never() {
                Some(Ok(Some(x))) => seen.push(x),
                Some(end) => break assert_eq!(end.unwrap(), None),
                None => cancelled += 1,
            }
            rt.settle();
        }
        assert!(seen.into_iter().eq(0..50));
        assert!(cancelled > 10);
    }
}

/// The step after the buffer is busy for 1 second. Without the buffer this would take 6 seconds.
#[test]
fn the_steps_before_a_buffer_go_on_while_the_reader_is_busy() {
    let rt = TestRuntime::new(5);
    let numbers = delayed(&rt, [(1000, 1), (1000, 2), (1000, 3)]).pipeline();
    let mut numbers = numbers.buffer_on(1, rt.clone());
    rt.run(async {
        while numbers.try_next().await.unwrap().is_some() {
            rt.sleep(Duration::from_secs(1)).await;
        }
    });
    assert_eq!(rt.elapsed(), Duration::from_secs(4));
}

#[test]
fn a_waker_that_panics_loses_no_record() {
    let task = OneTask::new();
    let mut numbers = stream::iter([1, 2]).pipeline().buffer_on(1, task.clone());
    assert!(numbers.try_next().now_or_never().is_none());
    task.poll(noop_waker_ref());
    task.poll(&waker(Arc::new(Broken)));
    let read = || numbers.try_next().now_or_never();
    let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(read));
    assert!(read.is_err(), "it has woken the task");
    // From here on the task has a waker that works.
    task.poll(noop_waker_ref());
    let first = numbers.try_next().now_or_never();
    assert_eq!(first.unwrap().unwrap(), Some(1));
}

proptest! {
    #[test]
    fn buffers_change_neither_the_records_nor_their_order(
        items in prop::collection::vec((prop_oneof![Just(0), 0_u64..20], any::<u16>()), 0..60),
        pauses in prop::collection::vec(prop_oneof![Just(0), 0_u64..20], 1..10),
        (first, second) in (1_usize..6, 1_usize..6),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let expected: Vec<_> = items.iter().map(|(_, x)| u32::from(*x) + 1).collect();
        let numbers = delayed(&rt, items)
            .pipeline()
            .buffer_on(first, rt.clone())
            .map(|x| u32::from(x) + 1)
            .buffer_on(second, rt.clone());
        let mut numbers = numbers;
        let mut seen = Vec::new();
        rt.run(async {
            for pause in pauses.iter().cycle() {
                rt.sleep(Duration::from_millis(*pause)).await;
                match numbers.try_next().await.unwrap() {
                    Some(x) => seen.push(x),
                    None => break,
                }
            }
        });
        prop_assert_eq!(seen, expected);
        prop_assert_eq!(rt.settle(), 0);
    }

    /// Keys and signals keep their place too, so a merge behind buffers gives the same result.
    #[test]
    fn a_merge_behind_buffers_gives_the_same_result(
        left in prop::collection::vec((0_u64..20, 0_u32..4), 0..20),
        right in prop::collection::vec((0_u64..20, 0_u32..4), 0..20),
        capacity in 1_usize..5,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let timed = |steps: Vec<(u64, u32)>, name: char| {
            let mut time = 0;
            let add = |(delay, step)| { time += step; (delay, (time, name)) };
            steps.into_iter().map(add).collect::<Vec<_>>()
        };
        let (left, right) = (timed(left, 'l'), timed(right, 'r'));
        let mut expected: Vec<_> = left.iter().chain(&right).map(|(_, record)| *record).collect();
        expected.sort_by_key(|record| record.0);
        let left = delayed(&rt, left).keyed(|r| r.0).buffer_on(capacity, rt.clone());
        let right = delayed(&rt, right).keyed(|r| r.0).buffer_on(capacity, rt.clone());
        let merged: Vec<_> = rt.run(left.merge(right).try_collect()).unwrap();
        prop_assert_eq!(merged, expected);
    }
}
