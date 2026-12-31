//! What a program sees of a pipeline while it runs.

mod support;

use std::any::Any;
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use futures::FutureExt;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::task::noop_waker_ref;
use potok::prelude::{Event, IntoPipeline, Pipeline, Runtime, merge, stream as function, union};
use potok::{BufferState, Source, Watch};
use proptest::prelude::*;
use support::{OneTask, TestRuntime, delayed, within_limit};

const SECOND: Duration = Duration::from_secs(1);

/// The names of the steps. Each place has to be in this file and not inside potok.
fn operators(pipeline: &Pipeline<impl Source>) -> Vec<&'static str> {
    let steps = pipeline.watch().steps();
    for step in &steps {
        assert_eq!(step.step.location.file(), file!(), "{}", step.step);
    }
    steps.iter().map(|step| step.step.operator).collect()
}

fn buffers(watch: &Watch) -> Vec<BufferState> {
    let steps = watch.steps().into_iter();
    steps.filter_map(|step| step.buffer).collect()
}

/// Capacity, fill level, blocked time in seconds and last key of the only buffer.
fn only_buffer(watch: &Watch) -> (usize, usize, Option<u64>, Option<String>) {
    let [state] = <[_; 1]>::try_from(buffers(watch)).unwrap();
    let blocked = state.blocked.map(|blocked| blocked.as_secs());
    (state.capacity, state.filled, blocked, state.last_key)
}

#[test]
fn every_operator_is_listed_after_its_inputs() {
    let rt = TestRuntime::new(0);
    let one = || stream::iter([1]).pipeline();
    let keyed = || stream::iter([1]).keyed(|x| *x);

    let chain = one()
        .map(|x| x)
        .try_map(Ok::<_, potok::Error>)
        .map_async(std::future::ready, 2)
        .try_map_async(|x| std::future::ready(Ok::<_, potok::Error>(x)), 2)
        .on_error(|_| Ok(None))
        .filter(|_| true)
        .accumulate(0, |sum, x| *sum += x)
        .map(|x| [x])
        .flatten()
        .chunks(2)
        .flatten()
        .sliding(2)
        .map(|last| last[0])
        .buffer_on(1, rt.clone())
        .live_buffer_on(1, SECOND, rt.clone())
        .keyed(|x| *x)
        .named("numbers")
        .boxed();
    assert_eq!(
        operators(&chain),
        [
            "pipeline",
            "map",
            "try_map",
            "map_async",
            "try_map_async",
            "filter",
            "accumulate",
            "map",
            "flatten",
            "chunks",
            "flatten",
            "sliding",
            "map",
            "buffer",
            "live_buffer",
            "keyed"
        ]
    );

    let groups = stream::iter([1_u64])
        .keyed(|x| *x)
        .group_by(|x| *x, 9)
        .idle(5)
        .window(10)
        .records(3);
    assert_eq!(
        operators(&groups),
        ["pipeline", "keyed", "group_by", "window"]
    );
    let groups = one().group_by(|x| *x, 9).accumulate(0, |sum, x| *sum += x);
    assert_eq!(operators(&groups), ["pipeline", "group_by", "accumulate"]);
    let groups = one().graph(|x| x.group_by(|x| *x, 9).accumulate(0, |sum, x| *sum += x));
    assert_eq!(operators(&groups), ["pipeline", "group_by", "accumulate"]);

    let groups = one().group_by(|x| *x, 9).changes();
    assert_eq!(operators(&groups), ["pipeline", "group_by", "changes"]);
    let groups = one().graph(|x| x.group_by(|x| *x, 9).changes());
    assert_eq!(operators(&groups), ["pipeline", "group_by", "changes"]);

    let filtered = || one().filter(|_| true);
    let both = ["pipeline", "filter", "pipeline"];
    assert_eq!(
        operators(&filtered().combine_latest(one())),
        [&both[..], &["combine_latest"]].concat()
    );
    assert_eq!(
        operators(&filtered().with_latest_from(one())),
        [&both[..], &["with_latest_from"]].concat()
    );
    assert_eq!(
        operators(&filtered().union(one())),
        [&both[..], &["union"]].concat()
    );
    let selected = one().filter_map(Some).skip(0).skip_while(|_| false);
    let selected = selected.changes().unique(1).take(9);
    let selected = selected.take_while(|_| true);
    assert_eq!(
        operators(&selected.take_until(filtered())),
        [
            "pipeline",
            "filter_map",
            "skip",
            "skip_while",
            "changes",
            "unique",
            "take",
            "take_while",
            "pipeline",
            "filter",
            "take_until"
        ]
    );
    assert_eq!(
        operators(&filtered().concat(one())),
        ["pipeline", "filter", "pipeline", "concat"]
    );
    assert_eq!(
        operators(&keyed().merge(keyed())),
        ["pipeline", "keyed", "pipeline", "keyed", "merge"]
    );

    assert_eq!(
        operators(&keyed().map(|x| x).join_as_of(keyed())),
        [
            "pipeline",
            "keyed",
            "map",
            "pipeline",
            "keyed",
            "join_as_of"
        ]
    );

    let sorted = || one().sort_by_time(|x: &i32| *x, 1, 1);
    assert_eq!(operators(&sorted()), ["pipeline", "sort_by_time"]);
    assert_eq!(
        operators(&sorted().on_late(drop)),
        ["pipeline", "sort_by_time"]
    );
    let sorted = stream::iter([Event::Record(1_u32, 1)]).pipeline();
    assert_eq!(
        operators(&sorted.sort_events(1, 1)),
        ["pipeline", "sort_events"]
    );

    let source = || stream::iter([1_u32]).keyed(|x| *x);
    assert_eq!(
        operators(&source().window(5).every(1).with_empty().records(1)),
        ["pipeline", "keyed", "window"]
    );
    assert_eq!(
        operators(&source().session(5).records(1)),
        ["pipeline", "keyed", "session"]
    );

    let events = || stream::iter([Event::Record(1, 1)]);
    assert_eq!(operators(&potok::from_events(events())), ["from_events"]);
    let events = events().map(Ok::<_, potok::Error>);
    assert_eq!(
        operators(&potok::try_from_events(events)),
        ["try_from_events"]
    );
    assert_eq!(
        operators(&function(async |out| {
            out.send(1).await;
            Ok(())
        })),
        ["stream"]
    );
}

#[test]
fn the_steps_of_a_graph_are_listed() {
    let numbers = stream::iter([1]).pipeline().graph(|n| {
        let list = n.map(|n| [n]).try_map(Ok::<_, potok::Error>).flatten();
        let sum = list.accumulate(0, |sum, n| *sum += n);
        let pairs = list.filter(|_| true).combine_latest(sum);
        let pairs = pairs.with_latest_from(list);
        let lists = pairs.chunks(2).sliding(2);
        lists
            .filter_map(Some)
            .skip(0)
            .skip_while(|_| false)
            .changes()
            .unique(1)
    });
    assert_eq!(
        operators(&numbers),
        [
            "pipeline",
            "map",
            "try_map",
            "flatten",
            "accumulate",
            "filter",
            "combine_latest",
            "with_latest_from",
            "chunks",
            "sliding",
            "filter_map",
            "skip",
            "skip_while",
            "changes",
            "unique"
        ]
    );
}

/// A list is one step, however many inputs it has.
#[test]
fn the_inputs_of_a_list_keep_their_order() {
    let rt = TestRuntime::new(0);
    let input = |capacity| {
        let numbers = stream::iter(0..9).keyed(|x| *x);
        numbers.buffer_on(capacity, rt.clone())
    };
    let capacities = |watch: &Watch| -> Vec<_> {
        let buffers = buffers(watch).into_iter();
        buffers.map(|buffer| buffer.capacity).collect()
    };
    let merged = merge([1, 2, 3, 4, 5].map(input));
    assert_eq!(capacities(&merged.watch()), [1, 2, 3, 4, 5]);
    assert_eq!(operators(&merged).len(), 5 * 3 + 1);
    assert_eq!(operators(&merged).last(), Some(&"merge"));

    // The inputs take turns, so their places inside change with every record.
    let mut joined = union([1, 2, 3].map(input));
    for _ in 0..4 {
        rt.run(joined.try_next()).unwrap();
        assert_eq!(capacities(&joined.watch()), [1, 2, 3]);
    }
    assert_eq!(operators(&joined).last(), Some(&"union"));

    let none = merge(Vec::<Pipeline<potok::Boxed<'static, i32, i32>>>::new());
    assert_eq!(operators(&none), ["merge"]);
}

#[test]
fn a_step_has_its_place_in_the_program() {
    let numbers = stream::iter([1]).pipeline().map(|x| x);
    let numbers = numbers.graph(|n| n.filter(|_| true));
    let line = line!();
    let steps = numbers.watch().steps();
    let places = steps.iter().map(|step| step.step.location);
    assert!(places.clone().all(|place| place.file() == file!()));
    let lines: Vec<_> = places.map(|place| place.line()).collect();
    assert_eq!(lines, [line - 2, line - 2, line - 1]);
}

#[test]
fn a_buffer_shows_its_level_the_wait_and_the_last_key() {
    let rt = TestRuntime::new(1);
    let mut numbers = stream::iter(1..=5)
        .keyed(|x| x * 10)
        .buffer_on(2, rt.clone());
    let watch = numbers.watch();
    let mut read = || {
        let number = rt.run(numbers.try_next()).unwrap();
        rt.settle();
        number
    };
    assert_eq!(only_buffer(&watch), (2, 0, None, None), "before the start");
    assert_eq!(read(), Some(1));
    // The reader has the first record, but it may still be working on it.
    assert_eq!(only_buffer(&watch), (2, 2, Some(0), None));
    rt.run(rt.sleep(7 * SECOND));
    assert_eq!(only_buffer(&watch), (2, 2, Some(7), None));
    assert_eq!(read(), Some(2));
    let key = |key: &str| Some(key.to_owned());
    assert_eq!(
        only_buffer(&watch),
        (2, 2, Some(0), key("10")),
        "there was room in between, so a new wait began"
    );
    assert_eq!(read(), Some(3));
    rt.run(rt.sleep(SECOND));
    // Records 4 and 5 wait, and the end has no room yet.
    assert_eq!(only_buffer(&watch), (2, 2, Some(1), key("20")));
    assert_eq!(read(), Some(4));
    assert_eq!(only_buffer(&watch), (2, 2, None, key("30")));
    assert_eq!(read(), Some(5));
    assert_eq!(only_buffer(&watch), (2, 1, None, key("40")));
    assert_eq!(read(), None);
    assert_eq!(
        only_buffer(&watch),
        (2, 0, None, key("50")),
        "after the end"
    );
}

/// Reading the clock for each record would cost time that only a watcher has a use for.
#[test]
fn nobody_reads_the_clock_until_somebody_watches() {
    let rt = TestRuntime::new(1);
    let mut numbers = stream::iter(0..).pipeline().buffer_on(2, rt.clone());
    for _ in 0..10 {
        rt.run(numbers.try_next()).unwrap();
        rt.settle();
        rt.run(rt.sleep(SECOND));
    }
    assert_eq!(rt.clock_reads(), 0);

    // The task has been waiting for a second, but nobody has measured that.
    let watch = numbers.watch();
    assert_eq!(only_buffer(&watch), (2, 2, Some(0), None));
    rt.run(rt.sleep(3 * SECOND));
    numbers.watch();
    assert_eq!(
        only_buffer(&watch).2,
        Some(3),
        "a second watcher changes nothing"
    );
    rt.run(numbers.try_next()).unwrap();
    rt.settle();
    rt.run(rt.sleep(SECOND));
    assert_eq!(only_buffer(&watch).2, Some(1), "a new wait");
}

/// A wait ends when there is room, not when the task before the buffer notices it.
#[test]
fn a_wait_ends_as_soon_as_there_is_room() {
    let rt = TestRuntime::new(1);
    let mut numbers = stream::iter(0..).pipeline().buffer_on(1, rt.clone());
    let watch = numbers.watch();
    rt.run(numbers.try_next()).unwrap();
    rt.settle();
    assert_eq!(only_buffer(&watch), (1, 1, Some(0), None));
    // Takes the record out and gives way before it returns it.
    assert!(numbers.try_next().now_or_never().is_none());
    assert_eq!(only_buffer(&watch), (1, 0, None, None));
}

#[test]
fn the_buffer_before_a_slow_step_is_the_full_one() {
    let rt = TestRuntime::new(4);
    let numbers = stream::iter(0..100).pipeline().buffer_on(3, rt.clone());
    // The function hides what it reads, so its input has a handle of its own.
    let before = numbers.watch();
    let clock = rt.clone();
    let slow = function(async move |out| {
        let mut numbers = numbers;
        while let Some(number) = numbers.try_next().await? {
            clock.sleep(SECOND).await;
            out.send(number).await;
        }
        Ok(())
    });
    let mut slow = slow.buffer_on(4, rt.clone());
    let after = slow.watch();
    assert_eq!(operators(&slow), ["stream", "buffer"]);
    for _ in 0..10 {
        rt.run(slow.try_next()).unwrap();
        assert_eq!(only_buffer(&after).1, 0);
        rt.settle();
        assert_eq!(only_buffer(&before).1, 3);
    }
}

#[test]
fn another_task_can_watch() {
    let rt = TestRuntime::new(9);
    let numbers = delayed(&rt, (0..10).map(|x| (0, x))).pipeline();
    let mut numbers = numbers.buffer_on(4, rt.clone());
    let watch = numbers.watch();
    let levels = Arc::new(Mutex::new(Vec::new()));
    let (clock, seen) = (rt.clone(), levels.clone());
    rt.spawn(Box::pin(async move {
        for _ in 0..5 {
            clock.sleep(SECOND).await;
            seen.lock().unwrap().push(only_buffer(&watch).1);
        }
    }));
    rt.run(async {
        rt.sleep(SECOND / 2).await;
        numbers.try_next().await.unwrap();
        rt.sleep(10 * SECOND).await;
    });
    assert_eq!(*levels.lock().unwrap(), [4; 5]);
}

/// Looks at the pipeline when it is used and when the last copy of it is dropped.
struct Looking(Watch);

impl Looking {
    fn waker(watch: &Watch) -> Waker {
        Arc::new(Self(watch.clone())).into()
    }
}

impl Wake for Looking {
    fn wake(self: Arc<Self>) {
        self.0.steps();
    }
}

impl Drop for Looking {
    fn drop(&mut self) {
        self.0.steps();
    }
}

/// The code of a waker belongs to the program or its runtime, so it must not run under a lock.
#[test]
fn a_waker_can_look_at_the_pipeline() {
    within_limit(|| {
        // Each poll of the reader puts a new waker in the place of the last one.
        let task = OneTask::new();
        let mut quiet = stream::pending::<i32>()
            .pipeline()
            .buffer_on(1, task.clone());
        let watch = quiet.watch();
        for _ in 0..3 {
            let waker = Looking::waker(&watch);
            let next = quiet.poll_next_unpin(&mut Context::from_waker(&waker));
            assert!(next.is_pending());
        }
        drop(quiet);
        task.stop();

        // The same for the task, which waits for room from its second poll on.
        let mut numbers = stream::iter(0..).pipeline().buffer_on(1, task.clone());
        let watch = numbers.watch();
        let read = |numbers: &mut Pipeline<_>| {
            let waker = Looking::waker(&watch);
            let _ = numbers.poll_next_unpin(&mut Context::from_waker(&waker));
        };
        read(&mut numbers);
        for _ in 0..4 {
            task.poll(&Looking::waker(&watch));
        }
        assert!(only_buffer(&watch).2.is_some(), "it waits");
        read(&mut numbers);
        assert!(only_buffer(&watch).2.is_none(), "there is room");
        task.poll(&Looking::waker(&watch));
        task.poll(&Looking::waker(&watch));
        assert!(only_buffer(&watch).2.is_some(), "it waits again");
        drop(numbers);
        task.stop();
    });
}

/// A runtime may poll a task without a reason. The wait began at the call of `watch` or before, and
/// must not start anew.
#[test]
fn a_poll_without_a_reason_does_not_start_a_new_wait() {
    let task = OneTask::new();
    let mut numbers = stream::iter(0..).pipeline().buffer_on(1, task.clone());
    assert!(numbers.next().now_or_never().is_none(), "it only starts");
    task.poll(noop_waker_ref());
    task.poll(noop_waker_ref());
    let watch = numbers.watch();
    for _ in 0..3 {
        task.advance(SECOND);
        task.poll(noop_waker_ref());
    }
    assert_eq!(only_buffer(&watch).2, Some(3));
}

/// The task can fill the buffer while another thread is inside the first call of `watch`.
#[test]
fn a_wait_does_not_begin_before_the_buffer_is_full() {
    let task = OneTask::new();
    let mut numbers = stream::iter(0..).pipeline().buffer_on(1, task.clone());
    assert!(numbers.next().now_or_never().is_none(), "it only starts");
    let other = task.clone();
    task.replace_next_reading(move || {
        let now = other.now();
        other.advance(5 * SECOND);
        other.poll(noop_waker_ref());
        other.poll(noop_waker_ref());
        now
    });
    let watch = numbers.watch();
    assert_eq!(only_buffer(&watch), (1, 1, Some(0), None));
    task.advance(SECOND);
    assert_eq!(only_buffer(&watch).2, Some(1));
}

/// One wait can end and the next one begin while a watcher looks. The new one has only just begun, so
/// nothing of the old one may be shown.
#[test]
fn a_wait_is_never_shown_as_longer_than_it_was() {
    for the_clock_is_read_first in [false, true] {
        let task = OneTask::new();
        let mut numbers = stream::iter(0..).pipeline().buffer_on(1, task.clone());
        let watch = numbers.watch();
        assert!(numbers.next().now_or_never().is_none(), "it only starts");
        task.poll(noop_waker_ref());
        task.poll(noop_waker_ref());
        task.advance(2 * SECOND);
        assert_eq!(only_buffer(&watch).2, Some(2));

        let numbers = Arc::new(Mutex::new(numbers));
        let (other, reader) = (task.clone(), numbers.clone());
        task.replace_next_reading(move || {
            let first = other.now();
            assert!(reader.lock().unwrap().next().now_or_never().is_none());
            other.advance(5 * SECOND);
            other.poll(noop_waker_ref());
            other.poll(noop_waker_ref());
            if the_clock_is_read_first {
                first
            } else {
                other.now()
            }
        });
        let blocked = || buffers(&watch)[0].blocked;
        assert_eq!(blocked(), Some(Duration::ZERO), "a new wait");
        assert_eq!(blocked(), Some(Duration::ZERO), "the clock stands still");
    }
}

#[test]
fn a_task_that_was_stopped_does_not_wait() {
    let task = OneTask::new();
    let mut numbers = stream::iter(0..).pipeline().buffer_on(1, task.clone());
    let watch = numbers.watch();
    assert!(numbers.next().now_or_never().is_none(), "it only starts");
    task.poll(noop_waker_ref());
    task.poll(noop_waker_ref());
    assert!(only_buffer(&watch).2.is_some());
    task.stop();
    assert_eq!(only_buffer(&watch), (1, 1, None, None));
}

/// A handle that is kept for longer than the pipeline must not keep its records.
#[test]
fn a_watcher_does_not_keep_records() {
    let rt = TestRuntime::new(2);
    let record = Arc::new(());
    let mut records = stream::repeat(record.clone())
        .pipeline()
        .buffer_on(3, rt.clone());
    let watch = records.watch();
    rt.run(records.try_next()).unwrap();
    rt.settle();
    assert_eq!(only_buffer(&watch).1, 3);
    drop(records);
    assert_eq!(only_buffer(&watch), (3, 0, None, None));
    assert_eq!(rt.settle(), 0);
    assert_eq!(Arc::strong_count(&record), 1);
}

/// The reader can go while the task is about to send, here from inside the source.
#[test]
fn a_record_that_comes_after_the_reader_has_gone_is_dropped() {
    let rt = TestRuntime::new(2);
    let record = Arc::new(());
    let reader: Arc<Mutex<Option<Box<dyn Any + Send>>>> = Arc::default();
    let (copy, gone) = (record.clone(), reader.clone());
    let mut records = stream::iter(0..)
        .pipeline()
        .map(move |x| {
            if x == 2 {
                drop(gone.lock().unwrap().take());
            }
            copy.clone()
        })
        .buffer_on(1, rt.clone())
        .boxed();
    let watch = records.watch();
    rt.run(records.try_next()).unwrap();
    // The next read makes room, so the task reads record 2 while the reader is in the box.
    let _ = records.try_next().now_or_never();
    rt.step();
    let _ = records.try_next().now_or_never();
    *reader.lock().unwrap() = Some(Box::new(records));
    rt.settle();
    assert!(reader.lock().unwrap().is_none(), "the source dropped it");
    assert_eq!(only_buffer(&watch).1, 0);
    assert_eq!(Arc::strong_count(&record), 1);
}

proptest! {
    /// Every level is possible, and a wait is shown only for a full buffer.
    #[test]
    fn the_numbers_fit_together(
        items in prop::collection::vec((prop_oneof![Just(0), 0_u64..20], any::<u16>()), 0..40),
        pauses in prop::collection::vec(prop_oneof![Just(0), 0_u64..20], 1..10),
        capacities in (1_usize..5, 1_usize..5),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let count = items.len();
        let items = items.into_iter().enumerate().map(|(index, (delay, _))| (delay, index));
        let items = items.collect::<Vec<_>>();
        let mut numbers = delayed(&rt, items)
            .keyed(|index| *index)
            .buffer_on(capacities.0, rt.clone())
            .map(|index| index)
            .buffer_on(capacities.1, rt.clone());
        let watch = numbers.watch();
        for (read, pause) in pauses.iter().cycle().enumerate() {
            rt.run(rt.sleep(Duration::from_millis(*pause)));
            let states = buffers(&watch);
            for (state, capacity) in states.iter().zip([capacities.0, capacities.1]) {
                prop_assert_eq!(state.capacity, capacity);
                prop_assert!(state.filled <= capacity);
                prop_assert!(state.blocked.is_none() || state.filled == capacity);
            }
            // The reader has finished with all records but the last one.
            let last = read.checked_sub(2).map(|last| last.to_string());
            prop_assert_eq!(&states[1].last_key, &last);
            if rt.run(numbers.try_next()).unwrap().is_none() {
                prop_assert_eq!(read, count);
                break;
            }
        }
    }
}
