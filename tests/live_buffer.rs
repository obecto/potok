//! A buffer for an input that does not wait: what it accepts, when it ends with an error, and what a
//! watcher sees of that.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::task::noop_waker_ref;
use potok::prelude::*;
use potok::{BufferState, Error, ErrorKind, Source, Watch, WatchedError};
use proptest::prelude::*;
use support::{OneTask, TestRuntime, delayed};

const SECOND: Duration = Duration::from_secs(1);
const YEAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// The numbers from 1 on, and how many of them were taken.
fn counted() -> (
    impl futures::Stream<Item = u64> + Send + 'static,
    Arc<AtomicUsize>,
) {
    let taken = Arc::new(AtomicUsize::new(0));
    let counter = taken.clone();
    let next = move || counter.fetch_add(1, Ordering::SeqCst) as u64 + 1;
    (stream::repeat_with(next), taken)
}

/// The state of the only buffer.
fn state(watch: &Watch) -> BufferState {
    let states = watch.steps().into_iter().filter_map(|step| step.buffer);
    let [state] = <[_; 1]>::try_from(states.collect::<Vec<_>>()).unwrap();
    state
}

fn error_of(watch: &Watch) -> Option<(ErrorKind, Option<String>)> {
    let error = state(watch).error;
    error.map(|WatchedError { kind, key, .. }| (kind, key))
}

/// The records up to the error, and the error.
fn read_all<T>(
    rt: &TestRuntime,
    mut pipeline: Pipeline<impl Source<Record = T>>,
) -> (Vec<T>, Option<Error>) {
    rt.run(async {
        let mut records = vec![];
        loop {
            match pipeline.try_next().await {
                Ok(Some(record)) => records.push(record),
                Ok(None) => return (records, None),
                Err(error) => {
                    assert!(pipeline.next().await.is_none(), "an error is the last item");
                    return (records, Some(error));
                }
            }
        }
    })
}

fn waited_too_long(error: Option<Error>) -> Option<String> {
    let error = error.expect("something waited too long");
    assert_eq!(error.kind(), ErrorKind::WaitedTooLong);
    assert_eq!(error.step().operator, "live_buffer");
    assert_eq!(error.step().location.file(), file!());
    error.key().map(str::to_owned)
}

#[test]
fn it_collects_before_anybody_reads() {
    for capacity in [1, 2, 16] {
        let rt = TestRuntime::new(capacity as u64);
        let (source, taken) = counted();
        let numbers = source.pipeline().map(|x| x * 10);
        let mut numbers = numbers.live_buffer_on(capacity, YEAR, rt.clone());
        assert_eq!(rt.settle(), 1, "the task runs already");
        assert_eq!(
            taken.load(Ordering::SeqCst),
            capacity + 1,
            "one more waits for room"
        );
        for read in 1..50 {
            assert_eq!(rt.run(numbers.try_next()).unwrap(), Some(read * 10));
            rt.settle();
            let ahead = taken.load(Ordering::SeqCst) - read as usize;
            assert_eq!(ahead, capacity + 1);
        }
    }
}

#[test]
fn a_record_that_waits_too_long_ends_the_stream_after_the_accepted_ones() {
    let rt = TestRuntime::new(1);
    let (source, taken) = counted();
    let numbers = source.keyed(|x| x * 10);
    let numbers = numbers.live_buffer_on(2, 5 * SECOND, rt.clone());
    rt.run(rt.sleep(60 * SECOND));
    assert_eq!(rt.settle(), 0, "the task has ended");
    assert_eq!(taken.load(Ordering::SeqCst), 3, "nothing is read after it");
    assert_eq!(rt.elapsed(), 60 * SECOND);
    let (records, error) = read_all(&rt, numbers);
    assert_eq!(records, [1, 2]);
    let error = error.unwrap();
    let step = error.step();
    let expected = format!("{step}: the item with key 30 waited too long for room");
    assert_eq!(error.to_string(), expected);
    assert_eq!(waited_too_long(Some(error)).as_deref(), Some("30"));
}

/// The task is polled by hand, so it is certain what comes first at the same moment.
#[test]
fn it_ends_when_the_time_has_passed_and_there_is_still_no_room() {
    let start = || {
        let task = OneTask::new();
        let numbers = stream::iter(1..).keyed(|x: &i32| *x);
        let numbers = numbers.live_buffer_on(1, 5 * SECOND, task.clone()).boxed();
        let watch = numbers.watch();
        let poll = move |after| {
            task.advance(after);
            task.poll(noop_waker_ref());
        };
        poll(Duration::ZERO);
        (numbers, watch, poll)
    };
    let read = |numbers: &mut Pipeline<potok::Boxed<'static, i32, i32>>| {
        // It gives way once after it has made room.
        let first = numbers.try_next().now_or_never();
        first.or_else(|| numbers.try_next().now_or_never())
    };

    let (_numbers, watch, poll) = start();
    poll(5 * SECOND - Duration::from_nanos(1));
    assert_eq!(error_of(&watch), None);
    poll(Duration::from_nanos(1));
    let too_long = |key: &str| Some((ErrorKind::WaitedTooLong, Some(key.to_owned())));
    assert_eq!(error_of(&watch), too_long("2"));

    // There is room when the time has passed, so the record is accepted.
    let (mut numbers, watch, poll) = start();
    assert_eq!(read(&mut numbers).unwrap().unwrap(), Some(1));
    poll(5 * SECOND);
    assert_eq!(error_of(&watch), None);
    // The next one has a time of its own.
    poll(4 * SECOND);
    assert_eq!(error_of(&watch), None);
    assert_eq!(read(&mut numbers).unwrap().unwrap(), Some(2));
    poll(SECOND);
    assert_eq!(error_of(&watch), None);
    poll(5 * SECOND);
    assert_eq!(error_of(&watch), too_long("4"));
}

/// Together they wait for much longer than one of them may.
#[test]
fn every_record_has_its_own_time() {
    let rt = TestRuntime::new(1);
    let numbers = stream::iter(0..50).pipeline();
    let mut numbers = numbers.live_buffer_on(1, 5 * SECOND, rt.clone());
    rt.run(async {
        for expected in 0..50 {
            rt.sleep(4 * SECOND).await;
            assert_eq!(numbers.try_next().await.unwrap(), Some(expected));
        }
        assert_eq!(numbers.try_next().await.unwrap(), None);
    });
}

#[test]
fn a_full_buffer_with_nothing_behind_it_does_no_harm() {
    let rt = TestRuntime::new(1);
    let quiet = stream::iter([1, 2]).chain(stream::pending()).pipeline();
    let mut quiet = quiet.live_buffer_on(2, SECOND, rt.clone());
    let watch = quiet.watch();
    rt.run(rt.sleep(YEAR));
    assert_eq!(state(&watch).filled, 2);
    assert_eq!(state(&watch).blocked, None, "nothing waits");
    assert_eq!(error_of(&watch), None);
    assert_eq!(rt.run(quiet.try_next()).unwrap(), Some(1));
    assert_eq!(rt.run(quiet.try_next()).unwrap(), Some(2));
    assert_eq!(rt.settle(), 1, "it still waits for the source");
}

#[test]
fn the_end_and_an_error_of_the_input_wait_for_any_time() {
    for max_wait in [Duration::ZERO, SECOND] {
        let rt = TestRuntime::new(1);
        let numbers = stream::iter([1, 2]).pipeline();
        let numbers = numbers.live_buffer_on(2, max_wait, rt.clone());
        rt.run(rt.sleep(YEAR));
        let (records, error) = read_all(&rt, numbers);
        assert_eq!(records, [1, 2]);
        assert!(error.is_none());

        let numbers = stream::iter([Ok(1), Ok(2), Err("connection lost")]);
        let numbers = numbers.pipeline().try_map(|x| x);
        let numbers = numbers.live_buffer_on(2, max_wait, rt.clone());
        let watch = numbers.watch();
        rt.run(rt.sleep(YEAR));
        assert_eq!(error_of(&watch), None);
        let (records, error) = read_all(&rt, numbers);
        assert_eq!(records, [1, 2]);
        assert_eq!(error.unwrap().kind(), ErrorKind::StepFailed);
        assert_eq!(rt.settle(), 0);
    }
}

#[test]
fn a_signal_takes_a_place_and_waits_like_a_record() {
    let rt = TestRuntime::new(1);
    let events = [
        Event::Record(1, 'a'),
        Event::CompleteTo(4),
        Event::CompleteTo(7),
        Event::Record(9, 'b'),
    ];
    let events = potok::from_events(stream::iter(events));
    let events = events.live_buffer_on(2, SECOND, rt.clone());
    rt.run(rt.sleep(2 * SECOND));
    let events: Vec<_> = rt.run(events.into_events().collect());
    let [Ok(first), Ok(second), Err(error)] = <[_; 3]>::try_from(events).unwrap() else {
        panic!("two events have room");
    };
    assert_eq!(first, Event::Record(1, 'a'));
    assert_eq!(second, Event::CompleteTo(4));
    assert_eq!(waited_too_long(Some(error)).as_deref(), Some("7"));
}

#[test]
fn without_patience_the_first_record_without_room_is_an_error() {
    let rt = TestRuntime::new(1);
    let numbers = stream::iter(1..).keyed(|x: &i32| *x);
    let numbers = numbers.live_buffer_on(3, Duration::ZERO, rt.clone());
    let watch = numbers.watch();
    assert_eq!(rt.settle(), 0, "no time has to pass");
    assert_eq!(error_of(&watch).unwrap().1.as_deref(), Some("4"));
    let (records, error) = read_all(&rt, numbers);
    assert_eq!(records, [1, 2, 3]);
    assert_eq!(waited_too_long(error).as_deref(), Some("4"));
    assert_eq!(rt.elapsed(), Duration::ZERO);
}

#[test]
#[should_panic(expected = "room for at least one record")]
fn a_live_buffer_without_room_is_refused() {
    let numbers = stream::iter([1]).pipeline();
    let _ = numbers.live_buffer_on(0, SECOND, TestRuntime::new(0));
}

/// Before the task has run, while it waits for room and while it waits for the source.
#[test]
fn a_drop_before_the_first_read_stops_the_task() {
    for (has_started, capacity) in [(false, 1), (true, 1), (true, 5)] {
        let rt = TestRuntime::new(1);
        let alive = Arc::new(());
        let guard = alive.clone();
        let source = stream::iter([1, 2]).chain(stream::pending()).map(move |x| {
            let _ = &guard;
            x
        });
        let numbers = source.pipeline();
        let numbers = numbers.live_buffer_on(capacity, YEAR, rt.clone());
        let watch = numbers.watch();
        if has_started {
            assert_eq!(rt.settle(), 1);
            assert_eq!(state(&watch).blocked.is_some(), capacity == 1);
        }
        assert_eq!(Arc::strong_count(&alive), 2);
        drop(numbers);
        assert_eq!(rt.settle(), 0);
        assert_eq!(Arc::strong_count(&alive), 1, "the source is dropped too");
        assert_eq!(rt.elapsed(), Duration::ZERO, "it does not wait any more");
        assert_eq!(error_of(&watch), None);
        assert_eq!(state(&watch).filled, 0);
    }
}

/// There is room for a long time, so only the count of the records ends a turn.
#[test]
fn a_source_that_is_always_ready_lets_others_run() {
    let rt = TestRuntime::new(1);
    let (source, taken) = counted();
    let numbers = source.pipeline().live_buffer_on(100_000, YEAR, rt.clone());
    assert_eq!(rt.step(), 1, "the task has given way");
    let before = taken.load(Ordering::SeqCst);
    assert!((1..1000).contains(&before), "{before} records in one turn");
    drop(numbers);
    assert_eq!(rt.settle(), 0);
    assert_eq!(taken.load(Ordering::SeqCst), before);
}

#[test]
fn a_task_that_stops_early_is_not_an_end() {
    let rt = TestRuntime::new(1);
    let numbers = stream::iter([1, 2, 3]).pipeline().map(|x| {
        assert!(x < 3, "a mistake in the program");
        x
    });
    let numbers = numbers.live_buffer_on(5, SECOND, rt.clone());
    let (records, error) = read_all(&rt, numbers);
    assert_eq!(records, [1, 2]);
    let error = error.unwrap();
    assert_eq!(error.kind(), ErrorKind::TaskStopped);
    assert_eq!(error.step().operator, "live_buffer");
}

/// The error stands where the record that found no room would stand.
#[test]
fn a_merge_gives_the_earlier_records_of_the_other_input_first() {
    let rt = TestRuntime::new(1);
    let live = stream::iter([10, 20, 30, 40]).keyed(|x| *x);
    let live = live.live_buffer_on(2, SECOND, rt.clone());
    let other = stream::iter([5, 15, 25, 29, 31, 35]).keyed(|x| *x);
    rt.run(rt.sleep(2 * SECOND));
    let (records, error) = read_all(&rt, live.merge(other));
    assert_eq!(records, [5, 10, 15, 20, 25, 29]);
    assert_eq!(waited_too_long(error).as_deref(), Some("30"));
}

#[test]
fn a_watcher_sees_the_error_at_once_and_after_the_end() {
    let rt = TestRuntime::new(1);
    let numbers = stream::iter(1..).keyed(|x: &i32| *x);
    let mut numbers = numbers.live_buffer_on(2, 5 * SECOND, rt.clone());
    let watch = numbers.watch();
    let look = || {
        let state = state(&watch);
        assert_eq!(state.capacity, 2);
        (state.filled, state.blocked, state.error.is_some())
    };
    assert_eq!(look(), (0, None, false));
    rt.run(rt.sleep(4 * SECOND));
    assert_eq!(look(), (2, Some(4 * SECOND), false), "one waits");
    rt.run(rt.sleep(2 * SECOND));
    assert_eq!(look(), (2, None, true), "nothing waits any more");
    let expected = (ErrorKind::WaitedTooLong, Some("3".to_owned()));
    assert_eq!(error_of(&watch), Some(expected.clone()));

    assert_eq!(rt.run(numbers.try_next()).unwrap(), Some(1));
    assert_eq!(look(), (1, None, true));
    assert_eq!(rt.run(numbers.try_next()).unwrap(), Some(2));
    assert_eq!(look(), (0, None, true), "the error takes no place");
    assert!(rt.run(numbers.try_next()).is_err());
    assert_eq!(look(), (0, None, true));
    drop(numbers);
    assert_eq!(look(), (0, None, true));
    assert_eq!(error_of(&watch), Some(expected));
}

#[test]
fn a_watcher_sees_the_error_of_a_pipeline_that_was_dropped() {
    let rt = TestRuntime::new(1);
    let numbers = stream::iter(1..).pipeline();
    let numbers = numbers.live_buffer_on(2, SECOND, rt.clone());
    let watch = numbers.watch();
    rt.run(rt.sleep(2 * SECOND));
    drop(numbers);
    assert_eq!(state(&watch).filled, 0);
    let without_key = (ErrorKind::WaitedTooLong, None);
    assert_eq!(error_of(&watch), Some(without_key));
}

/// A reader that waits gets the error as soon as it has the accepted records.
#[test]
fn a_reader_in_another_task_is_woken() {
    for seed in 0..50 {
        let rt = TestRuntime::new(seed);
        let numbers = stream::iter(1..).keyed(|x: &i32| *x);
        let numbers = numbers.live_buffer_on(1, SECOND, rt.clone());
        let runtime = rt.clone();
        // The step after the buffer takes one record and is busy with it for too long.
        let slow = numbers.map_async(
            move |x| {
                let runtime = runtime.clone();
                async move {
                    runtime.sleep(3 * SECOND).await;
                    x
                }
            },
            1,
        );
        let (records, error) = read_all(&rt, slow);
        assert_eq!(
            waited_too_long(error).unwrap(),
            (records.len() + 1).to_string()
        );
        assert!(records.iter().copied().eq(1..=records.len() as i32));
    }
}

/// What should come out, or `None` if room and the end of the time come at the same moment. The
/// position is that of the item that waits too long.
///
/// Item `i` is asked for when the one before it is accepted, and comes `delays[i]` later. The reader
/// asks for it `pauses[i]` after it has got the one before.
fn first_to_wait_too_long(
    delays: &[u64],
    pauses: &[u64],
    capacity: usize,
    max_wait: u64,
) -> Option<Option<usize>> {
    let (mut accepted, mut taken) = (0, Vec::new());
    for (position, delay) in delays.iter().enumerate() {
        let came = accepted + delay;
        let room = position
            .checked_sub(capacity)
            .map_or(0, |other| taken[other]);
        if room == came + max_wait && max_wait > 0 {
            return None;
        }
        if room > came + max_wait {
            return Some(Some(position));
        }
        // Without patience, it also depends on who comes first at one moment.
        if max_wait == 0 && room == came && position >= capacity {
            return None;
        }
        accepted = came.max(room);
        let asked = taken.last().unwrap_or(&0) + pauses[position % pauses.len()];
        taken.push(accepted.max(asked));
    }
    Some(None)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn it_ends_exactly_when_an_item_has_waited_too_long(
        delays in prop::collection::vec(prop_oneof![Just(0), 0_u64..20], 0..30),
        pauses in prop::collection::vec(prop_oneof![Just(0), 0_u64..40], 1..10),
        signals in prop::collection::vec(prop::bool::weighted(0.2), 30),
        capacity in 1_usize..5,
        max_wait in prop_oneof![1 => Just(0), 6 => 1_u64..60],
        seed: u64,
    ) {
        let expected = first_to_wait_too_long(&delays, &pauses, capacity, max_wait);
        let rt = TestRuntime::new(seed);
        let event = |position: usize| match signals[position] {
            true => Event::CompleteTo(position),
            false => Event::Record(position, position),
        };
        let count = delays.len();
        let events = delays.into_iter().enumerate();
        let events: Vec<_> = events.map(|(position, delay)| (delay, event(position))).collect();
        let events = potok::from_events(delayed(&rt, events));
        let max_wait = Duration::from_millis(max_wait);
        let events = events.live_buffer_on(capacity, max_wait, rt.clone());
        let watch = events.watch();
        let mut events = events.into_events();
        let (mut seen, mut error) = (0, None);
        for pause in pauses.iter().cycle() {
            rt.run(rt.sleep(Duration::from_millis(*pause)));
            let state = state(&watch);
            prop_assert!(state.filled <= capacity);
            prop_assert!(state.blocked.is_none() || state.filled == capacity);
            let failed_before = state.error;
            match rt.run(events.next()) {
                Some(Ok(item)) => {
                    prop_assert_eq!(item, event(seen));
                    seen += 1;
                }
                Some(Err(end)) => {
                    let watched = error_of(&watch);
                    prop_assert_eq!(watched, Some((end.kind(), end.key().map(str::to_owned))));
                    error = Some(end);
                    break;
                }
                None => {
                    prop_assert!(failed_before.is_none());
                    break;
                }
            }
        }
        match &error {
            // Only this item is missing, and those after it.
            Some(error) => {
                prop_assert_eq!(error.kind(), ErrorKind::WaitedTooLong);
                prop_assert_eq!(error.key().map(str::to_owned), Some(seen.to_string()));
            }
            None => prop_assert_eq!(seen, count),
        }
        if let Some(position) = expected {
            prop_assert_eq!(error.map(|_| seen), position);
        }
        drop(events);
        prop_assert_eq!(rt.settle(), 0);
    }
}
