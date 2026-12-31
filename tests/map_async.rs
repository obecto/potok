//! Async calls that run side by side and give their results in the order of the records.

mod support;

use std::error::Error as _;
use std::future::{pending, ready};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::channel::oneshot;
use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{BoxError, Error, ErrorKind, EventResult, Source};
use proptest::prelude::*;
use support::{TestRuntime, delayed};

use Event::{CompleteTo, Record};

/// A result of a pipeline for a comparison: an error is only its key and its cause.
type Item = Result<Event<u64, u64>, (Option<String>, String)>;

fn plain(item: EventResult<u64, u64>) -> Item {
    let cause = |error: &Error| error.source().map(ToString::to_string).unwrap_or_default();
    item.map_err(|error| (error.key().map(str::to_owned), cause(&error)))
}

fn failed(key: u64, cause: &str) -> Item {
    Err((Some(key.to_string()), cause.to_owned()))
}

/// Calls that a test finishes itself, by the key of the record.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Started>>>);

/// The key, and where the answer goes until there is one.
type Started = (u64, Option<oneshot::Sender<Answer>>);

type Answer = Result<u64, &'static str>;

impl Calls {
    /// Never fails on its own: the test always answers, or the call is dropped.
    fn start(&self, key: u64) -> impl Future<Output = Answer> + Send + use<> {
        let (answer, wait) = oneshot::channel();
        self.0.lock().unwrap().push((key, Some(answer)));
        wait.map(|answer| answer.expect("the test answers"))
    }

    fn finish(&self, key: u64, answer: Answer) {
        let mut calls = self.0.lock().unwrap();
        let call = calls.iter_mut().find(|(started, _)| *started == key);
        let answers = call.unwrap().1.take().unwrap();
        answers.send(answer).expect("the call is still running");
    }

    fn started(&self) -> Vec<u64> {
        self.0.lock().unwrap().iter().map(|(key, _)| *key).collect()
    }

    /// The calls that nobody finished and that were not dropped.
    fn running(&self) -> Vec<u64> {
        let calls = self.0.lock().unwrap();
        let is_running = |(_, answer): &&Started| {
            let answer = answer.as_ref();
            answer.is_some_and(|answer| !answer.is_canceled())
        };
        calls.iter().filter(is_running).map(|call| call.0).collect()
    }
}

/// What comes without waiting. The end of the stream is `None`.
fn now(
    items: &mut (impl futures::Stream<Item = EventResult<u64, u64>> + Unpin),
) -> Vec<Option<Item>> {
    let mut all = vec![];
    while let Some(item) = items.next().now_or_never() {
        let is_end = item.is_none();
        all.push(item.map(plain));
        if is_end {
            break;
        }
    }
    all
}

fn numbers(
    events: impl IntoIterator<Item = Event<u64, u64>>,
) -> Pipeline<impl Source<Key = u64, Record = u64>> {
    let events: Vec<_> = events.into_iter().collect();
    potok::from_events(stream::iter(events))
}

fn records(keys: impl IntoIterator<Item = u64>) -> Pipeline<impl Source<Key = u64, Record = u64>> {
    numbers(keys.into_iter().map(|key| Record(key, key)))
}

/// The input says nothing after these events, but it does not end.
fn quiet(events: Vec<Event<u64, u64>>) -> Pipeline<impl Source<Key = u64, Record = u64>> {
    potok::from_events(stream::iter(events).chain(stream::pending()))
}

#[test]
fn results_come_in_the_order_of_the_records_and_without_more_input() {
    let calls = Calls::default();
    let start = calls.clone();
    let input = quiet((1..=3).map(|key| Record(key, key)).collect());
    let mut results = input
        .try_map_async(move |key| start.start(key), 5)
        .into_events();
    assert_eq!(now(&mut results), []);
    assert_eq!(calls.started(), [1, 2, 3]);
    calls.finish(3, Ok(30));
    assert_eq!(now(&mut results), []);
    calls.finish(1, Ok(10));
    assert_eq!(now(&mut results), [Some(Ok(Record(1, 10)))]);
    calls.finish(2, Ok(20));
    let rest = [Some(Ok(Record(2, 20))), Some(Ok(Record(3, 30)))];
    assert_eq!(now(&mut results), rest);
}

/// The first call is the slowest. The finished ones after it still take their places, and so does one
/// that has failed.
#[test]
fn a_finished_result_counts_until_it_comes_out() {
    let calls = Calls::default();
    let start = calls.clone();
    let mut results = records(1..=9)
        .try_map_async(move |key| start.start(key), 3)
        .on_error(|_| Ok(None))
        .into_events();
    assert_eq!(now(&mut results), []);
    calls.finish(2, Ok(20));
    calls.finish(3, Err("broken"));
    assert_eq!(now(&mut results), []);
    assert_eq!(calls.started(), [1, 2, 3]);
    calls.finish(1, Ok(10));
    let first = [Some(Ok(Record(1, 10))), Some(Ok(Record(2, 20)))];
    assert_eq!(now(&mut results), first);
    assert_eq!(calls.started(), [1, 2, 3, 4, 5, 6]);
}

/// With room for one record, the next one is read only when the result before it is out.
#[test]
fn one_call_at_a_time() {
    let calls = Calls::default();
    let start = calls.clone();
    let mut results = records(1..=2)
        .try_map_async(move |key| start.start(key), 1)
        .into_events();
    assert_eq!(now(&mut results), []);
    calls.finish(1, Ok(10));
    let next = results.next().now_or_never().flatten().map(plain);
    assert_eq!(next, Some(Ok(Record(1, 10))));
    assert_eq!(calls.started(), [1]);
    assert_eq!(now(&mut results), []);
    assert_eq!(calls.started(), [1, 2]);
}

#[test]
fn signals_wait_behind_the_records_before_them() {
    let calls = Calls::default();
    let start = calls.clone();
    let events = [
        CompleteTo(1),
        CompleteTo(2),
        CompleteTo(3),
        Record(5, 5),
        CompleteTo(6),
        Record(9, 9),
        CompleteTo(10),
        Record(11, 11),
    ];
    let mut results = quiet(events.to_vec())
        .try_map_async(move |key| start.start(key), 3)
        .into_events();
    // Nothing is before the first ones, so they do not wait.
    let first = [1, 2, 3].map(|key| Some(Ok(CompleteTo(key))));
    assert_eq!(now(&mut results), first);
    // The others take no places of the records: all three are inside.
    assert_eq!(calls.started(), [5, 9, 11]);
    calls.finish(9, Ok(90));
    assert_eq!(now(&mut results), []);
    calls.finish(5, Ok(50));
    let rest = [Record(5, 50), CompleteTo(6), Record(9, 90), CompleteTo(10)];
    assert_eq!(now(&mut results), rest.map(|event| Some(Ok(event))));
}

/// All of them go on, also an old one. While as many wait as there can be calls, nothing is read.
#[test]
fn signals_that_wait_can_hold_back_new_calls() {
    let calls = Calls::default();
    let start = calls.clone();
    let events = [
        Record(1, 1),
        CompleteTo(2),
        CompleteTo(4),
        CompleteTo(3),
        Record(5, 5),
        CompleteTo(6),
        Record(7, 7),
        CompleteTo(8),
        Record(9, 9),
    ];
    let mut results = quiet(events.to_vec())
        .try_map_async(move |key| start.start(key), 3)
        .into_events();
    assert_eq!(now(&mut results), []);
    assert_eq!(calls.started(), [1]);
    calls.finish(1, Ok(10));
    let first = [Record(1, 10), CompleteTo(2), CompleteTo(4), CompleteTo(3)];
    assert_eq!(now(&mut results), first.map(|event| Some(Ok(event))));
    // The three have made room for the next two.
    assert_eq!(calls.started(), [1, 5, 7, 9]);
}

/// The window that ends at 30 fails. The one before it is complete by the signal for 25, which waits
/// behind a slow call together with the next signal.
#[test]
fn what_comes_before_a_later_error_does_not_depend_on_speed() {
    for takes in [0, 5] {
        let runtime = TestRuntime::new(0);
        let sleeper = runtime.clone();
        let events = [Record(5, 5), Record(22, 22), CompleteTo(25), CompleteTo(31)];
        let calls = numbers(events).map_async(
            move |key: u64| {
                sleeper
                    .sleep(Duration::from_millis(takes))
                    .map(move |()| key)
            },
            4,
        );
        let windows = calls.window(10).accumulate(0, |n, _| *n += 1);
        let windows = windows.try_map(|window| match window.end {
            30 => Err("broken"),
            end => Ok(end),
        });
        let mut windows = windows.window(20).accumulate(0, |n, _| *n += 1);
        let (first, second) = runtime.run(async { (windows.next().await, windows.next().await) });
        let first = first.unwrap().unwrap();
        assert_eq!((first.start, first.end), (0, 20), "{takes} ms");
        assert!(first.is_complete);
        assert_eq!(second.unwrap().unwrap_err().step().operator, "try_map");
    }
}

/// It reaches the one who reads, and the other calls are dropped with the stream.
#[test]
fn a_call_that_panics_stops_the_reader() {
    for at_once in [false, true] {
        let calls = Calls::default();
        let start = calls.clone();
        let results = records(1..=9).map_async(
            move |key| {
                let call = start.start(key);
                async move {
                    assert!(!(at_once && key == 2), "broken call");
                    call.await.expect("broken call")
                }
            },
            3,
        );
        let mut reader = Box::pin(results.collect::<Vec<_>>());
        if !at_once {
            assert!(reader.as_mut().now_or_never().is_none());
            assert_eq!(calls.running(), [1, 2, 3]);
            calls.finish(2, Err("broken"));
        }
        let read = AssertUnwindSafe(|| reader.now_or_never());
        let panic = catch_unwind(read).expect_err("the panic goes on");
        let text = panic.downcast_ref::<String>().map(String::as_str);
        let text = text.or(panic.downcast_ref::<&str>().copied()).unwrap();
        assert!(text.starts_with("broken call"), "{text}");
        assert_eq!(calls.running(), []);
    }
}

#[test]
fn an_error_of_the_input_and_its_end_wait_for_the_calls() {
    for fails in [false, true] {
        let calls = Calls::default();
        let start = calls.clone();
        let events = [Ok(Record(1, 1)), Ok(Record(2, 2)), Ok(CompleteTo(3))];
        let error = fails.then_some(Err("connection lost"));
        let input = potok::try_from_events(stream::iter(events.into_iter().chain(error)));
        let mut results = input
            .try_map_async(move |key| start.start(key), 5)
            .on_error(|_| Ok(None))
            .into_events();
        assert_eq!(now(&mut results), []);
        calls.finish(2, Ok(20));
        assert_eq!(now(&mut results), []);
        calls.finish(1, Err("skipped"));
        let mut all = vec![Some(Ok(Record(2, 20))), Some(Ok(CompleteTo(3)))];
        all.extend(fails.then_some(Some(Err((None, "connection lost".to_owned())))));
        all.push(None);
        assert_eq!(now(&mut results), all);
    }
}

/// A later call fails first. Nothing starts after that, although there is room.
#[test]
fn without_on_error_no_call_starts_after_a_failure() {
    let calls = Calls::default();
    let start = calls.clone();
    let mut results = records(1..=9)
        .try_map_async(move |key| start.start(key), 4)
        .into_events();
    assert_eq!(now(&mut results), []);
    calls.finish(1, Ok(10));
    calls.finish(3, Err("broken"));
    assert_eq!(now(&mut results), [Some(Ok(Record(1, 10)))]);
    assert_eq!(calls.started(), [1, 2, 3, 4]);
    assert_eq!(calls.running(), [2, 4]);
    calls.finish(2, Ok(20));
    let rest = [Some(Ok(Record(2, 20))), Some(failed(3, "broken")), None];
    assert_eq!(now(&mut results), rest);
    assert_eq!(calls.started(), [1, 2, 3, 4]);
    // The stream has ended, and the call is dropped although the stream itself is still there.
    assert_eq!(calls.running(), []);
}

/// Calls that ask to be polled again use up the turn of the step. One that has only just been read
/// must not wait then, or the next one would start although this one fails.
#[test]
fn a_call_that_fails_at_once_is_the_last_one_that_starts() {
    let started = Arc::new(Mutex::new(vec![]));
    let log = started.clone();
    let call = move |key| {
        let log = log.clone();
        let mut polls = 0;
        std::future::poll_fn(move |cx| {
            if polls == 0 {
                log.lock().unwrap().push(key);
            }
            polls += 1;
            if key == 4 {
                return std::task::Poll::Ready(Err("broken"));
            }
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        })
    };
    let mut results = records(1..=9).try_map_async(call, 9).map(|key: u64| key);
    for _ in 0..10 {
        assert!(results.next().now_or_never().is_none());
    }
    assert_eq!(*started.lock().unwrap(), [1, 2, 3, 4]);
}

#[test]
fn with_on_error_calls_go_on_starting_and_errors_come_in_order() {
    let calls = Calls::default();
    let start = calls.clone();
    let seen = Arc::new(Mutex::new(vec![]));
    let log = seen.clone();
    let mut results = records(1..=6)
        .try_map_async(move |key| start.start(key), 3)
        .on_error(move |error| {
            log.lock().unwrap().push(error.key().unwrap().to_owned());
            match error.key().unwrap() {
                "2" => Ok(Some(0)),
                "3" => Ok(None),
                _ => Err(error.into()),
            }
        })
        .into_events();
    assert_eq!(now(&mut results), []);
    calls.finish(3, Err("third"));
    calls.finish(2, Err("second"));
    assert_eq!(now(&mut results), []);
    assert!(seen.lock().unwrap().is_empty());
    calls.finish(1, Ok(10));
    let first = [Some(Ok(Record(1, 10))), Some(Ok(Record(2, 0)))];
    assert_eq!(now(&mut results), first);
    assert_eq!(*seen.lock().unwrap(), ["2", "3"]);
    assert_eq!(calls.running(), [4, 5, 6]);
    calls.finish(4, Err("fourth"));
    assert_eq!(now(&mut results), [Some(failed(4, "fourth")), None]);
    assert_eq!(*seen.lock().unwrap(), ["2", "3", "4"]);
    assert_eq!(calls.running(), []);
}

/// The error that `take` never needs does not reach the reader, and the calls stop with its last
/// record, not when the stream is dropped.
#[test]
fn a_later_step_that_ends_the_stream_drops_the_calls() {
    let calls = Calls::default();
    let start = calls.clone();
    let input = records(1..=9).try_map_async(move |key| start.start(key), 4);
    let mut results = input.take(1).into_events();
    assert_eq!(now(&mut results), []);
    calls.finish(2, Err("not needed"));
    calls.finish(1, Ok(10));
    let next = results.next().now_or_never().flatten().map(plain);
    assert_eq!(next, Some(Ok(Record(1, 10))));
    assert_eq!(calls.running(), []);
    assert_eq!(now(&mut results), [None]);
}

#[test]
fn a_drop_stops_the_calls() {
    let calls = Calls::default();
    let start = calls.clone();
    let mut results = records(1..=9)
        .try_map_async(move |key| start.start(key), 2)
        .into_events();
    assert_eq!(now(&mut results), []);
    assert_eq!(calls.running(), [1, 2]);
    drop(results);
    assert_eq!(calls.running(), []);
}

/// In a task of its own, the calls go on while the reader is busy, and a drop still stops them.
#[test]
fn a_buffer_keeps_the_calls_going() {
    let runtime = TestRuntime::new(0);
    let calls = Calls::default();
    let start = calls.clone();
    let input = stream::iter(1..=4_u64).keyed(|key| *key);
    let results = input.try_map_async(move |key| start.start(key), 2);
    let mut results = results.buffer_on(8, runtime.clone()).into_events();
    assert_eq!(now(&mut results), []);
    runtime.settle();
    calls.finish(1, Ok(10));
    runtime.settle();
    assert_eq!(calls.running(), [2, 3]);
    drop(results);
    assert_eq!(runtime.settle(), 0);
    assert_eq!(calls.running(), []);
}

/// The first error of all, with its step, its record and its cause.
fn first_error<T>(results: impl futures::Stream<Item = Result<T, Error>>) -> Error {
    let results: Vec<_> = block_on(results.collect());
    results.into_iter().find_map(Result::err).unwrap()
}

/// An error of an async call looks like the one of a `try_map`.
#[test]
fn an_error_names_the_step_the_record_and_the_cause() {
    let fail = |_: u64| ready(Err::<u64, _>("broken"));
    let error = first_error(records([7]).try_map_async(fail, 2));
    assert_eq!(error.kind(), ErrorKind::StepFailed);
    assert_eq!(error.step().operator, "try_map_async");
    assert_eq!(error.step().location.file(), file!());
    assert_eq!(error.key(), Some("7"));
    assert_eq!(error.source().unwrap().to_string(), "broken");

    // The handler can end the stream with the same error or with another one.
    let ends = |g: fn(Error) -> Result<Option<u64>, BoxError>| {
        let error = first_error(records([7]).try_map_async(fail, 2).on_error(g));
        assert_eq!(error.step().operator, "try_map_async");
        assert_eq!(error.key(), Some("7"));
        error.source().unwrap().to_string()
    };
    assert_eq!(ends(|error| Err(error.into())), "broken");
    assert_eq!(ends(|_| Err("fire".into())), "fire");
}

/// An error of another pipeline keeps its step and its key. For a handler it is the cause.
#[test]
fn an_error_of_another_pipeline_stays_as_it_is() {
    fn foreign() -> impl FnMut(u64) -> std::future::Ready<Result<u64, Error>> {
        let mut error = Some(first_error(stream::iter([9, 8]).keyed(|x| *x)));
        move |_| ready(Err(error.take().unwrap()))
    }
    let error = first_error(records([7]).try_map_async(foreign(), 2));
    assert_eq!((error.step().operator, error.key()), ("keyed", Some("8")));

    let checked = records([7]).try_map_async(foreign(), 2).on_error(|error| {
        assert_eq!(error.step().operator, "try_map_async");
        assert_eq!(error.key(), Some("7"));
        let cause = error.source().unwrap().downcast_ref::<Error>().unwrap();
        assert_eq!(cause.key(), Some("8"));
        Ok(None)
    });
    assert_eq!(block_on(checked.try_collect::<Vec<_>>()).unwrap(), []);
}

/// The function of `map_async` cannot fail, and the stream needs no keys.
#[test]
fn a_function_that_cannot_fail() {
    let numbers = stream::iter(1..=100).pipeline();
    let squares = numbers.map_async(|n| async move { n * n }, 3);
    let squares: Vec<i32> = block_on(squares.try_collect()).unwrap();
    assert_eq!(squares, (1..=100).map(|n| n * n).collect::<Vec<_>>());
}

#[test]
#[should_panic(expected = "`map_async` needs room for at least one call")]
fn no_calls_at_all_are_refused() {
    let _ = records([1]).map_async(ready, 0);
}

#[test]
#[should_panic(expected = "`try_map_async` needs room for at least one call")]
fn no_calls_that_can_fail_are_refused() {
    let _ = records([1]).try_map_async(|_| pending::<Answer>(), 0);
}

// Random inputs against a model that computes every moment.

/// What the input sends, after a delay that begins when the step asks for it.
#[derive(Clone, Copy, Debug)]
enum What {
    /// The distance from the first time that is possible, and the call.
    Record(u64, Call),
    /// The distance from the last record. A signal can be too old to say anything.
    Complete(i64),
    /// Nothing comes after it.
    Failure,
}

#[derive(Clone, Copy, Debug)]
struct Call {
    takes: u64,
    result: Outcome,
}

/// How a call ends, and what the handler does then, if there is one.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Outcome {
    Good,
    Replaced,
    Skipped,
    Final,
}

/// The events and the calls, each call with the key of its record.
type Input = Vec<(u64, Result<Event<u64, (u64, Call)>, &'static str>)>;

fn with_keys(all: &[(u64, What)]) -> Input {
    let (mut next, mut last) = (3, 3);
    let mut events = vec![];
    for (delay, what) in all {
        let event = match *what {
            What::Record(distance, call) => {
                last = next + distance;
                // No two records have the same key here, so a call is known by it.
                next = last + 1;
                Ok(Record(last, (last, call)))
            }
            What::Complete(distance) => {
                let key = last.saturating_add_signed(distance);
                next = next.max(key + 1);
                Ok(CompleteTo(key))
            }
            What::Failure => Err("connection lost"),
        };
        events.push((*delay, event));
        if event.is_err() {
            break;
        }
    }
    events
}

/// What happened, and when.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    items: Vec<(u64, Option<Item>)>,
    started: Vec<(u64, u64)>,
    /// The calls that came to their end.
    finished: Vec<u64>,
    handled: Vec<String>,
}

/// The value of a record.
fn value(key: u64) -> u64 {
    key * 10
}

/// Goes through the input once. The reader always reads, so everything happens as early as it can.
///
/// - The next event is asked for when the last one has been read and there is room: of the records and
///   of the signals, the one that is `count` places before is out.
/// - A result comes out when its call is finished and the one before it is out. That goes before
///   anything new that is read at the same moment.
fn expected(input: &Input, count: usize, has_handler: bool, stop_after: Option<usize>) -> Seen {
    let mut seen = Seen::default();
    // When each record and each signal leaves the step.
    let (mut out, mut signals_out) = (vec![], vec![]);
    let room = |out: &[u64]| out.len().checked_sub(count).map_or(0, |index| out[index]);
    let mut calls = vec![];
    // When the last event was read, and when the first call failed.
    let (mut read, mut failed_at) = (0, u64::MAX);
    // When the stream ended, if it did so before its input.
    let mut ended_at = u64::MAX;
    let mut results = 0;
    for (delay, event) in input {
        read = read.max(room(&out)).max(room(&signals_out)) + delay;
        let last_out = out.last().copied().unwrap_or(0);
        if read >= ended_at || !has_handler && read >= failed_at {
            break;
        }
        let is_over = ended_at < u64::MAX;
        let given = match event {
            Ok(Record(key, (_, call))) => {
                let finished = read + call.takes;
                let time = finished.max(last_out);
                let is_good = call.result == Outcome::Good;
                if !is_good {
                    failed_at = failed_at.min(finished);
                }
                calls.push((*key, read, finished, !is_over && !is_good));
                out.push(time);
                match call.result {
                    Outcome::Good => Some((time, Ok(Record(*key, value(*key))))),
                    Outcome::Replaced if has_handler => Some((time, Ok(Record(*key, 0)))),
                    Outcome::Skipped if has_handler => None,
                    _ => Some((time, failed(*key, "broken"))),
                }
            }
            Ok(CompleteTo(key)) => {
                let time = read.max(last_out);
                signals_out.push(time);
                Some((time, Ok(CompleteTo(*key))))
            }
            Err(error) => Some((read.max(last_out), Err((None, error.to_string())))),
        };
        if let Some((time, item)) = given.filter(|_| !is_over) {
            results += usize::from(matches!(item, Ok(Record(..))));
            if item.is_err() || Some(results) == stop_after {
                ended_at = time;
            }
            seen.items.push((time, Some(item)));
        }
    }
    let end = match ended_at {
        u64::MAX => read.max(out.last().copied().unwrap_or(0)),
        time => time,
    };
    seen.items.push((end, None));
    for (key, start, finished, is_handled) in calls {
        seen.started.push((start, key));
        // The end of the stream drops the others.
        if finished <= ended_at {
            seen.finished.push(key);
        }
        if has_handler && is_handled {
            seen.handled.push(key.to_string());
        }
    }
    seen
}

fn run(
    input: &Input,
    count: usize,
    has_handler: bool,
    stop_after: Option<usize>,
    is_dropped: bool,
) -> Seen {
    let runtime = TestRuntime::new(0);
    let clock = runtime.clone();
    let now = move || clock.elapsed().as_millis() as u64;
    let seen = Arc::new(Mutex::new(Seen::default()));
    let running = Arc::new(());

    let events = potok::try_from_events(delayed(&runtime, input.clone()));
    let (log, time, guard, sleeper) = (seen.clone(), now.clone(), running.clone(), runtime.clone());
    let calls = events.try_map_async(
        move |(key, call): (u64, Call)| {
            log.lock().unwrap().started.push((time(), key));
            let (log, guard, sleeper) = (log.clone(), guard.clone(), sleeper.clone());
            async move {
                let _guard = guard;
                if call.takes > 0 {
                    sleeper.sleep(Duration::from_millis(call.takes)).await;
                }
                log.lock().unwrap().finished.push(key);
                match call.result {
                    Outcome::Good => Ok(value(key)),
                    _ => Err("broken"),
                }
            }
        },
        count,
    );
    let outcomes = input.iter().filter_map(|(_, event)| match event {
        Ok(Record(key, (_, call))) => Some((key.to_string(), call.result)),
        _ => None,
    });
    let outcomes: Vec<_> = outcomes.collect();
    let log = seen.clone();
    let results = if has_handler {
        let handled = calls.on_error(move |error| {
            let key = error.key().unwrap();
            log.lock().unwrap().handled.push(key.to_owned());
            let (_, outcome) = outcomes.iter().find(|(other, _)| other == key).unwrap();
            match outcome {
                Outcome::Replaced => Ok(Some(0)),
                Outcome::Skipped => Ok(None),
                _ => Err(error.into()),
            }
        });
        handled.boxed()
    } else {
        calls.boxed()
    };
    let results = match stop_after {
        Some(count) if !is_dropped => results.take(count).boxed(),
        _ => results,
    };
    let mut results = Some(results.into_events());
    runtime.run(async {
        let mut left = stop_after.unwrap_or(usize::MAX);
        loop {
            let item = results.as_mut().unwrap().next().await.map(plain);
            left -= usize::from(matches!(item, Some(Ok(Record(..)))));
            let is_end = matches!(item, None | Some(Err(_))) || left == 0;
            seen.lock().unwrap().items.push((now(), item));
            if is_end {
                break;
            }
        }
        if left == 0 && is_dropped {
            results = None;
        }
        // The calls stop with the last item, although the stream itself may still be there. The
        // function has one guard too, and it goes with the calls.
        assert_eq!(Arc::strong_count(&running), 1, "no call is left");
        let is_over = seen.lock().unwrap().items.last().unwrap().1.is_none();
        if !is_over {
            let end = match &mut results {
                Some(results) => results.next().await.map(plain),
                None => None,
            };
            seen.lock().unwrap().items.push((now(), end));
        }
    });
    drop(results);
    let mut seen = std::mem::take(&mut *seen.lock().unwrap());
    seen.finished.sort_unstable();
    seen
}

fn inputs() -> impl Strategy<Value = Vec<(u64, What)>> {
    let time = || prop_oneof![1 => Just(0), 2 => 0..40_u64];
    let result = prop_oneof![
        12 => Just(Outcome::Good),
        1 => Just(Outcome::Replaced),
        1 => Just(Outcome::Skipped),
        1 => Just(Outcome::Final),
    ];
    let call = (time(), result).prop_map(|(takes, result)| Call { takes, result });
    let what = prop_oneof![
        12 => (0..3_u64, call).prop_map(|(distance, call)| What::Record(distance, call)),
        5 => (-2..4_i64).prop_map(What::Complete),
        1 => Just(What::Failure),
    ];
    prop::collection::vec((time(), what), 0..20)
}

/// How the records are changed.
#[derive(Clone, Copy, PartialEq)]
enum Way {
    /// With `map`.
    Plain,
    /// With calls that are finished at once.
    Fast,
    Slow,
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn everything_happens_as_early_as_it_can_and_in_order(
        input in inputs(),
        count in 1..6_usize,
        has_handler in any::<bool>(),
        stop_after in prop::option::of(1..8_usize),
        is_dropped in any::<bool>(),
    ) {
        let input = with_keys(&input);
        let seen = run(&input, count, has_handler, stop_after, is_dropped);
        prop_assert_eq!(seen, expected(&input, count, has_handler, stop_after));
    }

    /// The events are those of a plain `map`, however long the calls take, also with windows after them
    /// and an error of a later step.
    #[test]
    fn the_events_do_not_depend_on_speed(
        input in inputs(),
        count in 1..6_usize,
        lengths in prop::option::of((1..12_u64, 1..30_u64)),
        broken in 0..60_u64,
    ) {
        let input = with_keys(&input);
        let results = |way| {
            let runtime = TestRuntime::new(0);
            let mut input = input.clone();
            if way != Way::Slow {
                input.iter_mut().for_each(|(delay, _)| *delay = 0);
            }
            let events = potok::try_from_events(delayed(&runtime, input));
            let sleeper = runtime.clone();
            let call = move |(key, call): (u64, Call)| {
                let takes = if way == Way::Slow { call.takes } else { 0 };
                let sleep = sleeper.sleep(Duration::from_millis(takes));
                async move {
                    if takes > 0 {
                        sleep.await;
                    }
                    key
                }
            };
            let keys = match way {
                Way::Plain => events.map(|(key, _)| key).boxed(),
                Way::Fast | Way::Slow => events.map_async(call, count).boxed(),
            };
            let check = move |end| if end < broken { Ok(end) } else { Err("too late") };
            let results = match lengths {
                None => keys.try_map(check).boxed(),
                Some((first, second)) => {
                    let windows = keys.window(first).accumulate(0, |n, _| *n += 1);
                    let windows = windows.try_map(move |window| check(window.end));
                    let windows = windows.window(second).accumulate(0, |n, _| *n += 1);
                    windows.map(|window| window.end).boxed()
                }
            };
            runtime.run(results.into_events().map(plain).collect::<Vec<_>>())
        };
        let plain = results(Way::Plain);
        prop_assert_eq!(&results(Way::Fast), &plain);
        prop_assert_eq!(&results(Way::Slow), &plain);
    }
}
