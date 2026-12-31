//! Repeating async calls that failed.

mod support;

use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{self, TryStreamExt};
use futures::{FutureExt, StreamExt};
use potok::prelude::*;
use potok::{retry_on, stream as from_function};
use proptest::prelude::*;
use support::TestRuntime;

const SECOND: Duration = Duration::from_secs(1);

/// What happened, each with the second.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Started,
    /// The error, and how many calls had failed.
    Asked(usize, u32),
    Ended(Result<usize, usize>),
}

/// Runs calls that take a second each. The call with number `good` succeeds, counted from 0, and
/// `pauses` are the answers after the ones that failed.
fn run(limit: u32, good: usize, pauses: &[Option<u32>]) -> Vec<(u64, Step)> {
    let runtime = TestRuntime::new(0);
    let log = Mutex::new(vec![]);
    let note = |step| {
        let now = runtime.elapsed().as_secs();
        log.lock().unwrap().push((now, step));
    };
    let running = Arc::new(());
    let mut number = 0;
    let call = || {
        note(Step::Started);
        let (this, guard, mut sleep) = (number, running.clone(), runtime.sleep(SECOND));
        number += 1;
        // The guard goes when the call is dropped, and not when it is finished.
        poll_fn(move |cx| {
            let _ = &guard;
            let result = if this == good { Ok(this) } else { Err(this) };
            sleep.poll_unpin(cx).map(|()| result)
        })
    };
    let pause = |error: &usize, failed| {
        note(Step::Asked(*error, failed));
        assert_eq!(Arc::strong_count(&running), 1, "one call at a time");
        pauses[*error].map(|seconds| SECOND * seconds)
    };
    let result = runtime.run(retry_on(limit, call, pause, runtime.clone()));
    note(Step::Ended(result));
    log.into_inner().unwrap()
}

#[test]
fn the_pauses_and_the_calls_are_the_chosen_ones() {
    use Step::{Asked, Ended, Started};
    // The third call succeeds, so the last pause is not needed.
    let all = [
        (0, Started),
        (1, Asked(0, 1)),
        (3, Started),
        (4, Asked(1, 2)),
        (9, Started),
        (10, Ended(Ok(2))),
    ];
    assert_eq!(run(4, 2, &[Some(2), Some(5), Some(9)]), all);
    // The last of all calls fails: no question and no pause.
    let ended = [
        (0, Started),
        (1, Asked(0, 1)),
        (3, Started),
        (4, Ended(Err(1))),
    ];
    assert_eq!(run(2, 9, &[Some(2)]), ended);
    assert_eq!(run(1, 9, &[]), [(0, Started), (1, Ended(Err(0)))]);
    // The program gives up.
    let stopped = [(0, Started), (1, Asked(0, 1)), (1, Ended(Err(0)))];
    assert_eq!(run(9, 1, &[None]), stopped);
}

/// It is refused where it is written, and not only when the call is read.
#[test]
#[should_panic(expected = "`retry` needs at least one call")]
fn no_calls_are_refused() {
    let call = async || Ok::<(), ()>(());
    drop(retry_on(0, call, |_, _| None, TestRuntime::new(0)));
}

/// The calls that started: the second, the key and the number for this key.
type Log = Arc<Mutex<Vec<(u64, u64, u32)>>>;

/// Fails for this record until the call with this number, and notes every call.
fn failing(
    log: &Log,
    runtime: &TestRuntime,
    key: u64,
    good: u32,
) -> impl Future<Output = Result<u64, String>> + Send + use<> {
    let (log, runtime) = (log.clone(), runtime.clone());
    let mut number = 0;
    let sleeper = runtime.clone();
    let call = move || {
        number += 1;
        let now = runtime.elapsed().as_secs();
        log.lock().unwrap().push((now, key, number));
        let this = number;
        async move {
            match this == good {
                true => Ok(key * 10),
                false => Err(format!("{key} failed {this} times")),
            }
        }
    };
    retry_on(3, call, |_, _| Some(SECOND), sleeper)
}

/// The record 1 pauses and keeps its place, so 3 starts only when it is out.
#[test]
fn a_pause_keeps_its_place_and_on_error_sees_the_last_error() {
    let runtime = TestRuntime::new(0);
    let log = Log::default();
    let seen = Arc::new(Mutex::new(vec![]));
    let (calls, sleeper, errors) = (Arc::clone(&log), runtime.clone(), seen.clone());
    let results = stream::iter([1, 2, 3])
        .keyed(|key| *key)
        .try_map_async(
            move |key| failing(&calls, &sleeper, key, if key == 1 { 9 } else { 1 }),
            2,
        )
        .on_error(move |error| {
            let cause = std::error::Error::source(&error).unwrap().to_string();
            errors.lock().unwrap().push(cause);
            Ok(None)
        });
    let results: Vec<_> = runtime.run(results.try_collect()).unwrap();
    assert_eq!(results, [20, 30]);
    assert_eq!(*seen.lock().unwrap(), ["1 failed 3 times"]);
    let expected = [(0, 1, 1), (0, 2, 1), (1, 1, 2), (2, 1, 3), (2, 3, 1)];
    assert_eq!(*log.lock().unwrap(), expected);
}

#[test]
fn a_drop_in_a_pause_stops_the_repeating() {
    let runtime = TestRuntime::new(0);
    let log = Log::default();
    let (calls, sleeper) = (Arc::clone(&log), runtime.clone());
    let input = stream::iter([1]).keyed(|key| *key);
    let mut results = input.try_map_async(move |key| failing(&calls, &sleeper, key, 9), 2);
    assert!(results.next().now_or_never().is_none());
    assert_eq!(*log.lock().unwrap(), [(0, 1, 1)]);
    drop(results);
    runtime.run(runtime.sleep(SECOND * 9));
    assert_eq!(*log.lock().unwrap(), [(0, 1, 1)]);
}

#[test]
fn it_works_in_a_function_of_a_stream() {
    let runtime = TestRuntime::new(0);
    let log = Log::default();
    let (calls, sleeper) = (Arc::clone(&log), runtime.clone());
    let results = from_function(async move |out| {
        for key in 1..=2 {
            out.send(failing(&calls, &sleeper, key, 2).await?).await;
        }
        Ok(())
    });
    let results: Vec<_> = runtime.run(results.try_collect()).unwrap();
    assert_eq!(results, [10, 20]);
    let expected = [(0, 1, 1), (1, 1, 2), (1, 2, 1), (2, 2, 2)];
    assert_eq!(*log.lock().unwrap(), expected);
}

proptest! {
    #[test]
    fn every_number_of_calls_and_every_pause(
        limit in 1..7_u32,
        good in 0..8_usize,
        pauses in prop::collection::vec(prop::option::weighted(0.8, 0..5_u32), 8),
    ) {
        let mut now = 0;
        let mut expected = vec![];
        for (number, pause) in pauses.iter().enumerate() {
            expected.push((now, Step::Started));
            now += 1;
            if number == good {
                expected.push((now, Step::Ended(Ok(number))));
                break;
            }
            if number + 1 == limit as usize {
                expected.push((now, Step::Ended(Err(number))));
                break;
            }
            expected.push((now, Step::Asked(number, number as u32 + 1)));
            let Some(pause) = pause else {
                expected.push((now, Step::Ended(Err(number))));
                break;
            };
            now += u64::from(*pause);
        }
        prop_assert_eq!(run(limit, good, &pauses), expected);
    }
}
