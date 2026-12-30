//! The steps that work on one record at a time.

mod support;

use std::error::Error as _;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind};
use proptest::prelude::*;

#[derive(Debug)]
struct SensorOffline;

impl fmt::Display for SensorOffline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("sensor offline")
    }
}

impl std::error::Error for SensorOffline {}

/// Reads everything, and returns the results before the error together with it.
fn read<T>(pipeline: impl futures::Stream<Item = Result<T, Error>>) -> (Vec<T>, Option<Error>) {
    let mut results = Vec::new();
    let error = block_on(async {
        let mut pipeline = std::pin::pin!(pipeline);
        while let Some(result) = pipeline.next().await {
            match result {
                Ok(value) => results.push(value),
                Err(error) => {
                    assert!(pipeline.next().await.is_none(), "an error ends the stream");
                    return Some(error);
                }
            }
        }
        assert!(pipeline.next().await.is_none(), "the end stays the end");
        None
    });
    (results, error)
}

#[test]
fn a_failing_step_ends_the_stream_after_the_earlier_results() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let source = stream::iter([10_u64, 11, 12, 13]).keyed(|time| *time);
    let (results, error) = read(source.map(|x| x * 2).try_map(move |x| {
        counter.fetch_add(1, Ordering::SeqCst);
        if x == 24 { Err(SensorOffline) } else { Ok(x) }
    }));
    let line = line!() - 4;

    assert_eq!(results, [20, 22]);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "nothing runs after the error"
    );
    let error = error.unwrap();
    assert_eq!(error.kind(), ErrorKind::StepFailed);
    assert_eq!(error.key(), Some("12"));
    assert_eq!(error.step().operator, "try_map");
    assert_eq!(error.step().location.file(), file!());
    assert_eq!(error.step().location.line(), line);
    assert!(error.source().unwrap().is::<SensorOffline>());
    let text = error.to_string();
    assert!(text.starts_with("`try_map` at "), "{text}");
    assert!(
        text.ends_with(" failed for the record with key 12"),
        "{text}"
    );
}

#[test]
fn an_error_without_keys_does_not_invent_one() {
    let (results, error) = read(
        stream::iter([1, 2])
            .pipeline()
            .try_map(|x| if x == 2 { Err(SensorOffline) } else { Ok(x) }),
    );
    assert_eq!(results, [1]);
    let error = error.unwrap();
    assert_eq!(error.key(), None);
    assert!(error.to_string().ends_with(" failed"), "{error}");
}

#[test]
fn the_source_is_dropped_at_the_error_and_at_the_end() {
    for fail in [true, false] {
        let alive = Arc::new(());
        let guard = alive.clone();
        let source = stream::iter([1, 2]).map(move |x| {
            let _ = &guard;
            x
        });
        let mut pipeline = source
            .pipeline()
            .try_map(move |x| {
                if fail && x == 2 {
                    Err(SensorOffline)
                } else {
                    Ok(x)
                }
            })
            .map(|x| x);
        block_on(async { while let Some(Ok(_)) = pipeline.next().await {} });
        assert_eq!(Arc::strong_count(&alive), 1);
    }
}

#[test]
fn a_record_that_goes_back_in_time_is_an_error() {
    let source = stream::iter([3, 3, 5, 4, 9])
        .keyed(|time| *time)
        .named("hall");
    let (results, error) = read(source.map(|x| x).named("all rooms"));
    assert_eq!(results, [3, 3, 5]);
    let error = error.unwrap();
    assert_eq!(error.kind(), ErrorKind::BackInTime);
    assert_eq!(error.input(), Some("hall"));
    assert_eq!((error.key(), error.previous_key()), (Some("4"), Some("5")));
    let text = error.to_string();
    assert!(text.starts_with("input \"hall\": `keyed` at "), "{text}");
    assert!(
        text.ends_with(": a record with key 4 came after one with key 5"),
        "{text}"
    );
}

#[test]
fn a_record_at_a_complete_time_is_an_error() {
    for late in [6, 7] {
        let events = [
            Event::Record(5, 'a'),
            Event::CompleteTo(7),
            Event::Record(late, 'b'),
        ];
        let (results, error) = read(potok::from_events(stream::iter(events)));
        assert_eq!(results, ['a']);
        let error = error.unwrap();
        assert_eq!(error.kind(), ErrorKind::AlreadyComplete);
        assert_eq!(error.key(), Some(late.to_string().as_str()));
        assert_eq!(error.previous_key(), Some("7"));
    }
}

#[test]
fn an_older_signal_does_not_reopen_a_time() {
    let events = [
        Event::CompleteTo(7),
        Event::CompleteTo(2),
        Event::Record(5, 'a'),
    ];
    let (results, error) = read(potok::from_events(stream::iter(events)));
    assert!(results.is_empty());
    assert_eq!(error.unwrap().previous_key(), Some("7"));
}

#[test]
fn steps_keep_the_keys_and_the_place_of_the_signals() {
    let events = [
        Event::Record(1, vec![1, 2]),
        Event::CompleteTo(4),
        Event::Record(6, vec![]),
        Event::Record(6, vec![3, 4, 5]),
        Event::CompleteTo(6),
    ];
    let pipeline = potok::from_events(stream::iter(events))
        .flatten()
        .map(|x| x * 10)
        .filter(|x| *x != 40)
        .accumulate(0, |sum, x| *sum += x)
        .graph(|sum| sum.map(|x| x + 1).combine_latest(sum));
    let events: Vec<_> = block_on(pipeline.into_events().try_collect()).unwrap();
    assert_eq!(
        events,
        [
            Event::Record(1, (11, 10)),
            Event::Record(1, (31, 30)),
            Event::CompleteTo(4),
            Event::Record(6, (61, 60)),
            Event::Record(6, (111, 110)),
            Event::CompleteTo(6),
        ]
    );
}

#[test]
fn a_new_key_replaces_the_old_one_and_its_signals() {
    let events = [
        Event::Record(1, 70),
        Event::CompleteTo(90),
        Event::Record(100, 80),
    ];
    let pipeline = potok::from_events(stream::iter(events)).keyed(|x| x / 10);
    let events: Vec<_> = block_on(pipeline.into_events().try_collect()).unwrap();
    assert_eq!(events, [Event::Record(7, 70), Event::Record(8, 80)]);
}

#[test]
fn sink_returns_the_error_after_the_results() {
    let mut seen = Vec::new();
    let source = stream::iter([1, 2, 1]).keyed(|x| *x);
    let error = block_on(source.sink(|x| seen.push(x))).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::BackInTime);
    assert_eq!(seen, [1, 2]);
}

/// The first example of section 2 of the specification.
#[test]
fn the_chain_of_the_specification() {
    struct Reading {
        celsius: f64,
    }
    let readings = stream::iter([24.0, 25.5, 25.0, 30.0]).map(|celsius| Reading { celsius });
    let readings = readings.pipeline();

    let warm = readings.map(|r| r.celsius).filter(|c| *c > 25.0);

    assert_eq!(read(warm).0, [25.5, 30.0]);
}

/// A record passes through all steps before the next one starts.
#[test]
fn neighboring_steps_run_as_one() {
    let log = std::sync::Mutex::new(Vec::new());
    let note = |step: &'static str| {
        let log = &log;
        move |x: i32| {
            log.lock().unwrap().push((step, x));
            x
        }
    };
    block_on(
        stream::iter([1, 2])
            .pipeline()
            .map(note("a"))
            .map(note("b"))
            .sink(|_| ()),
    )
    .unwrap();
    assert_eq!(
        *log.lock().unwrap(),
        [("a", 1), ("b", 1), ("a", 2), ("b", 2)]
    );
}

proptest! {
    #[test]
    fn a_chain_gives_what_a_plain_loop_gives(
        input in prop::collection::vec(prop::collection::vec(any::<i64>(), 0..6), 0..20),
    ) {
        let mut expected = Vec::new();
        let mut sum = 0_i64;
        for x in input.iter().flatten().map(|x| x.wrapping_mul(3)).filter(|x| x % 2 == 0) {
            sum = sum.wrapping_add(x);
            expected.push(sum);
        }
        let chain = stream::iter(input)
            .pipeline()
            .flatten()
            .map(|x| x.wrapping_mul(3))
            .filter(|x| x % 2 == 0)
            .accumulate(0_i64, |sum, x| *sum = sum.wrapping_add(x));
        prop_assert_eq!(read(chain).0, expected);
    }

    /// The first record out of order is reported, and everything before it is delivered.
    #[test]
    fn the_order_check_finds_the_first_break(times in prop::collection::vec(0_u8..20, 0..20)) {
        let ordered = times.windows(2).position(|w| w[1] < w[0]).map_or(times.len(), |i| i + 1);
        let (results, error) = read(stream::iter(times.clone()).keyed(|time| *time));
        prop_assert_eq!(&results, &times[..ordered]);
        prop_assert_eq!(error.is_some(), ordered < times.len());
    }
}

#[test]
fn an_error_survives_the_way_out_of_a_pipeline_and_back() {
    let first = stream::iter([1, 2]).keyed(|x| *x).try_map(|x| match x {
        2 => Err(SensorOffline),
        x => Ok(x),
    });
    let (results, error) = read(potok::try_from_events(first.into_events()));
    assert_eq!(results, [1]);
    let error = error.unwrap();
    assert_eq!((error.step().operator, error.key()), ("try_map", Some("2")));
}
