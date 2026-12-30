//! Sorting an input that is slightly out of order.

mod support;

use std::time::{Duration, SystemTime};

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind, Time};
use proptest::prelude::*;
use support::clock::Coarse;
use support::{TestRuntime, delayed};

/// The time and the position in the input.
type Record = (u8, usize);

/// Times that go up and down, also close to the largest one that the type can hold.
fn input() -> impl Strategy<Value = Vec<Record>> {
    let steps = prop::collection::vec(-6_i8..8, 0..20);
    (prop_oneof![Just(10_u8), 0_u8..=255], steps).prop_map(|(mut time, steps)| {
        let times = steps.into_iter().map(|step| {
            time = time.saturating_add_signed(step);
            time
        });
        times.zip(0..).collect()
    })
}

#[derive(Debug, PartialEq)]
enum End {
    /// The input is quiet or has ended.
    Open,
    Failed(ErrorKind, String),
}

/// What should come out before the input ends, what the end adds, the late records and the end.
/// It looks at the whole input at once and never moves a time beyond the type.
fn expected(
    input: &[Record],
    distance: u8,
    capacity: usize,
    skip_late: bool,
) -> (Vec<Record>, Vec<Record>, Vec<Record>, End) {
    let limit = |record: &Record| u16::from(record.0) + u16::from(distance);
    let mut taken: Vec<Record> = Vec::new();
    let mut late = Vec::new();
    let mut end = End::Open;
    let mut latest = 0;
    for record in input {
        let failed = |kind| End::Failed(kind, record.0.to_string());
        if limit(record) < latest {
            if skip_late {
                late.push(*record);
                continue;
            }
            end = failed(ErrorKind::TooLate);
            break;
        }
        let now = latest.max(record.0.into());
        let all = taken.iter().chain([record]);
        if all.filter(|other| limit(other) > now).count() > capacity {
            end = failed(ErrorKind::CapacityReached);
            break;
        }
        taken.push(*record);
        latest = now;
    }
    // Equal times keep their order.
    taken.sort_by_key(|record| record.0);
    let due = taken
        .iter()
        .filter(|record| limit(record) <= latest)
        .count();
    let held = taken.split_off(due);
    (taken, held, late, end)
}

fn end_of(error: Error) -> End {
    End::Failed(error.kind(), error.key().unwrap().to_owned())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn records_come_out_in_order_as_soon_as_they_can(
        input in input(),
        distance in 0_u8..12,
        capacity in 1_usize..8,
        (skip_late, ends) in (any::<bool>(), any::<bool>()),
    ) {
        let (mut records, held, late, end) = expected(&input, distance, capacity, skip_late);
        if ends || end != End::Open {
            records.extend(held);
        }

        let rest = if ends { stream::empty().boxed() } else { stream::pending().boxed() };
        let source = stream::iter(input).chain(rest).pipeline();
        let sorted = source.sort_by_time(|record| record.0, distance, capacity);
        let (mut seen, mut seen_late) = (Vec::new(), Vec::new());
        let rt = TestRuntime::new(0);
        let result = if skip_late {
            let sorted = sorted.on_late(|record| seen_late.push(record));
            rt.try_run(sorted.sink(|record| seen.push(record)))
        } else {
            rt.try_run(sorted.sink(|record| seen.push(record)))
        };
        let open = result.is_none();
        let seen_end = match result {
            Some(Err(error)) => end_of(error),
            _ => End::Open,
        };
        prop_assert_eq!(open, !ends && end == End::Open);
        prop_assert_eq!((seen, seen_late, seen_end), (records, late, end));
    }

    /// The result can go into a step that works by time.
    #[test]
    fn the_result_has_its_keys_in_order(input in input(), seed: u64, delay in 0_u64..3) {
        let rt = TestRuntime::new(seed);
        let items: Vec<_> = input.iter().map(|record| (delay, *record)).collect();
        let sorted = delayed(&rt, items).pipeline().sort_by_time(|record| record.0, 255, 20);
        let checked = potok::try_from_events(sorted.into_events());
        let events: Vec<_> = rt.run(checked.into_events().try_collect()).unwrap();
        let mut records = input;
        records.sort_by_key(|record| record.0);
        let records: Vec<_> = records.into_iter().map(|r| Event::Record(r.0, r)).collect();
        prop_assert_eq!(events, records);
    }
}

/// Records and signals, for example as in [`input`], with a signal now and then.
fn events() -> impl Strategy<Value = Vec<Event<u8, usize>>> {
    let signals = prop::collection::vec(prop::option::weighted(0.3, -9_i8..5), 20);
    (input(), signals).prop_map(|(records, signals)| {
        let mut events = Vec::new();
        for ((time, number), signal) in records.into_iter().zip(signals) {
            events.push(Event::Record(time, number));
            let signal = signal.map(|distance| time.saturating_add_signed(distance));
            events.extend(signal.map(Event::CompleteTo));
        }
        events
    })
}

/// What should come out of `sort_events`, the late records and the end. After each event it looks at
/// everything that has come so far.
fn expected_events(
    input: &[Event<u8, usize>],
    distance: u8,
    capacity: usize,
    skip_late: bool,
) -> (Vec<Event<u8, usize>>, Vec<usize>, End) {
    let limit = |time: u8| u16::from(time) + u16::from(distance);
    let mut held: Vec<Record> = Vec::new();
    let (mut out, mut late, mut end) = (Vec::new(), Vec::new(), End::Open);
    let (mut latest, mut complete) = (None, None);
    for event in input {
        match *event {
            Event::CompleteTo(time) => complete = complete.max(Some(time)),
            Event::Record(time, number) => {
                let closed = Some(time) <= complete;
                if closed || Some(limit(time)) < latest {
                    if skip_late {
                        late.push(number);
                        continue;
                    }
                    let kind = if closed {
                        ErrorKind::AlreadyComplete
                    } else {
                        ErrorKind::TooLate
                    };
                    end = End::Failed(kind, time.to_string());
                    break;
                }
                latest = latest.max(Some(u16::from(time)));
                held.push((time, number));
            }
        }
        // Equal times keep their order.
        held.sort_by_key(|record| record.0);
        let due = |time| Some(time) <= complete || Some(limit(time)) <= latest;
        let waiting = held.iter().filter(|record| !due(record.0)).count();
        if waiting > capacity {
            let Event::Record(time, number) = *event else {
                unreachable!("a signal only makes room");
            };
            // The others that are due go out before the error.
            held.retain(|record| record.1 != number);
            end = End::Failed(ErrorKind::CapacityReached, time.to_string());
            break;
        }
        let rest = held.split_off(held.len() - waiting);
        out.extend(
            held.drain(..)
                .map(|(time, number)| Event::Record(time, number)),
        );
        held = rest;
        if let Event::CompleteTo(_) = event {
            out.push(*event);
        }
    }
    out.extend(
        held.into_iter()
            .map(|(time, number)| Event::Record(time, number)),
    );
    (out, late, end)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn a_signal_sends_on_what_is_held_up_to_its_time(
        input in events(),
        distance in 0_u8..12,
        capacity in 1_usize..8,
        skip_late: bool,
    ) {
        let expected = expected_events(&input, distance, capacity, skip_late);
        let mut late = Vec::new();
        let sorted = stream::iter(input).pipeline().sort_events(distance, capacity);
        let sorted = if skip_late {
            sorted.on_late(|number| late.push(number)).boxed()
        } else {
            sorted.boxed()
        };
        // The check of the order accepts the result, so a later step can rely on it.
        let sorted = potok::try_from_events(sorted.into_events());
        let mut seen: Vec<_> = TestRuntime::new(0).run(sorted.into_events().collect());
        let failed = seen.last().is_some_and(Result::is_err);
        let error = if failed { seen.pop() } else { None };
        let end = error.map_or(End::Open, |error| end_of(error.unwrap_err()));
        let seen: Vec<_> = seen.into_iter().map(Result::unwrap).collect();
        prop_assert_eq!((seen, late, end), expected);
    }
}

/// The input never ends, so only the signal can send the records on.
#[test]
fn a_quiet_input_holds_nothing_back_after_a_signal() {
    use Event::{CompleteTo, Record};
    let events = [
        Record(5_u64, 'b'),
        Record(3, 'a'),
        Record(9, 'c'),
        CompleteTo(5),
    ];
    let events = stream::iter(events).chain(stream::pending()).pipeline();
    let mut seen = Vec::new();
    let read = async {
        let mut sorted = events.sort_events(100, 10).into_events();
        while let Some(event) = sorted.next().await {
            seen.push(event.unwrap());
        }
    };
    assert!(TestRuntime::new(0).try_run(read).is_none());
    assert_eq!(seen, [Record(3, 'a'), Record(5, 'b'), CompleteTo(5)]);
}

#[test]
fn a_record_after_its_signal_is_late() {
    use Event::{CompleteTo, Record};
    // A distance of 3 is too short for these records as well. The broken promise says more.
    for (time, distance) in [(5, 100), (4, 100), (5, 3), (4, 3)] {
        let events = [Record(9_u64, 9), CompleteTo(5), Record(time, time)];
        let events = || stream::iter(events).pipeline();
        let (seen, error) = until_error(events().sort_events(distance, 10));
        assert_eq!(seen, [9]);
        assert_eq!(error.kind(), ErrorKind::AlreadyComplete);
        assert_eq!(error.step().operator, "sort_events");
        assert_eq!(error.key(), Some(time.to_string().as_str()));
        assert_eq!(error.previous_key(), Some("5"));

        let mut late = Vec::new();
        let sorted = events().sort_events(distance, 10).on_late(|x| late.push(x));
        let seen: Vec<u64> = TestRuntime::new(0).run(sorted.try_collect()).unwrap();
        assert_eq!((seen, late), (vec![9], vec![time]));
    }
}

#[test]
fn an_older_signal_opens_no_time_again() {
    use Event::{CompleteTo, Record};
    let events = stream::iter([CompleteTo(10_u64), CompleteTo(1), Record(2, 2)]);
    let (_, error) = until_error(events.pipeline().sort_events(100, 10));
    assert_eq!(error.kind(), ErrorKind::AlreadyComplete);
    assert_eq!((error.key(), error.previous_key()), (Some("2"), Some("10")));
}

/// A signal closes the times up to its own and no other. After it the distance counts as before.
#[test]
fn a_record_just_above_the_signal_is_accepted_within_the_distance() {
    use Event::{CompleteTo, Record};
    let events = || stream::iter([Record(9_u64, 9), CompleteTo(5), Record(6, 6)]).pipeline();
    let sorted = events().sort_events(3, 10);
    let seen: Vec<u64> = TestRuntime::new(0).run(sorted.try_collect()).unwrap();
    assert_eq!(seen, [6, 9]);

    let (seen, error) = until_error(events().sort_events(2, 10));
    assert_eq!(seen, [9]);
    assert_eq!(error.kind(), ErrorKind::TooLate);
    assert_eq!((error.key(), error.previous_key()), (Some("6"), Some("9")));
}

/// The results and the error of a pipeline that fails.
fn until_error(
    pipeline: Pipeline<impl potok::Source<Key = u64, Record = u64>>,
) -> (Vec<u64>, Error) {
    let mut seen = Vec::new();
    let error = TestRuntime::new(0).run(pipeline.sink(|x| seen.push(x)));
    (seen, error.unwrap_err())
}

fn times(
    times: &[u64],
) -> Pipeline<impl potok::Source<Key = potok::Unkeyed, Record = u64> + use<>> {
    stream::iter(times.to_vec()).pipeline()
}

#[test]
fn the_held_records_come_before_an_error() {
    let sorted = times(&[1, 9, 12, 8, 2]).sort_by_time(|x| *x, 5, 10);
    let (seen, error) = until_error(sorted.named("hall"));
    assert_eq!(seen, [1, 8, 9, 12]);
    assert_eq!(error.kind(), ErrorKind::TooLate);
    assert_eq!(error.input(), Some("hall"));
    assert_eq!(error.step().operator, "sort_by_time");
    assert_eq!((error.key(), error.previous_key()), (Some("2"), Some("12")));
    let text = "a record with key 2 came too late, after one with key 12";
    assert!(error.to_string().ends_with(text), "{error}");

    let (seen, error) = until_error(times(&[1, 9, 12, 8, 10]).sort_by_time(|x| *x, 5, 3));
    assert_eq!(seen, [1, 8, 9, 12]);
    assert_eq!(error.kind(), ErrorKind::CapacityReached);
    assert_eq!((error.key(), error.previous_key()), (Some("10"), None));
    assert!(
        error.to_string().ends_with("the record with key 10"),
        "{error}"
    );

    // The input itself fails. A step before it did so at a record whose old key means nothing here.
    let failing = || {
        let failing = times(&[90, 80, 70]).keyed(|x| 1000 - x);
        failing.try_map(|x| if x == 70 { Err("bad") } else { Ok(x) })
    };
    let other = || times(&[85, 95]).keyed(|x| *x);
    let by_time = failing().sort_by_time(|x| *x, 50, 10).merge(other());
    let events = failing().map(|x| Event::Record(x, x));
    let events = events.sort_events(50, 10).merge(other());
    for (seen, error) in [until_error(by_time), until_error(events)] {
        assert_eq!(seen, [80, 85, 90]);
        assert_eq!(error.step().operator, "try_map");
    }
}

#[test]
fn a_signal_about_another_key_stops_here() {
    use Event::{CompleteTo, Record};
    let events = stream::iter([Record(1, 5_u64), CompleteTo(100), Record(101, 4)]);
    let sorted = potok::from_events(events).sort_by_time(|x| *x, 3, 10);
    let events: Vec<_> = TestRuntime::new(0)
        .run(sorted.into_events().try_collect())
        .unwrap();
    assert_eq!(events, [Record(4, 4), Record(5, 5)]);
}

/// It may be added after some records have been read, and nothing is lost.
#[test]
fn on_late_keeps_what_is_held() {
    let rt = TestRuntime::new(0);
    let mut sorted = times(&[1, 4, 9, 6, 2]).sort_by_time(|x| *x, 5, 10);
    assert_eq!(rt.run(sorted.try_next()).unwrap(), Some(1));
    let mut late = Vec::new();
    let rest = sorted.on_late(|x| late.push(x)).try_collect::<Vec<_>>();
    assert_eq!(rt.run(rest).unwrap(), [4, 6, 9]);
    assert_eq!(late, [2]);
}

#[test]
#[should_panic(expected = "sorting needs room for at least one record")]
fn a_capacity_of_zero_is_refused() {
    drop(times(&[]).sort_by_time(|x| *x, 5, 0));
}

/// Sorting relies on it.
#[test]
fn neighbouring_times_stay_in_order() {
    fn check<K: Time + std::fmt::Debug>(times: [K; 2], distances: &[K::Distance]) {
        assert!(times[0] < times[1]);
        for distance in distances {
            let [Some(first), Some(second)] = times.each_ref().map(|time| time.later(distance))
            else {
                continue;
            };
            assert!(first < second, "{times:?} became {first:?} and {second:?}");
        }
    }
    macro_rules! integers {
        ($($time:ident, $distance:ident;)*) => {$(
            let (min, middle, max) = ($time::MIN, $time::MAX / 2, $time::MAX);
            let distances = [0, 1, 7, $distance::MAX / 2, $distance::MAX - 1, $distance::MAX];
            for first in [min, min + 1, middle, max - 8, max - 1] {
                check([first, first + 1], &distances);
            }
        )*};
    }
    integers! {
        u8, u8; u16, u16; u32, u32; u64, u64; u128, u128; usize, usize;
        i8, u8; i16, u16; i32, u32; i64, u64; i128, u128; isize, usize;
    }

    // The clock can hold this step on every system.
    let step = Duration::from_nanos(100);
    let distances = [0, 1, 50, 99, 100, 150, 1_000_000_001].map(Duration::from_nanos);
    let start = SystemTime::UNIX_EPOCH;
    for first in [start - Duration::from_secs(1), start - step, start] {
        check([first, first + step], &distances);
    }
}

#[test]
fn a_time_that_does_not_fit_never_wraps_around() {
    assert_eq!(250_u8.later(&5), Some(255));
    assert_eq!(250_u8.later(&6), None);
    assert_eq!((-100_i8).later(&200), Some(100));
    assert_eq!(i64::MIN.later(&u64::MAX), Some(i64::MAX));
    assert_eq!(1_i64.later(&u64::MAX), None);
    let start = SystemTime::UNIX_EPOCH;
    let second = Duration::from_secs(1);
    assert_eq!(start.later(&second), Some(start + second));
    assert_eq!(start.later(&Duration::MAX), None);
}

proptest! {
    /// The clock cuts the distance. The order and the late records are the same as with exact times.
    #[test]
    fn a_distance_that_is_too_fine_for_the_clock_keeps_the_order(
        times in prop::collection::vec(0_u64..12, 0..20),
        distance in 0_u64..600,
    ) {
        fn sort<K: Time>(
            times: &[u64],
            distance: K::Distance,
            time: impl Fn(u64) -> K,
        ) -> [Vec<(u64, usize)>; 2] {
            let records: Vec<_> = times.iter().copied().zip(0..).collect();
            let mut late = Vec::new();
            let sorted = stream::iter(records)
                .pipeline()
                .sort_by_time(|record: &(u64, usize)| time(record.0), distance, 100)
                .on_late(|record| late.push(record));
            let sorted = TestRuntime::new(0).run(sorted.try_collect()).unwrap();
            [sorted, late]
        }
        let exact = sort(&times, distance, |time| time * 100);
        prop_assert_eq!(sort(&times, distance, Coarse), exact);
    }
}

/// It would run out of capacity if the first record waited for the end.
#[test]
fn a_distance_that_is_too_fine_for_the_clock_holds_nothing_back() {
    for (distance, capacity) in [(50, 1), (150, 2)] {
        let times = stream::iter((0..100).map(Coarse)).pipeline();
        let sorted = times.sort_by_time(|time| *time, distance, capacity);
        let sorted: Vec<_> = TestRuntime::new(0).run(sorted.try_collect()).unwrap();
        assert_eq!(sorted.len(), 100);
    }
}

#[test]
fn the_clock_time_of_the_system_can_be_sorted() {
    let at = |seconds| SystemTime::UNIX_EPOCH + Duration::from_secs(seconds);
    let readings = stream::iter([at(1), at(5), at(3), at(9)]).pipeline();
    let sorted = readings.sort_by_time(|time| *time, Duration::from_secs(2), 10);
    let sorted: Vec<_> = TestRuntime::new(0).run(sorted.try_collect()).unwrap();
    assert_eq!(sorted, [at(1), at(3), at(5), at(9)]);
}
