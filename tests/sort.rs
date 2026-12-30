//! Sorting an input that is slightly out of order.

mod support;

use std::time::{Duration, SystemTime};

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind, Time};
use proptest::prelude::*;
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
    let failing = times(&[90, 80, 70]).keyed(|x| 1000 - x);
    let failing = failing.try_map(|x| if x == 70 { Err("bad") } else { Ok(x) });
    let sorted = failing.sort_by_time(|x| *x, 50, 10);
    let merged = sorted.merge(times(&[85, 95]).keyed(|x| *x));
    let (seen, error) = until_error(merged);
    assert_eq!(seen, [80, 85, 90]);
    assert_eq!(error.step().operator, "try_map");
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

#[test]
fn a_time_that_does_not_fit_never_wraps_around() {
    assert_eq!(250_u8.later(5), Some(255));
    assert_eq!(250_u8.later(6), None);
    assert_eq!((-100_i8).later(200), Some(100));
    assert_eq!(i64::MIN.later(u64::MAX), Some(i64::MAX));
    assert_eq!(1_i64.later(u64::MAX), None);
    let start = SystemTime::UNIX_EPOCH;
    let second = Duration::from_secs(1);
    assert_eq!(start.later(second), Some(start + second));
    assert_eq!(start.later(Duration::MAX), None);
}

#[test]
fn the_clock_time_of_the_system_can_be_sorted() {
    let at = |seconds| SystemTime::UNIX_EPOCH + Duration::from_secs(seconds);
    let readings = stream::iter([at(1), at(5), at(3), at(9)]).pipeline();
    let sorted = readings.sort_by_time(|time| *time, Duration::from_secs(2), 10);
    let sorted: Vec<_> = TestRuntime::new(0).run(sorted.try_collect()).unwrap();
    assert_eq!(sorted, [at(1), at(3), at(5), at(9)]);
}
