//! Summarizing the records of a period of time.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind, Time, Window};
use proptest::prelude::*;
use support::clock::Coarse;
use support::items::{Item, Record, delays, input, last_time, left_out, read, start, without};
use support::{TestRuntime, within_limit};

type Records = Window<u8, Vec<Record>>;

#[derive(Clone, Copy, Debug)]
struct Periods {
    length: u8,
    step: u8,
    with_empty: bool,
}

fn periods() -> impl Strategy<Value = Periods> {
    (1_u8..10, 1_u8..10, any::<bool>()).prop_map(|(a, b, with_empty)| Periods {
        length: a.max(b),
        step: a.min(b),
        with_empty,
    })
}

fn records(items: &[Item]) -> Vec<Record> {
    let records = items.iter().filter_map(|item| match item {
        Item::Record(record) => Some(*record),
        _ => None,
    });
    records.collect()
}

/// The windows with everything that will ever be in them, in the order of their ends. It tries every
/// possible start.
fn windows(items: &[Item], periods: Periods) -> Vec<Records> {
    let records = records(items);
    let Some(first) = records.first() else {
        return vec![];
    };
    let mut windows = Vec::new();
    for start in (0..200).step_by(periods.step.into()) {
        let end = start + periods.length;
        let inside = records.iter().filter(|r| start <= r.0 && r.0 < end);
        let value: Vec<_> = inside.copied().collect();
        // The empty ones begin after the first record.
        if !value.is_empty() || periods.with_empty && start > first.0 {
            windows.push(Window {
                start,
                end,
                value,
                is_complete: true,
            });
        }
    }
    windows
}

fn sessions(items: &[Item], gap: u8) -> Vec<Records> {
    let records = records(items);
    let groups = records.chunk_by(|a, b| b.0 - a.0 < gap);
    let sessions = groups.map(|group| Window {
        start: group[0].0,
        end: group[group.len() - 1].0 + gap,
        value: group.to_vec(),
        is_complete: true,
    });
    sessions.collect()
}

/// Puts the windows between the items of the input: each before the first item that shows that its
/// end has come. The records themselves are in the windows. The input came to its `last` time, which
/// decides what is complete.
fn expected(items: &[Item], windows: Vec<Records>, last: u8) -> Vec<Item<Records>> {
    let windows = windows.into_iter().map(|window| Window {
        is_complete: window.end <= last,
        ..window
    });
    let windows = windows.filter(|window| window.is_complete || !window.value.is_empty());
    let mut windows = windows.peekable();
    let mut result = Vec::new();
    for item in items {
        let (time, passes_on) = match item {
            Item::Record(record) => (record.0, None),
            Item::Complete(time) => (*time, Some(Item::Complete(*time))),
            // What has not come out yet never does.
            Item::Failed(name, time) => {
                result.push(Item::Failed(*name, *time));
                return result;
            }
        };
        while let Some(window) = windows.next_if(|window| window.end <= time) {
            result.push(Item::Record(window));
        }
        result.extend(passes_on);
    }
    result.extend(windows.map(Item::Record));
    result
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn windows_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        left_out in left_out(),
        periods in periods(),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let source = || start(&rt, &input, &delays).filter(|r| !left_out[r.2]).boxed();
        let windows_of = |source| {
            let windows = Pipeline::window(source, periods.length).every(periods.step);
            if periods.with_empty { windows.with_empty() } else { windows }
        };
        let seen = without(&input, &left_out);
        let expected = expected(&seen, windows(&seen, periods), last_time(&input));

        let all = windows_of(source()).records(100);
        prop_assert_eq!(read(&rt, all, |window| window.end), expected.clone());

        // The running value sees the same records in the same order.
        let running = windows_of(source());
        let running = running.accumulate(Vec::new(), |all, record| all.push(record));
        prop_assert_eq!(read(&rt, running, |window| window.end), expected);
    }

    #[test]
    fn sessions_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        left_out in left_out(),
        gap in 1_u8..6,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let source = || start(&rt, &input, &delays).filter(|r| !left_out[r.2]);
        let seen = without(&input, &left_out);
        let expected = expected(&seen, sessions(&seen, gap), last_time(&input));

        let all = source().session(gap).records(100);
        prop_assert_eq!(read(&rt, all, |window| window.end), expected.clone());

        let running = source().session(gap);
        let running = running.accumulate(Vec::new(), |all, record| all.push(record));
        prop_assert_eq!(read(&rt, running, |window| window.end), expected);
    }

    /// The windows inside have keys that the input never came to, if its end cut them short.
    #[test]
    fn windows_of_windows_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        left_out in left_out(),
        inner in periods(),
        outer in periods(),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let last = last_time(&input);
        let seen = without(&input, &left_out);
        let mut position = 0;
        let seen: Vec<_> = expected(&seen, windows(&seen, inner), last).into_iter().map(|item| {
            match item {
                Item::Record(window) => {
                    position += 1;
                    Item::Record((window.end, 'w', position))
                }
                Item::Complete(time) => Item::Complete(time),
                Item::Failed(name, time) => Item::Failed(name, time),
            }
        }).collect();
        let expected = expected(&seen, windows(&seen, outer), last);

        let source = start(&rt, &input, &delays).filter(|r| !left_out[r.2]).boxed();
        let windows = source.window(inner.length).every(inner.step);
        let windows = if inner.with_empty { windows.with_empty() } else { windows };
        let mut position = 0;
        let windows = windows.accumulate((), |_, _| ()).map(|window| {
            position += 1;
            (window.end, 'w', position)
        });
        let windows = windows.window(outer.length).every(outer.step);
        let windows = if outer.with_empty { windows.with_empty() } else { windows };
        prop_assert_eq!(read(&rt, windows.records(100), |window| window.end), expected);
    }

    /// The result can go into a step that works by time.
    #[test]
    fn the_result_has_its_keys_in_order(
        input in input('a'),
        periods in periods(),
        gap in 1_u8..6,
    ) {
        let rt = TestRuntime::new(0);
        let source = || start(&rt, &input, &[0]);
        let windows = source().window(periods.length).every(periods.step).with_empty();
        let windows = windows.accumulate((), |_, _| ()).into_events().boxed();
        let sessions = source().session(gap).accumulate((), |_, _| ()).into_events().boxed();
        for events in [windows, sessions] {
            let result = rt.run(potok::try_from_events(events).try_collect::<Vec<_>>());
            // The input itself can fail, but not at the check of this order.
            let checked = result.is_ok_and(|_| true);
            let fails = matches!(input.last(), Some(Item::Failed(..)));
            prop_assert_eq!(checked, !fails);
        }
    }

    #[test]
    fn a_period_starts_at_the_last_multiple_of_its_step(time: i8, step in 1_u8..) {
        let start = i16::from(time).div_euclid(step.into()) * i16::from(step);
        prop_assert_eq!(time.period_start(&step), i8::try_from(start).ok());

        let time = time.unsigned_abs();
        prop_assert_eq!(time.period_start(&step), Some(time / step * step));
    }
}

fn collect<K: Time, T>(
    pipeline: Pipeline<impl potok::Source<Key = K, Record = T>>,
) -> Result<Vec<T>, Error> {
    TestRuntime::new(0).run(pipeline.try_collect())
}

/// The start and the end of each window and what it holds.
fn parts<K: Time, V>(windows: Vec<Window<K, V>>) -> Vec<(K, K, V)> {
    let parts = windows.into_iter().map(|w| (w.start, w.end, w.value));
    parts.collect()
}

#[test]
fn one_and_five_minutes() {
    let readings = || stream::iter([10_u64, 59, 60, 299, 300, 310]).keyed(|second| *second);
    let minutes = collect(readings().window(60).records(10)).unwrap();
    assert_eq!(
        parts(minutes),
        [
            (0, 60, vec![10, 59]),
            (60, 120, vec![60]),
            (240, 300, vec![299]),
            (300, 360, vec![300, 310])
        ]
    );
    let count = |count: &mut u32, _| *count += 1;
    let five_minutes = collect(readings().window(300).accumulate(0, count)).unwrap();
    assert_eq!(parts(five_minutes), [(0, 300, 4), (300, 600, 2)]);

    // Five minutes that end with each full minute.
    let sliding = readings().window(300).every(60).accumulate(0, count);
    let sliding = collect(sliding).unwrap();
    let complete: Vec<_> = sliding.iter().map(|w| w.is_complete).collect();
    assert_eq!(complete, [true, false, false, false, false, false]);
    assert_eq!(
        parts(sliding),
        [
            (0, 300, 4),
            (60, 360, 4),
            (120, 420, 3),
            (180, 480, 3),
            (240, 540, 3),
            (300, 600, 2)
        ]
    );
}

/// The input never ends, so only what has arrived can bring a window out.
#[test]
fn a_window_comes_out_at_its_end_and_not_before() {
    use Event::{CompleteTo, Record};
    let until_quiet = |last: Event<u64, char>| {
        let events = stream::iter([Record(55, 'a'), last]).chain(stream::pending());
        let events = potok::from_events(events);
        let mut windows = events.window(60).accumulate((), |_, _| ()).into_events();
        let mut seen = Vec::new();
        let read = async {
            while let Some(event) = windows.next().await {
                seen.push(match event.unwrap() {
                    Record(end, _) => Record(end, ()),
                    CompleteTo(time) => CompleteTo(time),
                });
            }
        };
        assert!(TestRuntime::new(0).try_run(read).is_none());
        seen
    };
    assert_eq!(until_quiet(Record(59, 'b')), []);
    assert_eq!(until_quiet(Record(60, 'b')), [Record(60, ())]);
    assert_eq!(until_quiet(CompleteTo(59)), [CompleteTo(59)]);
    assert_eq!(
        until_quiet(CompleteTo(60)),
        [Record(60, ()), CompleteTo(60)]
    );
}

/// The gap has far more periods than could be counted, so they really come one by one.
#[test]
fn empty_windows_come_one_by_one() {
    use Event::{CompleteTo, Record};
    for far in [Record(1 << 62, ()), CompleteTo(1 << 62)] {
        let events = potok::from_events(stream::iter([Record(70_u64, ()), far]));
        let windows = events.window(60).with_empty();
        let first = windows.accumulate(0, |count, ()| *count += 1).take(3);
        let first: Vec<_> = TestRuntime::new(0).run(first.try_collect()).unwrap();
        assert_eq!(parts(first), [(60, 120, 1), (120, 180, 0), (180, 240, 0)]);
    }
}

/// A period without an end in the type is never over, so a signal alone does no harm.
#[test]
fn empty_windows_stop_before_the_largest_time() {
    use Event::{CompleteTo, Record};
    let events = stream::iter([Record(5_u8, ()), CompleteTo(255)]);
    let windows = potok::from_events(events).window(100).with_empty();
    let windows = collect(windows.records(1)).unwrap();
    assert_eq!(parts(windows), [(0, 100, vec![()]), (100, 200, vec![])]);
}

#[test]
fn windows_exist_only_from_the_smallest_time_on() {
    let one = stream::iter([5_u64]).keyed(|x| *x);
    let windows = one.window(30).every(10).records(1);
    let windows = windows.map(|w| (w.start, w.end));
    assert_eq!(collect(windows).unwrap(), [(0, 30)]);

    let one = stream::iter([5_i64]).keyed(|x| *x);
    let windows = one.window(30).every(10).records(1);
    let windows = windows.map(|w| (w.start, w.end));
    assert_eq!(collect(windows).unwrap(), [(-20, 10), (-10, 20), (0, 30)]);
}

/// The error of a pipeline whose keys are the records themselves, and the starts before it.
fn failure<K: Time + Unpin>(
    windows: Pipeline<impl potok::Source<Key = K, Record = Window<K, Vec<K>>>>,
) -> (Vec<K>, Error) {
    let mut starts = Vec::new();
    let result = TestRuntime::new(0).run(windows.sink(|w| starts.push(w.start)));
    (starts, result.unwrap_err())
}

#[test]
fn a_window_that_does_not_fit_in_the_type_is_an_error() {
    let small = || stream::iter([-128_i8, -120]).keyed(|x| *x);
    let (starts, error) = failure(small().window(60).records(9));
    assert_eq!(starts, []);
    assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
    assert_eq!(error.key(), Some("-128"));
    // The next one is from -120 to -60 and would exist.
    let (starts, _) = failure(small().window(60).every(20).records(9));
    assert_eq!(starts, []);
    let rest = small().filter(|x| *x > -128);
    let rest = collect(rest.window(60).every(20).records(9)).unwrap();
    assert_eq!(parts(rest), [(-120, -60, vec![-120])]);

    let large = || stream::iter([100_u8, 230, 250]).keyed(|x| *x);
    let (starts, error) = failure(large().window(50).records(9).named("hall"));
    assert_eq!(starts, [100, 200]);
    assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
    assert_eq!(error.step().operator, "window");
    assert_eq!((error.input(), error.key()), (Some("hall"), Some("250")));
    let text = "the period of the record with key 250 does not fit in the type of the key";
    assert!(error.to_string().ends_with(text), "{error}");

    let (starts, error) = failure(large().session(6).records(9));
    assert_eq!(starts, [100, 230]);
    assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
    assert_eq!(error.step().operator, "session");
    assert_eq!(error.key(), Some("250"));
    let sessions = collect(large().session(5).records(9)).unwrap();
    assert_eq!(sessions.last().map(|w| (w.start, w.end)), Some((250, 255)));
}

/// There are too many starts before this one to try them all.
#[test]
fn a_window_that_does_not_fit_is_found_at_once() {
    within_limit(|| {
        let one = stream::iter([u64::MAX]).keyed(|x| *x);
        let (starts, error) = failure(one.window(u64::MAX).every(1).records(1));
        assert_eq!(starts, []);
        assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
    });
}

/// The error comes before any new window, but after those that were already due.
#[test]
fn a_window_that_does_not_fit_opens_no_others() {
    /// Every window starts with a clone of it.
    #[derive(Debug)]
    struct Counted(Arc<AtomicUsize>);
    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(self.0.clone())
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let readings = stream::iter([10_u16, 40_005]).keyed(|x| *x);
    let windows = readings.window(40_000).every(1);
    let windows = windows.accumulate(Counted(count.clone()), |_, _| ());
    let mut starts = Vec::new();
    let result = TestRuntime::new(0).run(windows.sink(|w| starts.push(w.start)));
    assert_eq!(result.unwrap_err().kind(), ErrorKind::TimeOutOfRange);
    assert_eq!(starts, [0, 1, 2, 3, 4, 5]);
    assert_eq!(count.load(Ordering::SeqCst), 11);
}

#[test]
fn a_distance_that_is_too_fine_for_the_clock_is_an_error() {
    within_limit(|| {
        let times = || stream::iter([30, 30, 31].map(Coarse)).keyed(|time| *time);
        for (starts, error) in [
            failure(times().window(1).records(9)),
            failure(times().window(1).with_empty().records(9)),
            failure(times().window(150).records(9)),
            failure(times().window(1_000_000_000).every(1).records(9)),
            // Only one of the two fits.
            failure(times().window(300).every(150).records(9)),
            failure(times().window(250).every(100).records(9)),
            failure(times().session(1).records(9)),
            failure(times().session(150).records(9)),
        ] {
            assert_eq!(starts, []);
            assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
            assert_eq!(error.key(), Some("Coarse(30)"));
        }

        let windows = collect(times().window(200).every(100).records(9)).unwrap();
        let ends = windows.iter().map(|w| (w.start.0, w.end.0, w.value.len()));
        let ends: Vec<_> = ends.collect();
        assert_eq!(ends, [(29, 31, 2), (30, 32, 3), (31, 33, 1)]);
        let sessions = collect(times().session(100).records(9)).unwrap();
        let sizes: Vec<_> = sessions.iter().map(|w| w.value.len()).collect();
        assert_eq!(sizes, [2, 1]);
    });
}

/// What a program can get wrong in a type of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Mistake {
    LaterStays,
    LaterGoesBack,
    LaterStopsAt100,
    /// Only for distances below 10.
    LaterStaysFrom100,
    EarlierStays,
    EarlierGoesOn,
    PeriodStartsLater,
    PeriodStartsFarBack,
    /// Only `later` may do this.
    BothCutToTens,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Wrong(u64, Mistake);

impl Time for Wrong {
    type Distance = u64;

    fn later(&self, distance: &u64) -> Option<Self> {
        let time = match self.1 {
            Mistake::LaterStays => self.0,
            Mistake::LaterGoesBack => self.0 - 1,
            Mistake::LaterStaysFrom100 if self.0 >= 100 && *distance < 10 => self.0,
            Mistake::LaterStopsAt100 => (self.0 + distance).min(100),
            Mistake::BothCutToTens => self.0 + distance / 10 * 10,
            _ => self.0 + distance,
        };
        Some(Self(time, self.1))
    }

    fn earlier(&self, distance: &u64) -> Option<Self> {
        let time = match self.1 {
            Mistake::EarlierStays => self.0,
            Mistake::EarlierGoesOn => self.0 + distance,
            Mistake::BothCutToTens => self.0.checked_sub(distance / 10 * 10)?,
            _ => self.0.checked_sub(*distance)?,
        };
        Some(Self(time, self.1))
    }

    fn period_start(&self, step: &u64) -> Option<Self> {
        let time = match self.1 {
            Mistake::PeriodStartsLater => self.0 + 1,
            Mistake::PeriodStartsFarBack => 0,
            _ => self.0 / step * step,
        };
        Some(Self(time, self.1))
    }
}

#[test]
fn a_mistake_in_the_type_of_the_time_is_an_error() {
    use Mistake::*;
    within_limit(|| {
        for mistake in [
            LaterStays,
            LaterGoesBack,
            LaterStopsAt100,
            EarlierStays,
            EarlierGoesOn,
            PeriodStartsLater,
            PeriodStartsFarBack,
        ] {
            let one = || stream::iter([Wrong(100, mistake)]).keyed(|time| *time);
            let mut errors = vec![
                failure(one().window(10).records(9)),
                failure(one().window(10).every(5).records(9)),
            ];
            // A session does not ask for the start of a period.
            if mistake < PeriodStartsLater {
                errors.push(failure(one().session(10).records(9)));
            }
            for (starts, error) in errors {
                assert_eq!(starts, []);
                assert_eq!(error.kind(), ErrorKind::TimeOutOfRange, "{mistake:?}");
            }
        }

        // A distance of 5 does not move the time in either direction. In the second case the length is
        // right, but the step is not.
        let one = || stream::iter([Wrong(100, BothCutToTens)]).keyed(|time| *time);
        for (starts, error) in [
            failure(one().window(5).records(9)),
            failure(one().window(10).every(5).records(9)),
            failure(one().session(5).records(9)),
        ] {
            assert_eq!(starts, []);
            assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
        }

        // Here it shows only between the records: first the length is wrong, then the step.
        for (mistake, expected) in [
            (LaterStopsAt100, &[70, 75, 80, 85, 90][..]),
            (LaterStaysFrom100, &[70, 75, 80, 85, 90, 95]),
        ] {
            let time = |time| Wrong(time, mistake);
            for last in [Event::CompleteTo(time(300)), Event::Record(time(300), ())] {
                let events = stream::iter([Event::Record(time(75), ()), last]);
                let windows = potok::from_events(events).window(10).every(5).with_empty();
                let mut starts = Vec::new();
                let windows = windows.accumulate((), |_, _| ());
                let result = TestRuntime::new(0).run(windows.sink(|w| starts.push(w.start.0)));
                let error = result.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
                assert_eq!(error.key(), Some(format!("{:?}", time(300)).as_str()));
                assert_eq!(starts, expected);
            }
        }
    });
}

#[test]
fn one_record_too_many_is_an_error() {
    let source = || stream::iter([1_u32, 2, 11, 12, 13]).keyed(|x| *x);
    for (starts, error) in [
        failure(source().window(10).records(2)),
        failure(source().window(10).with_empty().records(2)),
        failure(source().session(9).records(2)),
    ] {
        // What was complete comes out, and the window that is too full does not.
        assert_eq!(starts.len(), 1);
        assert_eq!(error.kind(), ErrorKind::CapacityReached);
        assert_eq!(error.key(), Some("13"));
    }
    assert_eq!(collect(source().window(10).records(3)).unwrap().len(), 2);

    // Each window counts its own records.
    let (starts, error) = failure(source().window(10).every(5).records(2));
    assert_eq!(starts, [0]);
    assert_eq!(error.key(), Some("13"));
}

/// Only overlapping windows need a copy of the record.
#[test]
fn records_without_clone() {
    struct Reading(u64);
    let source = || stream::iter([1, 2, 12]).map(Reading).keyed(|r| r.0);
    let windows = collect(source().window(10).records(9)).unwrap();
    let sizes: Vec<_> = windows.iter().map(|w| w.value.len()).collect();
    assert_eq!(sizes, [2, 1]);
    let sums = source().session(5).accumulate(0, |sum, r| *sum += r.0);
    assert_eq!(parts(collect(sums).unwrap()), [(1, 7, 3), (12, 17, 12)]);
}

#[test]
fn the_clock_time_of_the_system() {
    let at = |millis: i64| {
        let distance = Duration::from_millis(millis.unsigned_abs());
        if millis < 0 {
            SystemTime::UNIX_EPOCH - distance
        } else {
            SystemTime::UNIX_EPOCH + distance
        }
    };
    let second = Duration::from_secs(1);
    let times = [-2500, -2000, -1, 0, 999, 1000].map(at);
    let windows = stream::iter(times).keyed(|time| *time).window(second);
    let windows = windows.accumulate(0, |count, _| *count += 1);
    assert_eq!(
        parts(collect(windows).unwrap()),
        [
            (at(-3000), at(-2000), 1),
            (at(-2000), at(-1000), 1),
            (at(-1000), at(0), 1),
            (at(0), at(1000), 2),
            (at(1000), at(2000), 1)
        ]
    );
    assert_eq!(at(-2500).period_start(&second), Some(at(-3000)));
    // Seconds whose number of nanoseconds does not fit in 64 bits.
    let long = Duration::from_secs(100_000_000_000);
    let far = at(250_000_000_000_000);
    assert_eq!(far.period_start(&long), Some(at(200_000_000_000_000)));
    assert_eq!(at(0).earlier(&second), Some(at(-1000)));
    assert_eq!(at(0).earlier(&Duration::MAX), None);
}

fn numbers() -> Pipeline<impl potok::Source<Key = u32, Record = u32>> {
    stream::iter([1]).keyed(|x| *x)
}

#[test]
#[should_panic(expected = "a window needs a length")]
fn a_length_of_zero_is_refused() {
    let _ = numbers().window(0);
}

#[test]
#[should_panic(expected = "overlapping windows need a step")]
fn a_step_of_zero_is_refused() {
    let _ = numbers().window(5).every(0);
}

#[test]
#[should_panic(expected = "records between two windows would disappear")]
fn a_step_longer_than_the_window_is_refused() {
    let _ = numbers().window(5).every(6);
}

#[test]
#[should_panic(expected = "a session needs a gap")]
fn a_gap_of_zero_is_refused() {
    let _ = numbers().session(0);
}

#[test]
#[should_panic(expected = "a window needs room for at least one record")]
fn a_capacity_of_zero_is_refused() {
    drop(numbers().window(5).records(0));
}
