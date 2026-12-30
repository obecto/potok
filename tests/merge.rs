//! Merging by the time of the records.

mod support;

use futures::FutureExt;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind, EventResult};
use proptest::prelude::*;
use support::{TestRuntime, delayed, within_limit};

type Record = (u8, char, usize);

/// What an input sends, and also what a merge should give.
#[derive(Clone, Debug, PartialEq)]
enum Item {
    Record(Record),
    Complete(u8),
    /// The input that failed, and the time of the record if the step that failed knew it.
    Failed(char, Option<u8>),
}

/// An ordered input. Its signals can be later than the last record, equal, older or repeated. It
/// ends, fails at a record, which can also be a late one, or fails without a record.
fn input(name: char) -> impl Strategy<Value = Vec<Item>> {
    let signal = prop::option::weighted(0.4, -2_i16..4);
    let steps = prop::collection::vec((0_u8..3, prop::bool::weighted(0.8), signal), 0..12);
    (steps, 0..5).prop_map(move |(steps, end)| {
        // The earliest time that a record can still have.
        // It starts at 3, so that every failure has a time after 0, where the model starts.
        let mut time = 3;
        let mut items = Vec::new();
        for (position, (step, record, signal)) in steps.into_iter().enumerate() {
            time += step;
            if record {
                items.push(Item::Record((time, name, position)));
            }
            if let Some(distance) = signal {
                let complete = time.saturating_add_signed(distance as i8);
                items.push(Item::Complete(complete));
                time = time.max(complete + 1);
            }
        }
        match end {
            0 => items.push(Item::Failed(name, Some(time))),
            // This one can be out of order, which is an error of its own.
            1 => items.push(Item::Failed(name, Some(time - 2))),
            2 => items.push(Item::Failed(name, None)),
            _ => {}
        }
        items
    })
}

/// The complete result, computed without any waiting: every item gets its place, the items of both
/// inputs are sorted by it, and everything after the first error is cut off.
fn expected(left: &[Item], right: &[Item]) -> Vec<Item> {
    let places = |items: &[Item]| {
        // A signal comes after the records of its time.
        let mut last = (0, false);
        let mut placed = Vec::new();
        for item in items {
            let place = match item {
                Item::Record((time, ..)) => (*time, false),
                Item::Complete(time) => (*time, true),
                Item::Failed(_, time) => last.max((time.unwrap_or(0), false)),
            };
            // This leaves out only signals that say nothing new. The records are in order.
            if place >= last {
                placed.push((place, item.clone()));
                last = place;
            }
        }
        placed
    };
    let mut all = places(left);
    all.extend(places(right));
    // It keeps the order of equal places, so the left input goes first.
    all.sort_by_key(|(place, _)| *place);

    let mut result = Vec::new();
    for (_, item) in all {
        if matches!(item, Item::Complete(_)) && result.contains(&item) {
            continue;
        }
        let failed = matches!(item, Item::Failed(..));
        result.push(item);
        if failed {
            break;
        }
    }
    result
}

/// The input as a pipeline. An item goes in when its delay has passed.
fn start(
    runtime: &TestRuntime,
    items: &[Item],
    delays: &[u64],
) -> Pipeline<impl futures::Stream<Item = EventResult<u8, Record>> + Unpin + Send> {
    start_with(runtime, items, delays, stream::empty())
}

/// The same with `rest` after the last item.
fn start_with<'r, R>(
    runtime: &'r TestRuntime,
    items: &[Item],
    delays: &[u64],
    rest: R,
) -> Pipeline<impl futures::Stream<Item = EventResult<u8, Record>> + Unpin + Send + use<'r, R>>
where
    R: futures::Stream<Item = Event<u8, Record>> + Unpin + Send,
{
    const FAILS: usize = usize::MAX;
    let name = items.iter().find_map(|item| match item {
        Item::Record((_, name, _)) | Item::Failed(name, _) => Some(*name),
        Item::Complete(_) => None,
    });
    let name = name.unwrap_or('?');
    let events = items.iter().map(move |item| match item {
        Item::Record(record) => Ok(Event::Record(record.0, *record)),
        Item::Complete(time) => Ok(Event::CompleteTo(*time)),
        Item::Failed(_, Some(time)) => Ok(Event::Record(*time, (*time, name, FAILS))),
        Item::Failed(_, None) => Err("connection lost"),
    });
    let events: Vec<_> = delays.iter().copied().cycle().zip(events).collect();
    let events = delayed(runtime, events).chain(rest.map(Ok));
    potok::try_from_events(events)
        .try_map(|record| match record.2 {
            FAILS => Err("broken record"),
            _ => Ok(record),
        })
        .named(name)
}

fn read(
    runtime: &TestRuntime,
    pipeline: Pipeline<impl futures::Stream<Item = EventResult<u8, Record>> + Unpin>,
) -> Vec<Item> {
    let item = |event: EventResult<u8, Record>| match event {
        Ok(Event::Record(time, record)) => {
            assert_eq!(time, record.0, "a record keeps its key");
            Item::Record(record)
        }
        Ok(Event::CompleteTo(time)) => Item::Complete(time),
        Err(error) => {
            let name = error.input().unwrap().chars().next().unwrap();
            Item::Failed(name, error.key().map(|key| key.parse().unwrap()))
        }
    };
    runtime.run(pipeline.into_events().map(item).collect())
}

fn delays() -> impl Strategy<Value = Vec<u64>> {
    prop::collection::vec(prop_oneof![Just(0), 0_u64..50], 13)
}

/// Neither input has a time before it fails, so the first error that arrives is the one.
fn both_fail_at_the_start(left: &[Item], right: &[Item]) -> bool {
    [left, right]
        .iter()
        .all(|items| matches!(items[..], [Item::Failed(_, None)]))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    /// Records, signals and errors, all of them, in one order whatever the delays.
    #[test]
    fn a_merge_gives_the_complete_expected_result(
        (left, right) in (input('l'), input('r')),
        (slow, fast) in (delays(), delays()),
        seed: u64,
    ) {
        prop_assume!(!both_fail_at_the_start(&left, &right));
        let rt = TestRuntime::new(seed);
        let merged = start(&rt, &left, &slow).merge(start(&rt, &right, &fast));
        prop_assert_eq!(read(&rt, merged), expected(&left, &right));
    }

    /// The result is a valid input again: the check of its order accepts it, and an error keeps
    /// its place, also on the way through `into_events`.
    #[test]
    fn a_merge_can_be_merged_again(
        (a, b, c) in (input('a'), input('b'), input('c')),
        (x, y, z) in (delays(), delays(), delays()),
        seed: u64,
    ) {
        prop_assume!(!both_fail_at_the_start(&a, &b));
        let two = expected(&a, &b);
        prop_assume!(!both_fail_at_the_start(&two, &c));
        let rt = TestRuntime::new(seed);
        let merged = start(&rt, &a, &x).merge(start(&rt, &b, &y));
        let merged = potok::try_from_events(merged.into_events());
        let merged = merged.merge(start(&rt, &c, &z));
        prop_assert_eq!(read(&rt, merged), expected(&two, &c));
    }

    /// The same for a list of any length, which also says which input failed.
    #[test]
    fn a_list_gives_the_same_as_one_merge_after_another(
        inputs in (0_u8..6).prop_flat_map(|count| (0..count).map(|index| {
            (input((b'a' + index) as char), delays())
        }).collect::<Vec<_>>()),
        seed: u64,
    ) {
        let fails_at_the_start = |items: &[Item]| matches!(items, [Item::Failed(_, None)]);
        let early = inputs.iter().filter(|(items, _)| fails_at_the_start(items));
        prop_assume!(early.count() < 2);
        let rt = TestRuntime::new(seed);
        let list = merge(inputs.iter().map(|(items, delays)| start(&rt, items, delays)));
        let list = list.into_events().inspect_err(|error| {
            let name = error.input().unwrap().as_bytes()[0];
            assert_eq!(error.input_index(), Some(usize::from(name - b'a')));
        });
        let all = read(&rt, potok::try_from_events(list));
        let mut items = inputs.iter().map(|(items, _)| items.clone());
        let first = items.next().unwrap_or_default();
        prop_assert_eq!(&all, &items.fold(first, |all, next| expected(&all, &next)));

        // And the program that the documentation compares it with.
        let rt = TestRuntime::new(seed);
        let mut pipelines = inputs.iter().map(|(items, delays)| start(&rt, items, delays).boxed());
        if let Some(first) = pipelines.next() {
            let methods = pipelines.fold(first, |all, next| all.merge(next).boxed());
            prop_assert_eq!(read(&rt, methods), all);
        }
    }

    /// An input that repeats old signals for ever says as little as one that is quiet.
    #[test]
    fn repeated_signals_hold_nothing_back((left, right) in (input('l'), input('r'))) {
        let rt = TestRuntime::new(0);
        let quiet = |items: &[Item]| start_with(&rt, items, &[0], stream::pending());
        let busy = |items: &[Item]| {
            let signal = items.iter().rev().find_map(|item| match item {
                Item::Complete(time) => Some(*time),
                _ => None,
            });
            // After a record, also a signal from before the first one says nothing new.
            let signal = signal.or((!items.is_empty()).then_some(0));
            let rest = stream::iter(signal).flat_map(|time| stream::repeat(Event::CompleteTo(time)));
            start_with(&rt, items, &[0], rest.chain(stream::pending()))
        };
        let result = without_waiting(quiet(&left).merge(quiet(&right)));
        prop_assert_eq!(&without_waiting(busy(&left).merge(quiet(&right))), &result);
        prop_assert_eq!(&without_waiting(quiet(&left).merge(busy(&right))), &result);
        prop_assert_eq!(&without_waiting(busy(&left).merge(busy(&right))), &result);
    }
}

/// What comes before the merge has had nothing ready ten times in a row, or has ended.
fn without_waiting<T: std::fmt::Debug>(
    pipeline: Pipeline<impl futures::Stream<Item = EventResult<u8, T>> + Unpin>,
) -> Vec<String> {
    let mut events = pipeline.into_events();
    let mut seen = Vec::new();
    let mut quiet = 0;
    while quiet < 10 {
        match events.next().now_or_never() {
            Some(Some(event)) => {
                seen.push(format!("{event:?}"));
                quiet = 0;
            }
            Some(None) => break,
            None => quiet += 1,
        }
    }
    seen
}

#[test]
fn repeated_signals_do_not_hold_back_an_error() {
    use Event::{CompleteTo, Record};
    within_limit(|| {
        let busy = || potok::from_events(stream::repeat(CompleteTo(5)));

        let late = potok::from_events(stream::iter([CompleteTo(5), Record(5, 1)]));
        let seen = without_waiting(late.merge(busy()));
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(seen[1].contains("AlreadyComplete"), "{seen:?}");

        let failed = [Ok(CompleteTo::<u8, i32>(5)), Err("offline")];
        let failed = potok::try_from_events(stream::iter(failed));
        let seen = without_waiting(failed.merge(busy()));
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(seen[1].contains("offline"), "{seen:?}");
    });
}

/// Reads up to the error. Returns the records and the key of the one that failed.
fn until_error<T>(
    pipeline: Pipeline<impl futures::Stream<Item = EventResult<i32, T>> + Unpin>,
) -> (Vec<T>, Option<String>) {
    let mut results: Vec<_> = TestRuntime::new(0).run(pipeline.collect());
    let error = results.pop().unwrap().err().expect("an error at the end");
    let key = error.key().map(str::to_owned);
    (results.into_iter().map(Result::unwrap).collect(), key)
}

fn numbers(
    numbers: impl IntoIterator<Item = i32>,
) -> Pipeline<impl futures::Stream<Item = EventResult<i32, i32>> + Unpin> {
    stream::iter(numbers).keyed(|x| *x)
}

fn fails_at(limit: i32) -> impl Fn(i32) -> Result<i32, &'static str> + Send + 'static {
    move |x| if x == limit { Err("bad") } else { Ok(x) }
}

#[test]
fn the_records_before_a_failing_one_arrive_first() {
    let failing = || numbers([1, 10]).try_map(fails_at(10));
    let ten = Some("10".to_owned());

    let merged = failing().merge(numbers([2, 5, 11]));
    assert_eq!(until_error(merged), (vec![1, 2, 5], ten.clone()));
    let merged = numbers([2, 5, 11]).merge(failing());
    assert_eq!(until_error(merged), (vec![1, 2, 5], ten.clone()));

    // For equal keys the left input goes first, also if it is the one that fails.
    let merged = numbers([10, 10, 11]).merge(failing());
    assert_eq!(until_error(merged), (vec![1, 10, 10], ten.clone()));
    let merged = failing().merge(numbers([10, 10, 11]));
    assert_eq!(until_error(merged), (vec![1], ten.clone()));

    // Other steps on the way do not change the place.
    let graph = numbers([1, 10]).graph(|x| x.try_map(fails_at(10)).combine_latest(x));
    let steps = graph.map(|(x, _)| x).filter(|_| true).named("hall");
    let merged = steps.merge(numbers([2, 5, 11]));
    assert_eq!(until_error(merged), (vec![1, 2, 5], ten));
}

/// The number 90 was a key of the first kind. In the merge it would be a time far in the future.
#[test]
fn a_new_key_takes_the_old_place_from_an_error() {
    let left = numbers([10, 90]).try_map(fails_at(90)).keyed(|x| x / 10);
    let merged = left.merge(numbers([0, 1, 2, 3]));
    assert_eq!(until_error(merged), (vec![0, 10], Some("90".to_owned())));

    // An error of the other input of `with_latest_from` has a time of that input.
    let other = numbers([10, 90]).try_map(fails_at(90));
    let left = numbers([1, 2, 3]).with_latest_from(other).map(|(x, _)| x);
    let merged = left.merge(numbers([0, 1, 2, 3]));
    assert_eq!(until_error(merged), (vec![0, 1], Some("90".to_owned())));

    // An error that a function brings along from another pipeline fails at the record at hand.
    let mut foreign = Some(until_failed(numbers([90]).try_map(fails_at(90))));
    let left = numbers([1, 2]).try_map(move |x| match x {
        2 => Err(foreign.take().unwrap()),
        x => Ok(x),
    });
    let merged = left.merge(numbers([0, 1, 2, 3]));
    assert_eq!(until_error(merged), (vec![0, 1, 1], Some("90".to_owned())));
}

fn until_failed(
    pipeline: Pipeline<impl futures::Stream<Item = EventResult<i32, i32>> + Unpin>,
) -> Error {
    TestRuntime::new(0).run(pipeline.sink(drop)).unwrap_err()
}

#[test]
fn every_signal_goes_on_whatever_the_delay() {
    use Event::{CompleteTo, Record};
    for delay in [0, 1] {
        for swap in [false, true] {
            let rt = TestRuntime::new(0);
            let signals = delayed(&rt, [(0, CompleteTo(3)), (delay, CompleteTo(5))]);
            let signals = potok::from_events(signals);
            let record = potok::from_events(stream::iter([Record(4, 'r')]));
            let events: Vec<_> = if swap {
                rt.run(record.merge(signals).into_events().try_collect())
            } else {
                rt.run(signals.merge(record).into_events().try_collect())
            }
            .unwrap();
            assert_eq!(events, [CompleteTo(3), Record(4, 'r'), CompleteTo(5)]);
        }
    }
}

/// Merges, reads until nothing more can come, and returns what came until then.
fn until_quiet(left: Vec<Event<u8, char>>, right: Vec<Event<u8, char>>) -> Vec<Event<u8, char>> {
    let rt = TestRuntime::new(0);
    let quiet = |events| potok::from_events(stream::iter(events).chain(stream::pending()));
    let mut merged = quiet(left).merge(quiet(right)).into_events();
    let mut seen = Vec::new();
    let end = rt.try_run(async {
        while let Some(event) = merged.next().await {
            seen.push(event.unwrap());
        }
    });
    assert!(end.is_none(), "the inputs never end");
    seen
}

#[test]
fn a_quiet_input_holds_back_only_what_it_could_still_precede() {
    use Event::{CompleteTo, Record};
    // The left input may still send another record at 1, which would go first.
    assert_eq!(
        until_quiet(vec![Record(1, 'l')], vec![Record(1, 'r'), Record(2, 'r')]),
        [Record(1, 'l')]
    );
    // The record at 2 on the left lets the right one at 1 go, but has to wait itself.
    assert_eq!(
        until_quiet(vec![Record(1, 'l'), Record(2, 'l')], vec![Record(1, 'r')]),
        [Record(1, 'l'), Record(1, 'r')]
    );
    // For the left input, which goes first, an equal time on the right is enough.
    assert_eq!(
        until_quiet(vec![Record(1, 'l')], vec![Record(1, 'r')]),
        [Record(1, 'l')]
    );
    // The signal lets the right record at 1 go. The one at 2 shows that 1 is complete for both.
    assert_eq!(
        until_quiet(
            vec![Record(1, 'l'), CompleteTo(1)],
            vec![Record(1, 'r'), Record(2, 'r')]
        ),
        [Record(1, 'l'), Record(1, 'r'), CompleteTo(1)]
    );
    assert_eq!(until_quiet(vec![], vec![Record(1, 'r')]), []);
}

#[test]
fn a_signal_goes_on_once_it_holds_for_both_inputs() {
    use Event::{CompleteTo, Record};
    assert_eq!(
        until_quiet(vec![CompleteTo(5)], vec![CompleteTo(3)]),
        [CompleteTo(3)]
    );
    // The record at 8 also shows that the left input is complete to 5.
    assert_eq!(
        until_quiet(vec![Record(8, 'l')], vec![Record(2, 'r'), CompleteTo(5)]),
        [Record(2, 'r'), CompleteTo(5)]
    );
}

#[test]
fn an_error_waits_for_the_records_before_it_and_for_no_others() {
    let rt = TestRuntime::new(0);
    let failing = || {
        let items = delayed(&rt, [(0, Ok(1)), (0, Ok(5)), (0, Err("connection lost"))]);
        items.pipeline().try_map(|item| item).keyed(|time| *time)
    };
    let quiet = delayed(&rt, [(10, 2), (10, 7)]).chain(stream::pending());
    let mut merged = failing().merge(quiet.keyed(|time| *time));
    let results: Vec<_> = rt.run(async { merged.by_ref().collect().await });
    assert_eq!(results.iter().flatten().collect::<Vec<_>>(), [&1, &2, &5]);
    assert_eq!(results.len(), 4);
    assert!(results[3].is_err());
}

#[test]
fn a_record_that_goes_back_in_time_names_its_input() {
    let hall = stream::iter([1, 6]).keyed(|time| *time).named("hall");
    let yard = stream::iter([2, 5, 4]).keyed(|time| *time).named("yard");
    let mut merged = hall.merge(yard);
    let rt = TestRuntime::new(0);
    rt.run(async {
        assert_eq!(merged.try_next().await.unwrap(), Some(1));
        assert_eq!(merged.try_next().await.unwrap(), Some(2));
        assert_eq!(merged.try_next().await.unwrap(), Some(5));
        let error = merged.try_next().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::BackInTime);
        assert_eq!(error.input(), Some("yard"));
        assert_eq!((error.key(), error.previous_key()), (Some("4"), Some("5")));
        assert!(merged.try_next().await.unwrap().is_none());
    });
}

/// Only an input that failed before it sent anything may go ahead of a quiet one.
#[test]
fn an_error_at_the_very_start_does_not_wait() {
    let quiet = || potok::from_events(stream::pending::<Event<u8, char>>());
    let failed = || potok::try_from_events(stream::iter([Err::<Event<u8, char>, _>("offline")]));
    assert_eq!(without_waiting(quiet().merge(failed())).len(), 1);
    assert_eq!(without_waiting(failed().merge(quiet())).len(), 1);
}

/// Both inputs are complete to 5 and then fail. The right one fails at 4, but this is late: its
/// place is after the signal, as for the left one, and then the left one goes first.
#[test]
fn a_late_error_stands_after_the_last_item() {
    use Event::{CompleteTo, Record};
    for delays in [(0, 0), (0, 9), (9, 0)] {
        let rt = TestRuntime::new(0);
        let left = [(0, Ok(CompleteTo(5))), (delays.0, Err("offline"))];
        let right = [(0, CompleteTo(5)), (delays.1, Record(4, 'r'))];
        let left = potok::try_from_events(delayed(&rt, left)).named("left");
        let right = potok::from_events(delayed(&rt, right)).named("right");
        let error = rt.run(left.merge(right).sink(drop)).unwrap_err();
        assert_eq!(error.input(), Some("left"), "{delays:?}");
    }
}
