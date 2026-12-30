//! Joining by the time of the records.

mod support;

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind};
use proptest::prelude::*;
use support::TestRuntime;
use support::items::{Item, Record, delays, input, read, start};

type Pair = (Record, Record);

/// The place of an item in time. A signal comes after the records with the same time, and an error
/// where the failed record would stand, but not before the last item.
fn last_place(items: &[Item]) -> (u8, bool) {
    let places = items.iter().map(|item| match item {
        Item::Record(record) => (record.0, false),
        Item::Complete(time) => (*time, true),
        Item::Failed(_, time) => (time.unwrap_or(0), false),
    });
    places.max().unwrap_or((0, false))
}

/// The complete result, computed without any waiting.
fn expected(main: &[Item], other: &[Item]) -> Vec<Item<Pair>> {
    let failure = other.last().filter(|item| matches!(item, Item::Failed(..)));
    let records = other.iter().filter_map(|item| match item {
        Item::Record(record) => Some(*record),
        _ => None,
    });
    let records: Vec<_> = records.collect();
    let mut result = Vec::new();
    for item in main {
        let record = match *item {
            Item::Record(record) => record,
            Item::Complete(time) => {
                result.push(Item::Complete(time));
                continue;
            }
            Item::Failed(name, time) => {
                result.push(Item::Failed(name, time));
                break;
            }
        };
        // The record looks further than the other input goes, so it meets the error or the end.
        if other.is_empty() || last_place(other) <= (record.0, false) {
            match failure {
                Some(Item::Failed(name, time)) => {
                    result.push(Item::Failed(*name, *time));
                    break;
                }
                _ if records.is_empty() => break,
                _ => {}
            }
        }
        if let Some(latest) = records.iter().rfind(|other| other.0 <= record.0) {
            result.push(Item::Record((record, *latest)));
        }
    }
    result
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    /// Records, signals, errors and the end, whatever the delays.
    #[test]
    fn a_join_gives_the_complete_expected_result(
        (main, other) in (input('m'), input('o')),
        (slow, fast) in (delays(), delays()),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let joined = start(&rt, &main, &slow).join_as_of(start(&rt, &other, &fast));
        let joined = read(&rt, joined, |(main, _)| main.0);
        prop_assert_eq!(joined, expected(&main, &other));
    }

    /// The result is an ordered input again, so it can be joined and merged.
    #[test]
    fn a_join_can_be_joined_and_merged(
        (a, b, c) in (input('a'), input('b'), input('c')),
        (x, y, z) in (delays(), delays(), delays()),
        seed: u64,
    ) {
        let both = |x: &[u64], y: &[u64], z: &[u64]| {
            let rt = TestRuntime::new(seed);
            let joined = start(&rt, &a, x).join_as_of(start(&rt, &b, y)).map(|(a, _)| a);
            let again = joined.join_as_of(start(&rt, &c, z)).map(|(a, _)| a);
            // The check of the order accepts it.
            let again = potok::try_from_events(again.into_events());
            let merged = again.merge(potok::from_events(stream::iter([Event::CompleteTo(0)])));
            read(&rt, merged, |record| record.0)
        };
        prop_assert_eq!(both(&x, &y, &z), both(&[0], &[0], &[0]));
    }
}

/// Joins two inputs that never end, and returns what comes until nothing more can.
fn until_quiet(main: &[Event<u8, i32>], other: &[Event<u8, i32>]) -> Vec<Event<u8, (i32, i32)>> {
    let rt = TestRuntime::new(0);
    let quiet = |items: &[Event<u8, i32>]| {
        potok::from_events(stream::iter(items.to_vec()).chain(stream::pending()))
    };
    let mut joined = quiet(main).join_as_of(quiet(other)).into_events();
    let mut seen = Vec::new();
    let end = rt.try_run(async {
        while let Some(event) = joined.next().await {
            seen.push(event.unwrap());
        }
    });
    assert!(end.is_none(), "the inputs never end");
    seen
}

#[test]
fn a_record_waits_until_its_time_is_complete_in_the_other_input() {
    use Event::{CompleteTo, Record};
    let main = [Record(5, 0)];
    let result = [Record(5, (0, 2))];
    // Another value with time 5 may still come.
    assert_eq!(until_quiet(&main, &[Record(3, 1), Record(5, 2)]), []);
    assert_eq!(until_quiet(&main, &[Record(5, 2), CompleteTo(4)]), []);
    // A later record or the signal says that none comes.
    let other = [Record(5, 1), Record(5, 2), Record(6, 3)];
    assert_eq!(until_quiet(&main, &other), result);
    let other = [Record(3, 2), CompleteTo(5)];
    assert_eq!(until_quiet(&main, &other), result);
    // The value of a later record does not count for the earlier one, which is skipped.
    let main = [Record(5, 0), Record(7, 1)];
    let other = [Record(6, 2), Record(8, 3)];
    assert_eq!(until_quiet(&main, &other), [Record(7, (1, 2))]);
}

#[test]
fn a_signal_does_not_wait_for_the_other_input() {
    use Event::{CompleteTo, Record};
    let main = [CompleteTo(3), Record(5, 0), CompleteTo(5)];
    assert_eq!(until_quiet(&main, &[]), [CompleteTo(3)]);
}

/// How far the other input is read while the main one is quiet.
#[test]
fn a_signal_of_the_main_input_lets_the_other_one_go_on() {
    use Event::{CompleteTo, Record};
    for (main, taken) in [
        (vec![], 0),
        (vec![Record(3, 0)], 4),
        // The records up to 6 and the next one.
        (vec![Record(3, 0), CompleteTo(6)], 7),
        (vec![CompleteTo(6)], 7),
    ] {
        let mut seen = 0;
        let other = stream::iter(1_u8..).inspect(|_| seen += 1).keyed(|x| *x);
        let main = potok::from_events(stream::iter(main).chain(stream::pending()));
        let joined = main.join_as_of(other).sink(drop);
        assert!(TestRuntime::new(0).try_run(joined).is_none());
        assert_eq!(seen, taken);
    }
}

/// The main input goes on only after the other one has got rid of its records up to 4.
#[test]
fn an_older_signal_does_not_hold_the_other_input_back() {
    use Event::{CompleteTo, Record};
    for seed in 0..64 {
        let rt = TestRuntime::new(seed);
        let (tx, rx) = futures::channel::oneshot::channel::<()>();
        let mut tx = Some(tx);
        let main = stream::iter([CompleteTo(10), CompleteTo(1)]).chain(stream::once(async {
            rx.await.unwrap();
            Record(11, 11)
        }));
        let other = stream::iter([2, 3, 4]).inspect(move |x| {
            if *x == 4 {
                tx.take().unwrap().send(()).unwrap();
            }
        });
        let other = other.keyed(|x| *x).buffer_on(1, rt.clone());
        let events = potok::from_events(main).join_as_of(other).into_events();
        let events: Vec<_> = rt.run(events.try_collect()).unwrap();
        // Both signals still go on.
        let expected = [CompleteTo(10), CompleteTo(1), Record(11, (11, 4))];
        assert_eq!(events, expected);
    }
}

fn error_of<T>(pipeline: Pipeline<impl potok::Source<Key = u8, Record = T>>) -> Error {
    TestRuntime::new(0).run(pipeline.sink(drop)).unwrap_err()
}

#[test]
fn an_error_names_its_input_and_keeps_its_time() {
    let times = |times: &[u8]| stream::iter(times.to_vec()).keyed(|time| *time);
    let main = || times(&[1, 7]).named("main");
    let other = || times(&[1, 4, 3]).named("other");
    let error = error_of(main().join_as_of(other()));
    assert_eq!(error.kind(), ErrorKind::BackInTime);
    assert_eq!((error.input(), error.key()), (Some("other"), Some("3")));

    // A merge after the join puts the error at the time of the record that failed.
    let failing = || times(&[1, 4]).try_map(|x| if x == 4 { Err("bad") } else { Ok(x) });
    let joined = main().join_as_of(failing()).map(|(x, _)| x);
    let mut seen = Vec::new();
    let merged = joined.merge(times(&[3, 4, 5]));
    let error = TestRuntime::new(0).run(merged.sink(|x| seen.push(x)));
    assert_eq!(error.unwrap_err().key(), Some("4"));
    assert_eq!(seen, [1, 3]);
}

/// The rest of the main input is not read any more.
#[test]
fn an_other_input_without_records_ends_the_result() {
    let nothing = || stream::empty::<u8>().keyed(|x| *x);
    let endless = stream::iter([1_u8]).chain(stream::pending()).keyed(|x| *x);
    let joined = endless.join_as_of(nothing()).try_collect::<Vec<_>>();
    assert_eq!(TestRuntime::new(0).run(joined).unwrap(), []);
}
