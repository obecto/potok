//! Merging by the time of the records.

mod support;

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind};
use proptest::prelude::*;
use support::{TestRuntime, delayed};

type Record = (u8, char, usize);

/// What an input sends: a delay and an event, and whether it fails at its end.
#[derive(Clone, Debug)]
struct Script {
    events: Vec<Event<u8, usize>>,
    fails: bool,
}

/// An ordered input. After some records it declares a time complete, which can be later than the
/// time of the record.
fn script(fails: impl Strategy<Value = bool>) -> impl Strategy<Value = Script> {
    let complete = prop::option::weighted(0.3, 0_u8..4);
    (prop::collection::vec((0_u8..3, complete), 0..12), fails).prop_map(|(steps, fails)| {
        let mut time = 0;
        let mut events = Vec::new();
        for (position, (step, complete)) in steps.into_iter().enumerate() {
            time += step;
            events.push(Event::Record(time, position));
            if let Some(further) = complete {
                events.push(Event::CompleteTo(time + further));
                time += further + 1;
            }
        }
        Script { events, fails }
    })
}

fn delays() -> impl Strategy<Value = Vec<u64>> {
    prop::collection::vec(prop_oneof![Just(0), 0_u64..50], 13)
}

fn input(
    runtime: &TestRuntime,
    script: &Script,
    delays: &[u64],
    name: char,
) -> Pipeline<impl futures::Stream<Item = potok::EventResult<u8, Record>> + Unpin + Send> {
    // The failure is an item of its own after the last event, so it has a delay too.
    let last = script.events.iter().map(|e| match e {
        Event::Record(time, _) | Event::CompleteTo(time) => *time,
    });
    let failure = script
        .fails
        .then(|| Event::Record(last.max().unwrap_or(0) + 1, usize::MAX));
    let events: Vec<_> = script.events.iter().copied().chain(failure).collect();
    let delays = delays.iter().copied().cycle();
    let events = delays.zip(events).collect::<Vec<_>>();
    // The key of the failure must not be seen, so the failing step comes before the keys.
    let events = delayed(runtime, events).map(move |event| match event {
        Event::Record(_, usize::MAX) => Err("connection lost"),
        Event::Record(time, position) => Ok(Event::Record(time, (time, name, position))),
        Event::CompleteTo(time) => Ok(Event::CompleteTo(time)),
    });
    potok::try_from_events(events).named(name)
}

/// The results, and the input and kind of the error if there was one.
fn read(
    runtime: &TestRuntime,
    pipeline: impl futures::Stream<Item = Result<Record, Error>>,
) -> (Vec<Record>, Option<String>) {
    runtime.run(async {
        let mut results = Vec::new();
        let mut pipeline = std::pin::pin!(pipeline);
        while let Some(result) = pipeline.next().await {
            match result {
                Ok(record) => results.push(record),
                Err(error) => {
                    assert_eq!(error.kind(), ErrorKind::StepFailed);
                    return (results, error.input().map(str::to_owned));
                }
            }
        }
        (results, None)
    })
}

/// Everything from both inputs by time, the left one first when times are equal.
fn sorted(left: &Script, right: &Script) -> Vec<Record> {
    let records = |script: &Script, name| {
        let events = script.events.clone().into_iter();
        events.filter_map(move |event| match event {
            Event::Record(time, position) => Some((time, name, position)),
            Event::CompleteTo(_) => None,
        })
    };
    let mut all: Vec<_> = records(left, 'l').chain(records(right, 'r')).collect();
    all.sort_by_key(|record| record.0);
    all
}

proptest! {
    #[test]
    fn every_record_comes_out_once_in_order_whatever_the_delays(
        (left, right) in (script(Just(false)), script(Just(false))),
        (slow, fast) in (delays(), delays()),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let merged = input(&rt, &left, &slow, 'l').merge(input(&rt, &right, &fast, 'r'));
        prop_assert_eq!(read(&rt, merged), (sorted(&left, &right), None));
    }

    #[test]
    fn an_error_of_an_input_has_a_fixed_place(
        (left, right) in (script(any::<bool>()), script(any::<bool>())),
        (a, b, c, d) in (delays(), delays(), delays(), delays()),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let once = input(&rt, &left, &a, 'l').merge(input(&rt, &right, &b, 'r'));
        let again = input(&rt, &left, &c, 'l').merge(input(&rt, &right, &d, 'r'));
        let (records, error) = read(&rt, once);
        let (records_again, error_again) = read(&rt, again);
        prop_assert_eq!(&records, &records_again);
        prop_assert_eq!(error.is_some(), left.fails || right.fails);
        // If both inputs fail, either error may be the first one that is seen.
        if !(left.fails && right.fails) {
            prop_assert_eq!(error, error_again);
        }
        let all = sorted(&left, &right);
        prop_assert_eq!(&records[..], &all[..records.len()], "nothing is missing in between");
    }

    /// The order check of the next pipeline accepts what a merge sends, including its signals.
    #[test]
    fn the_output_is_a_valid_input(
        (a, b, c) in (script(Just(false)), script(Just(false)), script(Just(false))),
        (x, y, z) in (delays(), delays(), delays()),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let two = input(&rt, &a, &x, 'l').merge(input(&rt, &b, &y, 'r'));
        let events = two.into_events().map(|event| event.unwrap());
        let three = potok::from_events(events).merge(input(&rt, &c, &z, 'x'));
        let (records, error) = read(&rt, three);
        prop_assert_eq!(error, None);
        let mut all = sorted(&a, &b);
        let two = all.len();
        all.extend(sorted(&Script { events: vec![], fails: false }, &c));
        all[two..].iter_mut().for_each(|record| record.1 = 'x');
        all.sort_by_key(|record| record.0);
        prop_assert_eq!(records, all);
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
