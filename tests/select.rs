//! Keeping some of the records, and one stream after another.

mod support;

use std::sync::Arc;

use futures::channel::mpsc;
use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::task::{Context, Poll, noop_waker_ref};
use potok::prelude::*;
use potok::{Boxed, Error, ErrorKind, Unkeyed};
use proptest::collection::vec;
use proptest::prelude::*;
use support::TestRuntime;
use support::items::{Item, Record, delays, input, read_with_keys, start};

fn collect<T>(pipeline: impl futures::Stream<Item = Result<T, Error>>) -> Vec<T> {
    block_on(pipeline.try_collect()).unwrap()
}

/// One of a few values, so that some come again.
fn value(record: Record) -> usize {
    (record.2 * 5 + usize::from(record.0)) % 4
}

type Items = Vec<Item<(u8, usize)>>;

/// The items for which the function says yes. Signals and failures always stay.
fn kept(items: &Items, mut keep: impl FnMut(usize) -> bool) -> Items {
    let keep = |item: &&Item<(u8, usize)>| match item {
        Item::Record((_, value)) => keep(*value),
        _ => true,
    };
    items.iter().filter(keep).cloned().collect()
}

/// Everything before the first record for which the function says no.
fn until(items: &Items, mut keep: impl FnMut(usize) -> bool) -> Items {
    let keep = |item: &&Item<(u8, usize)>| match item {
        Item::Record((_, value)) => keep(*value),
        _ => true,
    };
    items.iter().take_while(keep).cloned().collect()
}

/// Whether the value is among the last `count` different ones before it.
fn is_known(before: &[usize], value: usize, count: usize) -> bool {
    let mut last = Vec::new();
    for value in before.iter().rev() {
        if !last.contains(value) {
            last.push(*value);
        }
    }
    last.iter().take(count).any(|known| *known == value)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn each_step_gives_the_complete_expected_result(
        input in input('a'), delays in delays(), count in 0_usize..6, limit in 0_usize..4, seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays).map(value);
        let all = read_with_keys(&runtime, source());

        // The last record ends the stream, so nothing after it counts.
        let mut first = Vec::new();
        let mut left = count;
        for item in &all {
            if left == 0 {
                break;
            }
            left -= usize::from(matches!(item, Item::Record(_)));
            first.push(item.clone());
        }
        prop_assert_eq!(read_with_keys(&runtime, source().take(count)), first);

        let matching = source().take_while(|x| *x != limit);
        prop_assert_eq!(read_with_keys(&runtime, matching), until(&all, |x| x != limit));

        let mut seen = 0;
        let rest = kept(&all, |_| {
            seen += 1;
            seen > count
        });
        prop_assert_eq!(read_with_keys(&runtime, source().skip(count)), rest.clone());
        let graph = source().graph(|r| r.skip(count));
        prop_assert_eq!(read_with_keys(&runtime, graph), rest);

        let mut found = false;
        let rest = kept(&all, |x| {
            found |= x == limit;
            found
        });
        let skipped = source().skip_while(|x| *x != limit);
        prop_assert_eq!(read_with_keys(&runtime, skipped), rest.clone());
        let graph = source().graph(|r| r.skip_while(move |x| *x != limit));
        prop_assert_eq!(read_with_keys(&runtime, graph), rest);

        let other = move |x| (x != limit).then_some(x);
        let rest = kept(&all, |x| x != limit);
        prop_assert_eq!(read_with_keys(&runtime, source().filter_map(other)), rest.clone());
        let graph = source().graph(|r| r.filter_map(other));
        prop_assert_eq!(read_with_keys(&runtime, graph), rest);

        let mut last = None;
        let changes = kept(&all, |x| last.replace(x) != Some(x));
        prop_assert_eq!(read_with_keys(&runtime, source().changes()), changes.clone());
        let graph = source().graph(|r| r.changes());
        prop_assert_eq!(read_with_keys(&runtime, graph), changes);

        // A record that a step before it leaves out does not count as the previous one.
        let mut last = limit;
        let changes = kept(&all, |x| x != limit && std::mem::replace(&mut last, x) != x);
        let chain = source().filter_map(other).changes();
        prop_assert_eq!(read_with_keys(&runtime, chain), changes.clone());
        let graph = source().graph(|r| r.filter_map(other).changes());
        prop_assert_eq!(read_with_keys(&runtime, graph), changes);

        let mut before = Vec::new();
        let new = kept(&all, |x| {
            let known = is_known(&before, x, count + 1);
            before.push(x);
            !known
        });
        prop_assert_eq!(read_with_keys(&runtime, source().unique(count + 1)), new.clone());
        let graph = source().graph(|r| r.unique(count + 1));
        prop_assert_eq!(read_with_keys(&runtime, graph), new);
    }

    #[test]
    fn concat_goes_on_where_the_first_one_stopped(
        first in input('a'), second in input('b'), later in 0_u8..40, delays in delays(), seed: u64,
    ) {
        let second: Vec<_> = second
            .into_iter()
            .map(|item| match item {
                Item::Record((time, name, position)) => Item::Record((time + later, name, position)),
                Item::Complete(time) => Item::Complete(time + later),
                Item::Failed(name, time) => Item::Failed(name, time.map(|time| time + later)),
            })
            .collect();
        let runtime = TestRuntime::new(seed);
        let one = || start(&runtime, &first, &delays);
        let two = || start(&runtime, &second, &delays);

        let mut expected = read_with_keys(&runtime, one());
        if !matches!(expected.last(), Some(Item::Failed(..))) {
            let keys = |item: &Item<(u8, Record)>| match item {
                Item::Record((time, _)) => (Some(*time), None),
                Item::Complete(time) => (None, Some(*time)),
                Item::Failed(..) => (None, None),
            };
            let last = expected.iter().filter_map(|item| keys(item).0).max();
            let complete = expected.iter().filter_map(|item| keys(item).1).max();
            let passed = |time: u8| Some(time) <= complete || Some(time) < last;
            for item in read_with_keys(&runtime, two()) {
                match item {
                    Item::Complete(time) if passed(time) => continue,
                    Item::Record((time, _)) if passed(time) =>
                    {
                        expected.push(Item::Failed('c', Some(time)));
                        break;
                    }
                    _ => {}
                }
                expected.push(item);
            }
        }
        let both = one().concat(two()).named("c");
        prop_assert_eq!(read_with_keys(&runtime, both), expected);
    }

    /// What was sent since the last time is ready together, and then the other stream goes first.
    #[test]
    fn take_until_ends_with_the_first_record_of_the_other_stream(
        rounds in vec((0_usize..3, vec(0_u8..12, 0..3)), 0..8),
    ) {
        let (main, records) = mpsc::unbounded();
        let (other, events) = mpsc::unbounded::<Result<Event<i32, ()>, &str>>();
        let other_stream = potok::try_from_events(events);
        let mut until = records.pipeline().take_until(other_stream);
        let (mut other, mut sent, mut result) = (Some(other), 0, Ok(true));
        for (count, items) in rounds {
            let before = sent;
            for _ in 0..count {
                // The stream may have ended and dropped its input.
                let _ = main.unbounded_send(sent);
                sent += 1;
            }
            for item in items {
                let Some(sender) = &other else { break };
                let _ = match item {
                    0 => sender.unbounded_send(Ok(Event::Record(9, ()))),
                    1 => sender.unbounded_send(Err("no connection")),
                    2 => {
                        other = None;
                        break;
                    }
                    _ => sender.unbounded_send(Ok(Event::CompleteTo(1))),
                };
                if item < 2 && result == Ok(true) {
                    result = if item == 0 { Ok(false) } else { Err(()) };
                }
            }
            let mut cx = Context::from_waker(noop_waker_ref());
            if result == Ok(true) {
                for x in before..sent {
                    let next = until.poll_next_unpin(&mut cx).map(|x| x.unwrap().unwrap());
                    prop_assert_eq!(next, Poll::Ready(x));
                }
                prop_assert!(until.poll_next_unpin(&mut cx).is_pending());
                continue;
            }
            let end = until.poll_next_unpin(&mut cx);
            if result == Ok(false) {
                prop_assert!(matches!(end, Poll::Ready(None)));
            } else {
                prop_assert!(matches!(end, Poll::Ready(Some(Err(_)))));
            }
            prop_assert!(matches!(until.poll_next_unpin(&mut cx), Poll::Ready(None)));
            prop_assert!(main.is_closed(), "both inputs are dropped");
            prop_assert!(other.is_none_or(|other| other.is_closed()));
            break;
        }
    }
}

#[test]
fn a_repeated_record_counts_as_recent() {
    let seen = |names: &'static str, count| {
        let names = stream::iter(names.chars()).pipeline();
        collect(names.unique(count)).into_iter().collect::<String>()
    };
    assert_eq!(seen("abaca", 2), "abc");
    assert_eq!(seen("abacab", 2), "abcb");
    assert_eq!(seen("aabba", 1), "aba");
}

/// A window has its start and end, so only its value can be the same as before.
#[test]
fn windows_with_the_same_value_are_different_records() {
    let windows = || {
        let numbers = stream::iter([1_u64, 11, 21]).keyed(|x| *x);
        numbers.window(10).accumulate(0, |count, _| *count += 1)
    };
    let ends = windows().changes().map(|w| (w.end, w.value));
    assert_eq!(collect(ends), [(10, 1), (20, 1), (30, 1)]);
    assert_eq!(collect(windows().map(|w| w.value).changes()), [1]);
}

/// The copy of the last record goes with the stream, also when more could still come.
#[test]
fn changes_keeps_no_record_after_a_drop() {
    fn check<K>(changes: impl Fn(Pipeline<Boxed<'static, Unkeyed, Arc<i32>>>) -> K)
    where
        K: futures::Stream<Item = Result<Arc<i32>, Error>> + Unpin,
    {
        let record = Arc::new(1);
        let records = vec![record.clone(), record.clone()];
        let records = stream::iter(records).chain(stream::pending());
        let mut changes = changes(records.pipeline().boxed());
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            changes.poll_next_unpin(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        assert!(changes.poll_next_unpin(&mut cx).is_pending());
        assert_eq!(Arc::strong_count(&record), 2);
        drop(changes);
        assert_eq!(Arc::strong_count(&record), 1);
    }
    check(|records| records.changes());
    check(|records| records.graph(|r| r.changes()));
    check(|records| records.group_by(|_| (), 1).changes().map(|r| r.1));
    check(|records| records.graph(|r| r.group_by(|_| (), 1).changes().map(|r| r.1)));
}

#[test]
#[should_panic(expected = "`unique` needs room for at least one record")]
fn unique_among_none_is_refused() {
    let _ = stream::iter([1]).pipeline().unique(0);
}

#[test]
#[should_panic(expected = "`unique` needs room for at least one record")]
fn unique_among_none_in_a_graph_is_refused() {
    let _ = stream::iter([1]).pipeline().graph(|r| r.unique(0));
}

#[test]
fn the_other_stream_can_end_it_before_the_first_record() {
    let records = stream::iter([1, 2]).pipeline();
    let stop = stream::iter(["stop"]).pipeline();
    assert_eq!(collect(records.take_until(stop)), [0; 0]);
}

#[test]
fn the_other_stream_may_end_or_send_only_signals() {
    let records = || stream::iter([1, 2]).pipeline();
    let nothing = stream::empty::<()>().pipeline();
    assert_eq!(collect(records().take_until(nothing)), [1, 2]);
    let signals = stream::iter([Event::<i32, ()>::CompleteTo(1), Event::CompleteTo(2)]);
    assert_eq!(
        collect(records().take_until(potok::from_events(signals))),
        [1, 2]
    );
}

/// A source that is dropped together with the only copy of the guard outside this test.
fn guarded(items: Vec<i32>) -> (impl futures::Stream<Item = i32> + Unpin, Arc<()>) {
    let alive = Arc::new(());
    let guard = alive.clone();
    let items = stream::iter(items).chain(stream::pending()).map(move |x| {
        let _ = &guard;
        x
    });
    (items, alive)
}

#[test]
fn the_input_is_dropped_with_the_last_record() {
    let (source, alive) = guarded(vec![1, 2, 3]);
    let mut first = source.pipeline().take(2);
    assert_eq!(block_on(first.try_next()).unwrap(), Some(1));
    assert_eq!(Arc::strong_count(&alive), 2);
    assert_eq!(block_on(first.try_next()).unwrap(), Some(2));
    assert_eq!(
        Arc::strong_count(&alive),
        1,
        "with the record, not after it"
    );
    assert_eq!(block_on(first.try_next()).unwrap(), None);

    let (source, alive) = guarded(vec![1]);
    let mut none = source.pipeline().take(0);
    assert_eq!(Arc::strong_count(&alive), 1);
    assert_eq!(block_on(none.try_next()).unwrap(), None);

    let (source, alive) = guarded(vec![1, 2, 3]);
    let mut small = source.pipeline().take_while(|x| *x < 2);
    assert_eq!(collect(&mut small), [1]);
    assert_eq!(Arc::strong_count(&alive), 1);
}

#[test]
fn the_other_stream_is_dropped_when_this_one_ends() {
    let (other, alive) = guarded(vec![]);
    let mut until = stream::iter([1]).pipeline().take_until(other.pipeline());
    assert_eq!(collect(&mut until), [1]);
    assert_eq!(Arc::strong_count(&alive), 1);

    let (other, alive) = guarded(vec![]);
    let failed = stream::iter([1])
        .pipeline()
        .try_map(|_| Err::<i32, _>("broken"));
    let mut until = failed.take_until(other.pipeline());
    assert!(block_on(until.try_next()).is_err());
    assert_eq!(Arc::strong_count(&alive), 1);
}

/// Its key is a time of the other stream, so a `merge` must not wait for that time.
#[test]
fn an_error_of_the_other_stream_has_no_place_in_the_result() {
    let failed = stream::iter([9]).keyed(|x| *x);
    let failed = failed.try_map(|_| Err::<i32, _>("broken"));
    let quiet = stream::pending::<i32>().keyed(|x| *x).take_until(failed);
    let mut both = quiet.merge(stream::iter([3, 5]).keyed(|x| *x));
    let error = block_on(both.try_next()).unwrap_err();
    assert_eq!(error.step().operator, "try_map");
    assert_eq!(error.key(), Some("9"));
}

#[test]
fn concat_does_not_read_the_second_one_early() {
    let (sender, first) = mpsc::unbounded();
    let second = stream::poll_fn(|_| -> Poll<Option<i32>> { panic!("read too early") });
    let mut both = first.pipeline().concat(second.pipeline());
    sender.unbounded_send(1).unwrap();
    let mut cx = Context::from_waker(noop_waker_ref());
    assert!(matches!(
        both.poll_next_unpin(&mut cx),
        Poll::Ready(Some(Ok(1)))
    ));
    assert!(both.poll_next_unpin(&mut cx).is_pending());
}

#[test]
fn concat_ends_with_an_error_of_the_first_one() {
    let failed = stream::iter([1])
        .pipeline()
        .try_map(|_| Err::<i32, _>("broken"));
    let (second, alive) = guarded(vec![2]);
    let mut both = failed.concat(second.pipeline());
    assert!(block_on(both.try_next()).is_err());
    assert_eq!(Arc::strong_count(&alive), 1);
    assert_eq!(block_on(both.try_next()).unwrap(), None);
}

#[test]
fn an_error_of_concat_names_both_keys_and_the_place() {
    let error = |first: Vec<Event<i32, ()>>, second: i32| {
        let first = potok::from_events(stream::iter(first));
        let second = potok::from_events(stream::iter([Event::Record(second, ())]));
        let line = line!() + 1;
        let both = first.concat(second).named("both days");
        let error = block_on(both.try_collect::<Vec<_>>()).unwrap_err();
        assert_eq!(error.step().operator, "concat");
        assert_eq!(error.step().location.line(), line);
        assert_eq!(error.input(), Some("both days"));
        error
    };
    let back = error(vec![Event::Record(5, ())], 4);
    assert_eq!(back.kind(), ErrorKind::BackInTime);
    assert_eq!((back.key(), back.previous_key()), (Some("4"), Some("5")));

    // An older signal after the latest one does not open its time again.
    let signals = [Event::CompleteTo(7), Event::CompleteTo(6)];
    let complete = error(vec![Event::Record(5, ()), signals[0], signals[1]], 7);
    assert_eq!(complete.kind(), ErrorKind::AlreadyComplete);
    let keys = (complete.key(), complete.previous_key());
    assert_eq!(keys, (Some("7"), Some("7")));
}

/// After a record, more with the same key could still come. A signal says that there are none.
#[test]
fn a_signal_for_the_last_record_goes_on() {
    let first = potok::from_events(stream::iter([Event::Record(10, 'a')]));
    let signals = [9, 10, 10].map(Event::CompleteTo);
    let both = first.concat(potok::from_events(stream::iter(signals)));
    let expected = [
        Event::Record(10, 'a'),
        Event::CompleteTo(10),
        Event::CompleteTo(10),
    ];
    assert_eq!(collect(both.into_events()), expected);
}

/// The second stream may repeat what the first one has said, also after its own first record.
#[test]
fn a_signal_that_the_first_one_has_sent_stays_left_out() {
    let record = Event::Record(11, 'b');
    let first = potok::from_events(stream::iter([Event::CompleteTo(10)]));
    let second = stream::iter([record, Event::CompleteTo(10)]);
    let both = first.concat(potok::from_events(second));
    assert_eq!(collect(both.into_events()), [Event::CompleteTo(10), record]);
}

/// The signal for the key of the last record says something new, and an older one does not.
#[test]
fn a_signal_before_the_last_record_of_the_first_one_stays_left_out() {
    let (a, b) = (Event::Record(10, 'a'), Event::Record(10, 'b'));
    let first = potok::from_events(stream::iter([a]));
    let second = stream::iter([b, Event::CompleteTo(9), Event::CompleteTo(10)]);
    let both = first.concat(potok::from_events(second));
    assert_eq!(collect(both.into_events()), [a, b, Event::CompleteTo(10)]);
}

#[test]
fn concat_needs_no_keys() {
    let numbers = |x: [i32; 2]| stream::iter(x).pipeline();
    assert_eq!(
        collect(numbers([3, 1]).concat(numbers([2, 0]))),
        [3, 1, 2, 0]
    );
}
