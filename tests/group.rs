//! A separate state for each group of records.

mod support;

use std::time::Duration;

use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, ErrorKind, Source, Window};
use proptest::prelude::*;
use support::TestRuntime;
use support::clock::Coarse;
use support::items::{
    Item, Record, delays, input, last_time, left_out, read_with_keys, start, without,
};

/// A result: its key, its group and the value.
type Out<T> = (u8, (u8, T));

/// The group of each record, by its position in the input.
fn groups() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(0_u8..4, 12)
}

fn idle() -> impl Strategy<Value = Option<u8>> {
    prop::option::weighted(0.7, 1_u8..12)
}

/// The next step of `$groups`, with or without `idle`.
macro_rules! with_idle {
    ($groups:expr, $idle:expr) => {{
        let groups = $groups;
        match $idle {
            Some(distance) => groups.idle(distance),
            None => groups,
        }
    }};
}

fn records(items: &[Item]) -> Vec<Record> {
    let records = items.iter().filter_map(|item| match item {
        Item::Record(record) => Some(*record),
        _ => None,
    });
    records.collect()
}

/// For each record, the records of its group up to it, back to the last pause that ended the group.
fn expected_states(items: &[Item], groups: &[u8], idle: Option<u8>) -> Vec<Item<Out<Vec<Record>>>> {
    let records = records(items);
    let state = |record: &Record| {
        let group = groups[record.2];
        let same = records.iter().filter(|r| r.2 <= record.2);
        let same: Vec<_> = same.filter(|r| groups[r.2] == group).copied().collect();
        let pause = |pair: &[Record]| idle.is_some_and(|idle| pair[1].0 - pair[0].0 >= idle);
        let first = same
            .windows(2)
            .rposition(pause)
            .map_or(0, |index| index + 1);
        (record.0, (group, same[first..].to_vec()))
    };
    let item = |item: &Item| match item {
        Item::Record(record) => Item::Record(state(record)),
        Item::Complete(time) => Item::Complete(*time),
        Item::Failed(name, time) => Item::Failed(*name, *time),
    };
    items.iter().map(item).collect()
}

/// What `sliding` gives where `accumulate` gives all records.
fn last_of_states(states: Vec<Item<Out<Vec<Record>>>>, size: usize) -> Vec<Item<Out<Vec<Record>>>> {
    let last = |item: Item<Out<Vec<Record>>>| match item {
        Item::Record((time, (group, all))) => {
            let first = all.len().checked_sub(size)?;
            Some(Item::Record((time, (group, all[first..].to_vec()))))
        }
        other => Some(other),
    };
    states.into_iter().filter_map(last).collect()
}

/// One of a few values, so that a group often has the same one again.
fn value(record: &Record) -> u8 {
    record.0 % 3
}

/// What `changes` gives for these values where `accumulate` gives all records.
fn changes_of_states(states: Vec<Item<Out<Vec<Record>>>>) -> Vec<Item<Out<u8>>> {
    let change = |item: Item<Out<Vec<Record>>>| match item {
        Item::Record((time, (group, all))) => {
            let mut values = all.iter().rev().map(value);
            let last = values.next().unwrap();
            (values.next() != Some(last)).then_some(Item::Record((time, (group, last))))
        }
        Item::Complete(time) => Some(Item::Complete(time)),
        Item::Failed(name, time) => Some(Item::Failed(name, time)),
    };
    states.into_iter().filter_map(change).collect()
}

/// Goes through all groups for every item. The input came to its `last` time.
fn expected_chunks(
    items: &[Item],
    last: u8,
    groups: &[u8],
    size: usize,
    idle: Option<u8>,
) -> Vec<Item<Out<Vec<Record>>>> {
    struct Group {
        name: u8,
        last: u8,
        chunk: Vec<Record>,
    }
    // In the order in which they started.
    let mut active: Vec<Group> = Vec::new();
    let mut waiting = None;
    let mut latest = 0;
    let mut result = Vec::new();
    // The end of the input is like a signal that nobody sees.
    let end = Item::Complete(last);
    for (position, item) in items.iter().chain([&end]).enumerate() {
        let is_end = position == items.len();
        let time = match item {
            Item::Record(record) => record.0,
            Item::Complete(time) => *time,
            Item::Failed(name, time) => {
                result.push(Item::Failed(*name, *time));
                return result;
            }
        };
        if let Item::Record(_) = item {
            result.extend(waiting.take().map(Item::Complete));
        }
        for end in 0..=time {
            let is_over = |group: &Group| idle.is_some_and(|idle| group.last + idle == end);
            for group in active.iter().filter(|group| is_over(group)) {
                if !group.chunk.is_empty() {
                    result.push(Item::Record((end, (group.name, group.chunk.clone()))));
                    latest = end;
                }
            }
            active.retain(|group| !is_over(group));
        }
        match item {
            Item::Record(record) => {
                let name = groups[record.2];
                if active.iter().all(|group| group.name != name) {
                    active.push(Group {
                        name,
                        last: 0,
                        chunk: vec![],
                    });
                }
                let group = active.iter_mut().find(|group| group.name == name).unwrap();
                group.last = time;
                group.chunk.push(*record);
                if group.chunk.len() == size {
                    let chunk = std::mem::take(&mut group.chunk);
                    result.push(Item::Record((time, (name, chunk))));
                }
                latest = time;
            }
            _ if is_end => {}
            _ => {
                waiting = waiting.max(Some(time));
                if active.iter().all(|group| group.chunk.is_empty()) {
                    result.extend(waiting.take().map(Item::Complete));
                }
            }
        }
    }
    let rest = active.into_iter().filter(|group| !group.chunk.is_empty());
    result.extend(rest.map(|group| Item::Record((latest, (group.name, group.chunk)))));
    result.extend(waiting.map(Item::Complete));
    result
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Windows {
        length: u8,
        step: u8,
        with_empty: bool,
    },
    Sessions {
        gap: u8,
    },
}

fn shapes() -> impl Strategy<Value = Shape> {
    let windows = (1_u8..10, 1_u8..10, any::<bool>());
    prop_oneof![
        3 => windows.prop_map(|(a, b, with_empty)| Shape::Windows {
            length: a.max(b),
            step: a.min(b),
            with_empty,
        }),
        1 => (1_u8..6).prop_map(|gap| Shape::Sessions { gap }),
    ]
}

type Records = Window<u8, Vec<Record>>;

/// The windows of one group with everything that will ever be in them, and the position of the
/// record with which the group started.
fn windows_of_group(records: &[Record], shape: Shape, idle: Option<u8>) -> Vec<(usize, Records)> {
    // The end of the last window with this record, and the time from which on a new record starts the
    // group anew.
    let end = |record: &Record| match shape {
        Shape::Windows { length, step, .. } => record.0 / step * step + length,
        Shape::Sessions { gap } => record.0 + gap,
    };
    let over = |record: &Record| match (shape, idle) {
        (
            Shape::Windows {
                with_empty: true, ..
            },
            idle,
        ) => idle.map_or(u8::MAX, |idle| end(record).max(record.0 + idle)),
        _ => end(record),
    };
    let mut result = Vec::new();
    for life in records.chunk_by(|a, b| b.0 < over(a)) {
        let (first, last) = (life[0], life[life.len() - 1]);
        let mut add = |start, end, value| {
            let window = Window {
                start,
                end,
                value,
                is_complete: true,
            };
            result.push((first.2, window));
        };
        match shape {
            Shape::Sessions { gap } => add(first.0, last.0 + gap, life.to_vec()),
            Shape::Windows {
                length,
                step,
                with_empty,
            } => {
                for start in (0..150).step_by(step.into()) {
                    let end = start + length;
                    let inside = life.iter().filter(|r| start <= r.0 && r.0 < end);
                    let inside: Vec<_> = inside.copied().collect();
                    let goes_on = idle.is_none_or(|idle| end <= last.0 + idle);
                    if !inside.is_empty() || with_empty && start > first.0 && goes_on {
                        add(start, end, inside);
                    }
                }
            }
        }
    }
    result
}

fn expected_windows(
    items: &[Item],
    last: u8,
    groups: &[u8],
    shape: Shape,
    idle: Option<u8>,
) -> Vec<Item<Out<Records>>> {
    let records = records(items);
    let mut windows = Vec::new();
    for group in 0..4 {
        let same = records.iter().filter(|r| groups[r.2] == group);
        let same: Vec<_> = same.copied().collect();
        for (first, window) in windows_of_group(&same, shape, idle) {
            windows.push((window.end, first, group, window));
        }
    }
    windows.sort_by_key(|(end, first, ..)| (*end, *first));
    for (end, .., window) in &mut windows {
        window.is_complete = *end <= last;
    }
    windows.retain(|(.., window)| window.is_complete || !window.value.is_empty());
    let mut windows = windows.into_iter().peekable();
    let mut result = Vec::new();
    for item in items {
        let (time, passes_on) = match item {
            Item::Record(record) => (record.0, None),
            Item::Complete(time) => (*time, Some(Item::Complete(*time))),
            Item::Failed(name, time) => {
                result.push(Item::Failed(*name, *time));
                return result;
            }
        };
        while let Some((end, _, group, window)) = windows.next_if(|window| window.0 <= time) {
            result.push(Item::Record((end, (group, window))));
        }
        result.extend(passes_on);
    }
    for (end, _, group, window) in windows {
        result.push(Item::Record((end, (group, window))));
    }
    result
}

/// All records of each window.
macro_rules! windows {
    ($groups:expr, $shape:expr) => {
        match $shape {
            Shape::Windows {
                length,
                step,
                with_empty,
            } => {
                let windows = $groups.window(length).every(step);
                let windows = if with_empty {
                    windows.with_empty()
                } else {
                    windows
                };
                windows.records(100).boxed()
            }
            Shape::Sessions { gap } => $groups.session(gap).records(100).boxed(),
        }
    };
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn running_values_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        groups in groups(),
        idle in idle(),
        size in 1_usize..4,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let source = || with_idle!(start(&rt, &input, &delays).group_by(|r| groups[r.2], 4), idle);
        let expected = expected_states(&input, &groups, idle);

        let all = source().accumulate(Vec::new(), |all, record| all.push(record));
        prop_assert_eq!(read_with_keys(&rt, all), expected.clone());
        let last = source().sliding(size);
        prop_assert_eq!(read_with_keys(&rt, last), last_of_states(expected.clone(), size));

        let values = start(&rt, &input, &delays).map(|r| (groups[r.2], value(&r)));
        let changes = with_idle!(values.group_by(|r| r.0, 4), idle).changes();
        let changes = changes.map(|(group, (_, value))| (group, value));
        prop_assert_eq!(read_with_keys(&rt, changes), changes_of_states(expected));
    }

    #[test]
    fn a_graph_gives_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        groups in groups(),
        size in 1_usize..4,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let expected = expected_states(&input, &groups, None);

        let names = groups.clone();
        let all = start(&rt, &input, &delays).graph(|r| {
            let groups = r.group_by(move |r| names[r.2], 4);
            groups.accumulate(Vec::new(), |all, record| all.push(record))
        });
        prop_assert_eq!(read_with_keys(&rt, all), expected.clone());
        let last = start(&rt, &input, &delays);
        let names = groups.clone();
        let last = last.graph(|r| r.group_by(move |r| names[r.2], 4).sliding(size));
        prop_assert_eq!(read_with_keys(&rt, last), last_of_states(expected.clone(), size));

        let values = start(&rt, &input, &delays).map(|r| (groups[r.2], value(&r)));
        let changes = values.graph(|r| r.group_by(|r| r.0, 4).changes());
        let changes = changes.map(|(group, (_, value))| (group, value));
        prop_assert_eq!(read_with_keys(&rt, changes), changes_of_states(expected));
    }

    #[test]
    fn chunks_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        groups in groups(),
        left_out in left_out(),
        idle in idle(),
        size in 1_usize..5,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let source = start(&rt, &input, &delays).filter(|r| !left_out[r.2]);
        let source = source.group_by(|r| groups[r.2], 4);
        let chunks = with_idle!(source, idle).chunks(size);
        let seen = without(&input, &left_out);
        let expected = expected_chunks(&seen, last_time(&input), &groups, size, idle);
        prop_assert_eq!(read_with_keys(&rt, chunks), expected);
    }

    #[test]
    fn windows_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        groups in groups(),
        left_out in left_out(),
        idle in idle(),
        shape in shapes(),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let source = start(&rt, &input, &delays).filter(|r| !left_out[r.2]);
        let source = source.group_by(|r| groups[r.2], 4);
        let windows = windows!(with_idle!(source, idle), shape);
        let seen = without(&input, &left_out);
        let expected = expected_windows(&seen, last_time(&input), &groups, shape, idle);
        prop_assert_eq!(read_with_keys(&rt, windows), expected);
    }

    /// The time of the output never goes back, also with `idle` and at the end of the input.
    #[test]
    fn the_result_has_its_keys_in_order(
        input in input('a'),
        groups in groups(),
        left_out in left_out(),
        idle in idle(),
        size in 1_usize..5,
        shape in shapes(),
    ) {
        let rt = TestRuntime::new(0);
        let records = || start(&rt, &input, &[0]).filter(|r| !left_out[r.2]);
        let source = || with_idle!(records().group_by(|r| groups[r.2], 4), idle);
        let running = source().accumulate((), |_, _| ()).map(|_| ()).into_events().boxed();
        let chunks = source().chunks(size).map(|_| ()).into_events().boxed();
        let windows = windows!(source(), shape).map(|_| ()).into_events().boxed();
        for events in [running, chunks, windows] {
            let result = rt.run(potok::try_from_events(events).try_collect::<Vec<_>>());
            // The input itself can fail, but not at the check of this order.
            let fails = matches!(input.last(), Some(Item::Failed(..)));
            prop_assert_eq!(result.is_err(), fails);
        }
    }

    /// A single group is the same as no groups.
    #[test]
    fn one_group_equals_the_step_without_groups(
        input in input('a'),
        size in 1_usize..5,
        shape in shapes(),
    ) {
        let rt = TestRuntime::new(0);
        let source = || start(&rt, &input, &[0]);
        let one = || source().group_by(|_| (), 1);
        let chunks = read_with_keys(&rt, one().chunks(size).map(|(_, chunk)| chunk));
        prop_assert_eq!(chunks, read_with_keys(&rt, source().chunks(size)));
        let windows = windows!(one(), shape).map(|(_, window)| window);
        let windows = read_with_keys(&rt, windows);
        prop_assert_eq!(windows, read_with_keys(&rt, windows!(source(), shape)));
    }
}

/// All results with their keys, the signals as `None`, and the error at the end if there is one.
fn all<K: potok::Key, T>(
    pipeline: Pipeline<impl Source<Key = K, Record = T>>,
) -> (Vec<(K, Option<T>)>, Option<Error>) {
    let mut events = pipeline.into_events();
    let mut seen = Vec::new();
    loop {
        match block_on(events.try_next()) {
            Ok(Some(Event::Record(key, record))) => seen.push((key, Some(record))),
            Ok(Some(Event::CompleteTo(key))) => seen.push((key, None)),
            Ok(None) => return (seen, None),
            Err(error) => return (seen, Some(error)),
        }
    }
}

/// Records that are only a group.
fn events<const N: usize>(
    events: [Event<u8, char>; N],
) -> Pipeline<impl Source<Key = u8, Record = char>> {
    potok::from_events(stream::iter(events))
}

use Event::{CompleteTo, Record as At};

/// Groups that end at or before the time of the signal come out first. If another group is still
/// filling, the signal waits for the next record.
#[test]
fn a_signal_waits_for_the_groups_that_are_left() {
    let input = [At(1, 'a'), At(4, 'b'), CompleteTo(6), At(8, 'c')];
    let chunks = events(input).group_by(|g| *g, 9).idle(5).chunks(2);
    let (seen, _) = all(chunks);
    let a = |group| Some((group, vec![group]));
    assert_eq!(seen, [(6, a('a')), (6, None), (8, a('b')), (8, a('c'))]);

    let input = [At(1, 'a'), At(1, 'b'), CompleteTo(6), At(8, 'c')];
    let chunks = events(input).group_by(|g| *g, 9).idle(5).chunks(2);
    let (seen, _) = all(chunks);
    assert_eq!(seen, [(6, a('a')), (6, a('b')), (6, None), (8, a('c'))]);
}

/// The last record came at 4, but a group ended at 6 already.
#[test]
fn the_last_chunks_do_not_go_back_in_time() {
    let input = [At(1, 'a'), At(4, 'b'), CompleteTo(6)];
    let chunks = events(input).group_by(|g| *g, 9).idle(5).chunks(2);
    let a = |group| Some((group, vec![group]));
    assert_eq!(all(chunks).0, [(6, a('a')), (6, a('b')), (6, None)]);
}

/// 'a' appears first, but it ends at 4 and starts again after 'b'.
#[test]
fn a_group_that_comes_back_comes_after_the_groups_that_started_before() {
    let groups = || {
        let input = [
            At(1, 'a'),
            At(3, 'b'),
            At(5, 'a'),
            At(5, 'b'),
            CompleteTo(8),
        ];
        events(input).group_by(|g| *g, 9)
    };
    let expected = [
        (4, Some(('a', vec!['a']))),
        (8, Some(('b', vec!['b', 'b']))),
        (8, Some(('a', vec!['a']))),
        (8, None),
    ];
    assert_eq!(all(groups().idle(3).chunks(9)).0, expected);
    let sessions = groups().session(3).records(9);
    let sessions = sessions.map(|(group, session)| (group, session.value));
    assert_eq!(all(sessions).0, expected);
}

/// Results for the same time: one that a record gives at once comes in the order of the input, and
/// what the groups still hold comes last.
#[test]
fn the_first_group_comes_after_a_full_chunk_of_another() {
    let input = [At(1, 'a'), At(2, 'b'), At(3, 'b')];
    let (seen, _) = all(events(input).group_by(|g| *g, 9).chunks(2));
    let expected = [
        (3, Some(('b', vec!['b', 'b']))),
        (3, Some(('a', vec!['a']))),
    ];
    assert_eq!(seen, expected);
}

/// The last record shows that the time of 'b' has come. It also fills the chunk of 'a', which
/// started first.
#[test]
fn an_idle_group_comes_before_the_result_of_the_record() {
    let input = [At(1, 'a'), At(2, 'b'), At(3, 'a'), At(7, 'a')];
    let (seen, _) = all(events(input).group_by(|g| *g, 9).idle(5).chunks(3));
    let expected = [(7, Some(('b', vec!['b']))), (7, Some(('a', vec!['a'; 3])))];
    assert_eq!(seen, expected);
}

/// It may end exactly `idle` after the last record, and the next one would end later.
#[test]
fn the_last_empty_window_ends_at_most_idle_after_the_last_record() {
    let ends = |idle| {
        let groups = events([At(1, 'a'), CompleteTo(20)]).group_by(|g| *g, 9);
        let windows = groups.idle(idle).window(3).with_empty().records(9);
        let (seen, _) = all(windows.map(|(_, window)| window.value.len()));
        seen
    };
    assert_eq!(ends(4), [(3, Some(1)), (20, None)]);
    assert_eq!(ends(5), [(3, Some(1)), (6, Some(0)), (20, None)]);
    assert_eq!(ends(7), [(3, Some(1)), (6, Some(0)), (20, None)]);
    assert_eq!(
        ends(8),
        [(3, Some(1)), (6, Some(0)), (9, Some(0)), (20, None)]
    );
}

#[test]
fn too_many_groups_are_an_error() {
    let count = |count: &mut u32, _| *count += 1;
    let input = || events([At(1, 'a'), At(2, 'b'), At(3, 'a'), At(6, 'c'), At(7, 'd')]);

    let (seen, error) = all(input().group_by(|g| *g, 2).accumulate(0, count));
    assert_eq!(seen.len(), 3);
    let error = error.unwrap();
    assert_eq!(error.kind(), ErrorKind::CapacityReached);
    assert_eq!(error.step().operator, "group_by");
    assert_eq!(error.key(), Some("6"));

    // One that ends exactly then makes room.
    let groups = || input().group_by(|g| *g, 2);
    let (seen, error) = all(groups().idle(4).accumulate(0, count));
    assert_eq!((seen.len(), error.is_none()), (5, true));
    let (seen, error) = all(groups().idle(5).accumulate(0, count));
    assert_eq!((seen.len(), error.is_some()), (3, true));

    // A group with a window ends with it.
    let (seen, error) = all(groups().window(3).accumulate(0, count));
    let results: Vec<_> = seen.iter().map(|(end, w)| (*end, w.unwrap().0)).collect();
    let expected = [(3, 'a'), (3, 'b'), (6, 'a'), (9, 'c'), (9, 'd')];
    assert_eq!((results, error.is_none()), (expected.to_vec(), true));
    // With `with_empty` it goes on.
    let (_, error) = all(groups().window(3).with_empty().accumulate(0, count));
    assert_eq!(error.unwrap().key(), Some("6"));
    let (_, error) = all(groups().idle(4).window(3).with_empty().accumulate(0, count));
    assert!(error.is_none());
}

#[test]
fn too_many_groups_in_a_graph_are_an_error() {
    let input = events([At(1, 'a'), At(2, 'b'), At(3, 'a'), At(6, 'c'), At(7, 'a')]);
    let count = |count: &mut u32, _| *count += 1;
    let (seen, error) = all(input.graph(|r| r.group_by(|g| *g, 2).accumulate(0, count)));
    let expected = [
        (1, Some(('a', 1))),
        (2, Some(('b', 1))),
        (3, Some(('a', 2))),
    ];
    assert_eq!(seen, expected);
    let error = error.unwrap();
    assert_eq!(error.kind(), ErrorKind::CapacityReached);
    assert_eq!(
        (error.step().operator, error.key()),
        ("group_by", Some("6"))
    );
}

#[test]
fn the_errors_of_the_step_have_its_name() {
    let groups = || events([At(1, 'a'), At(2, 'a'), At(250, 'b')]).group_by(|g| *g, 9);
    let error = all(groups().window(10).records(1)).1.unwrap();
    assert_eq!(error.kind(), ErrorKind::CapacityReached);
    assert_eq!((error.step().operator, error.key()), ("window", Some("2")));
    let error = all(groups().session(10).records(2)).1.unwrap();
    assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
    assert_eq!(
        (error.step().operator, error.key()),
        ("session", Some("250"))
    );
}

/// It would only end after the largest time.
#[test]
fn a_group_whose_end_does_not_fit_goes_on() {
    let input = [At(251, 'a'), At(253, 'b'), CompleteTo(255)];
    let chunks = events(input).group_by(|g| *g, 9).idle(5).chunks(2);
    let a = |group| Some((group, vec![group]));
    let (seen, error) = all(chunks);
    assert_eq!(seen, [(253, a('a')), (253, a('b')), (255, None)]);
    assert!(error.is_none());
}

/// With a cut distance, the group would end too early.
#[test]
fn a_distance_too_fine_for_the_clock_is_an_error() {
    let groups = |idle| {
        let input = stream::iter([Coarse(1), Coarse(3)]).keyed(|time| *time);
        input
            .group_by(|_| (), 1)
            .idle(idle)
            .accumulate((), |_, _| ())
    };
    let (seen, error) = all(groups(250));
    let error = error.unwrap();
    assert!(seen.is_empty());
    assert_eq!(error.kind(), ErrorKind::TimeOutOfRange);
    assert_eq!(error.step().operator, "group_by");
    assert_eq!(error.key(), Some("Coarse(1)"));
    assert!(all(groups(300)).1.is_none());
}

#[test]
fn groups_need_no_keys() {
    let source = || stream::iter([1, 2, 3, 5, 7]).pipeline();
    let odd = |x: &i32| x % 2 == 1;
    let sums = source().group_by(odd, 2).accumulate(0, |sum, x| *sum += x);
    let sums: Vec<_> = block_on(sums.try_collect()).unwrap();
    assert_eq!(
        sums,
        [(true, 1), (false, 2), (true, 4), (true, 9), (true, 16)]
    );
    // The even one started later, so it is last.
    let chunks = source().group_by(odd, 2).chunks(3);
    let chunks: Vec<_> = block_on(chunks.try_collect()).unwrap();
    assert_eq!(
        chunks,
        [(true, vec![1, 3, 5]), (true, vec![7]), (false, vec![2])]
    );
}

/// Pipelines with groups can move to other tasks, and records need no `Clone`.
#[test]
fn groups_can_be_sent() {
    struct Single(u64);
    fn is_send<T: Send>(value: T) -> T {
        value
    }
    let source = || stream::iter([Single(1), Single(5)]).keyed(|x| x.0);
    let _ = is_send(source().group_by(|x| x.0, 9).idle(3).chunks(2));
    let _ = is_send(source().group_by(|x| x.0, 9).window(3).records(2));
    let _ = is_send(
        source()
            .group_by(|x| x.0, 9)
            .session(3)
            .accumulate(0, |_, _| ()),
    );
}

#[test]
#[should_panic(expected = "`group_by` needs room for at least one group")]
fn no_room_for_a_group_is_refused() {
    let _ = events([]).group_by(|g| *g, 0);
}

#[test]
#[should_panic(expected = "a group needs some time in which it is not idle")]
fn a_group_that_is_idle_at_once_is_refused() {
    let times = stream::iter([std::time::SystemTime::UNIX_EPOCH]).keyed(|time| *time);
    let _ = times.group_by(|_| (), 1).idle(Duration::ZERO);
}

#[test]
#[should_panic(expected = "a chunk needs room for at least one record")]
fn a_chunk_of_zero_is_refused() {
    let _ = events([]).group_by(|g| *g, 1).chunks(0);
}

#[test]
#[should_panic(expected = "`sliding` needs at least one record")]
fn sliding_over_zero_is_refused() {
    let _ = events([]).group_by(|g| *g, 1).sliding(0);
}

#[test]
#[should_panic(expected = "a window needs a length")]
fn a_window_of_zero_is_refused() {
    let _ = events([]).group_by(|g| *g, 1).window(0);
}

#[test]
#[should_panic(expected = "a session needs a gap")]
fn a_session_of_zero_is_refused() {
    let _ = events([]).group_by(|g| *g, 1).session(0);
}

#[test]
#[should_panic(expected = "`group_by` needs room for at least one group")]
fn no_room_for_a_group_in_a_graph_is_refused() {
    drop(events([]).graph(|r| r.group_by(|g| *g, 0).sliding(1)));
}

#[test]
#[should_panic(expected = "`sliding` needs at least one record")]
fn sliding_over_zero_in_a_graph_is_refused() {
    drop(events([]).graph(|r| r.group_by(|g| *g, 1).sliding(0)));
}
