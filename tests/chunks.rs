//! Groups of a fixed number of records, in a pipeline and in a graph.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::channel::mpsc;
use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::{FutureExt, Stream};
use potok::prelude::*;
use potok::{ErrorKind, EventResult, Key, Source};
use proptest::prelude::*;
use support::TestRuntime;
use support::items::{Item, Record, delays, input, read, start};

/// The key of a list is the one of its last record.
fn last_time(list: &[Record]) -> u8 {
    list[list.len() - 1].0
}

/// Each record of the input with the signals that follow it, up to the next record. The first part
/// can have no record.
fn parts(items: &[Item]) -> Vec<&[Item]> {
    let same = |_: &Item, next: &Item| !matches!(next, Item::Record(_));
    items.chunk_by(same).collect()
}

fn expected_chunks(items: &[Item], size: usize) -> Vec<Item<Vec<Record>>> {
    let mut chunk = Vec::new();
    let mut result = Vec::new();
    let parts = parts(items);
    for (index, part) in parts.iter().enumerate() {
        if let Item::Record(record) = part[0] {
            chunk.push(record);
        }
        if chunk.len() == size {
            result.push(Item::Record(std::mem::take(&mut chunk)));
        }
        let failed = part.iter().find_map(|item| match item {
            Item::Failed(name, time) => Some(Item::Failed(*name, *time)),
            _ => None,
        });
        let signals = part.iter().filter_map(|item| match item {
            Item::Complete(time) => Some(*time),
            _ => None,
        });
        if chunk.is_empty() {
            result.extend(signals.map(Item::Complete));
        } else if failed.is_none() {
            // They wait together, and only the latest one is still of use.
            if index == parts.len() - 1 {
                result.push(Item::Record(std::mem::take(&mut chunk)));
            }
            result.extend(signals.max().map(Item::Complete));
        }
        result.extend(failed);
    }
    result
}

fn expected_sliding(items: &[Item], size: usize) -> Vec<Item<Vec<Record>>> {
    let mut records = Vec::new();
    let results = items.iter().filter_map(|item| match item {
        Item::Record(record) => {
            records.push(*record);
            let first = records.len().checked_sub(size)?;
            Some(Item::Record(records[first..].to_vec()))
        }
        Item::Complete(time) => Some(Item::Complete(*time)),
        Item::Failed(name, time) => Some(Item::Failed(*name, *time)),
    });
    results.collect()
}

/// The records of a pipeline with their keys.
fn records<K: potok::Key, T>(pipeline: Pipeline<impl Source<Key = K, Record = T>>) -> Vec<(K, T)> {
    let record = |event: EventResult<K, T>| match event.unwrap() {
        Event::Record(key, record) => Some((key, record)),
        Event::CompleteTo(_) => None,
    };
    block_on(
        pipeline
            .into_events()
            .filter_map(|e| std::future::ready(record(e)))
            .collect(),
    )
}

/// The chunks of a graph together with a second branch.
fn chunks_of_items<K: Key>(
    items: Handle<'_, K, Record>,
    size: usize,
) -> Handle<'_, K, (Vec<Record>, usize)> {
    let count = items.accumulate(0, |count, _| *count += 1);
    items.chunks(size).combine_latest(count)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn chunks_give_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        size in 1_usize..6,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let expected = expected_chunks(&input, size);
        let chunks = start(&rt, &input, &delays).chunks(size);
        prop_assert_eq!(read(&rt, chunks, |list| last_time(list)), expected.clone());
        let chunks = start(&rt, &input, &delays).graph(|r| r.chunks(size));
        prop_assert_eq!(read(&rt, chunks, |list| last_time(list)), expected);
    }

    #[test]
    fn sliding_gives_the_complete_expected_result(
        input in input('a'),
        delays in delays(),
        size in 1_usize..6,
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let expected = expected_sliding(&input, size);
        let last = start(&rt, &input, &delays).sliding(size);
        prop_assert_eq!(read(&rt, last, |list| last_time(list)), expected.clone());
        let last = start(&rt, &input, &delays).graph(|r| r.sliding(size));
        prop_assert_eq!(read(&rt, last, |list| last_time(list)), expected);
    }

    /// At the end, the chunks before a `flatten` go through it before those after it.
    #[test]
    fn chunks_of_items_in_a_graph_equal_those_outside(
        count in 0_u8..30,
        first in 1_usize..6,
        second in 1_usize..6,
        third in 1_usize..6,
    ) {
        let source = || stream::iter((0..count).map(|n| (n, 'a', 0))).keyed(|r| r.0);
        let inside = source().graph(|r| {
            let items = r.chunks(first).flatten().chunks(second).flatten();
            chunks_of_items(items, third)
        });
        let outside = source().chunks(first).flatten().chunks(second).flatten();
        let outside = outside.graph(|r| chunks_of_items(r, third));
        prop_assert_eq!(records(inside), records(outside));
    }

    /// The result can go into a step that works by time.
    #[test]
    fn the_result_has_its_keys_in_order(
        input in input('a'),
        first in 1_usize..6,
        second in 1_usize..6,
    ) {
        let rt = TestRuntime::new(0);
        let source = || start(&rt, &input, &[0]);
        let outside = source().chunks(first).flatten().chunks(second);
        let inside = source().graph(|r| {
            let items = r.chunks(first).flatten();
            let count = items.accumulate(0, |count, _| *count += 1);
            count.combine_latest(items.chunks(second)).map(|(_, chunk)| chunk)
        });
        for events in [outside.into_events().boxed(), inside.into_events().boxed()] {
            let result = rt.run(potok::try_from_events(events).try_collect::<Vec<_>>());
            // The input itself can fail, but not at the check of this order.
            let fails = matches!(input.last(), Some(Item::Failed(..)));
            prop_assert_eq!(result.is_err(), fails);
        }
    }
}

/// What the stream gives without waiting.
#[derive(Debug, PartialEq)]
enum Now {
    Chunk(Vec<u32>),
    Complete(u32),
    Nothing,
    End,
}

fn now(events: &mut (impl Stream<Item = EventResult<u32, Vec<u32>>> + Unpin)) -> Now {
    match events.next().now_or_never() {
        Some(Some(Ok(Event::Record(_, chunk)))) => Now::Chunk(chunk),
        Some(Some(Ok(Event::CompleteTo(time)))) => Now::Complete(time),
        Some(Some(Err(error))) => panic!("{error}"),
        Some(None) => Now::End,
        None => Now::Nothing,
    }
}

/// `make` puts the numbers into chunks of two.
fn signals_wait_for_the_next_record<S>(
    make: impl FnOnce(Pipeline<potok::Boxed<'static, u32, u32>>) -> Pipeline<S>,
) where
    S: Source<Key = u32, Record = Vec<u32>>,
{
    let (input, events) = mpsc::unbounded();
    let mut chunks = make(potok::from_events(events).boxed()).into_events();
    let record = |n: u32| input.unbounded_send(Event::Record(n, n)).unwrap();
    let complete = |time| input.unbounded_send(Event::CompleteTo(time)).unwrap();

    // Nothing waits for these.
    complete(0);
    assert_eq!(now(&mut chunks), Now::Complete(0));
    record(1);
    record(2);
    complete(2);
    assert_eq!(now(&mut chunks), Now::Chunk(vec![1, 2]));
    assert_eq!(now(&mut chunks), Now::Complete(2));

    // An older signal does not replace a later one.
    record(3);
    complete(5);
    complete(4);
    assert_eq!(now(&mut chunks), Now::Nothing);
    record(6);
    assert_eq!(now(&mut chunks), Now::Complete(5));
    assert_eq!(now(&mut chunks), Now::Chunk(vec![3, 6]));

    // At the end the chunk is first.
    record(7);
    complete(9);
    assert_eq!(now(&mut chunks), Now::Nothing);
    drop(input);
    assert_eq!(now(&mut chunks), Now::Chunk(vec![7]));
    assert_eq!(now(&mut chunks), Now::Complete(9));
    assert_eq!(now(&mut chunks), Now::End);
}

#[test]
fn signals_wait_while_a_chunk_fills() {
    signals_wait_for_the_next_record(|numbers| numbers.chunks(2));
}

#[test]
fn signals_wait_while_a_chunk_in_a_graph_fills() {
    signals_wait_for_the_next_record(|numbers| numbers.graph(|n| n.chunks(2)));
}

/// The branch with the result has no unfinished chunk here, but the other one has.
#[test]
fn a_signal_waits_for_every_chunk_of_a_graph() {
    let events = [
        Event::Record(1, 1),
        Event::Record(2, 2),
        Event::CompleteTo(3),
        Event::CompleteTo(4),
    ];
    let sums = potok::from_events(stream::iter(events)).graph(|n| {
        let threes = n.chunks(3).map(|chunk| chunk.len());
        n.chunks(2).map(|chunk| chunk.len()).combine_latest(threes)
    });
    let events: Vec<_> = block_on(sums.into_events().map(Result::unwrap).collect());
    assert_eq!(events, [Event::Record(2, (2, 2)), Event::CompleteTo(4)]);
}

/// The graph received the record, although the chunk did not.
#[test]
fn a_record_that_a_filter_leaves_out_lets_the_signal_go_on() {
    let events = [
        Event::Record(1, 1),
        Event::CompleteTo(2),
        Event::Record(3, 30),
        Event::Record(4, 4),
    ];
    let read = Arc::new(AtomicUsize::new(0));
    let counter = read.clone();
    let count = move |_: &Event<u32, u32>| {
        counter.fetch_add(1, Ordering::SeqCst);
    };
    let source = stream::iter(events).inspect(count);
    let chunks = potok::from_events(source).graph(|n| n.filter(|n| *n < 10).chunks(2));
    let mut chunks = chunks.into_events();
    assert_eq!(now(&mut chunks), Now::Complete(2));
    // It did not wait for the last one.
    assert_eq!(read.load(Ordering::SeqCst), 3);
    assert_eq!(now(&mut chunks), Now::Chunk(vec![1, 4]));
    assert_eq!(now(&mut chunks), Now::End);
}

/// The window would come out as complete if the signal went on.
#[test]
fn an_error_takes_the_waiting_signal_with_it() {
    let source = || {
        let events = [
            Ok(Event::Record(1_u32, 1)),
            Ok(Event::Record(2, 2)),
            Ok(Event::Record(3, 3)),
            Ok(Event::CompleteTo(20)),
            Err("connection lost"),
        ];
        potok::try_from_events(stream::iter(events))
    };
    let events: Vec<_> = block_on(source().chunks(2).into_events().collect());
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].as_ref().unwrap(), &Event::Record(2, vec![1, 2]));
    assert!(events[1].is_err());
    let events: Vec<_> = block_on(source().graph(|n| n.chunks(2)).into_events().collect());
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].as_ref().unwrap(), &Event::Record(2, vec![1, 2]));
    assert!(events[1].is_err());

    let windows = source().chunks(2).window(10).records(9);
    let windows: Vec<_> = block_on(windows.into_events().collect());
    assert_eq!(windows.len(), 1);
    assert!(windows[0].is_err());
}

#[test]
fn a_record_that_is_not_after_a_waiting_signal_is_an_error() {
    for late in [4, 5] {
        let source = || {
            let events = [
                Event::Record(1, 1),
                Event::CompleteTo(5),
                Event::Record(late, 2),
            ];
            potok::from_events(stream::iter(events))
        };
        let outside: Vec<_> = block_on(source().chunks(2).into_events().collect());
        let inside = source().graph(|n| n.chunks(2)).into_events();
        for events in [outside, block_on(inside.collect())] {
            assert_eq!(events.len(), 1);
            let error = events[0].as_ref().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::AlreadyComplete);
            assert_eq!(error.key(), Some(late.to_string().as_str()));
        }
    }
}

/// Unfinished chunks of the same level meet, and their result is a single one.
#[test]
fn the_last_chunks_go_through_the_graph_together() {
    let numbers = stream::iter(1..=5_u32).keyed(|n| *n);
    let pairs = numbers.graph(|n| n.chunks(2).combine_latest(n.chunks(4)));
    assert_eq!(
        records(pairs),
        [(4, (vec![3, 4], vec![1, 2, 3, 4])), (5, (vec![5], vec![5])),]
    );
}

#[test]
fn an_error_in_the_last_chunk_names_the_last_record() {
    let full = |chunk: Vec<u32>| match chunk.len() {
        2 => Ok(chunk),
        _ => Err("too short"),
    };
    let numbers = stream::iter([1, 2, 3, 4_u32]).keyed(|n| *n);
    // The last record is not in the chunk.
    let chunks = numbers.graph(|n| n.filter(|n| *n < 4).chunks(2).try_map(full));
    let results: Vec<_> = block_on(chunks.collect());
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].as_ref().unwrap(), &[1, 2]);
    assert_eq!(results[1].as_ref().unwrap_err().key(), Some("4"));
}

#[test]
fn records_without_a_key_are_enough() {
    let numbers = || stream::iter(1..=5).pipeline();
    let expected = [vec![1, 2], vec![3, 4], vec![5]];
    let chunks: Vec<_> = block_on(numbers().chunks(2).try_collect()).unwrap();
    assert_eq!(chunks, expected);
    let chunks = numbers().graph(|n| n.chunks(2));
    let chunks: Vec<_> = block_on(chunks.try_collect()).unwrap();
    assert_eq!(chunks, expected);
}

fn numbers() -> Pipeline<impl Source<Record = i32>> {
    stream::iter([1]).pipeline()
}

#[test]
#[should_panic(expected = "a chunk needs room for at least one record")]
fn a_chunk_of_zero_is_refused() {
    drop(numbers().chunks(0));
}

#[test]
#[should_panic(expected = "a chunk needs room for at least one record")]
fn a_chunk_of_zero_in_a_graph_is_refused() {
    drop(numbers().graph(|n| n.chunks(0)));
}

#[test]
#[should_panic(expected = "`sliding` needs at least one record")]
fn sliding_over_zero_is_refused() {
    drop(numbers().sliding(0));
}

#[test]
#[should_panic(expected = "`sliding` needs at least one record")]
fn sliding_over_zero_in_a_graph_is_refused() {
    drop(numbers().graph(|n| n.sliding(0)));
}
