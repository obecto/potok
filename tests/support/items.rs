//! Ordered inputs with signals and failures, for the operators that work by the time of the records.

use futures::stream::{self, StreamExt};
use potok::EventResult;
use potok::prelude::*;
use proptest::prelude::*;

use super::{TestRuntime, delayed};

pub type Record = (u8, char, usize);

/// What an input sends, and also what a step that works by time should give.
#[derive(Clone, Debug, PartialEq)]
pub enum Item<T = Record> {
    Record(T),
    Complete(u8),
    /// The input that failed, and the time of the record if the step that failed knew it.
    Failed(char, Option<u8>),
}

/// An ordered input. Its signals can be later than the last record, equal, older or repeated. It
/// ends, fails at a record, which can also be a late one, or fails without a record.
pub fn input(name: char) -> impl Strategy<Value = Vec<Item>> {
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

/// The input as a pipeline. An item goes in when its delay has passed.
pub fn start(
    runtime: &TestRuntime,
    items: &[Item],
    delays: &[u64],
) -> Pipeline<impl potok::Source<Key = u8, Record = Record> + Send> {
    start_with(runtime, items, delays, stream::empty())
}

/// The same with `rest` after the last item.
pub fn start_with<'r, R>(
    runtime: &'r TestRuntime,
    items: &[Item],
    delays: &[u64],
    rest: R,
) -> Pipeline<impl potok::Source<Key = u8, Record = Record> + Send + use<'r, R>>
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

/// Reads everything. `time_of` says which key a record must have.
pub fn read<T>(
    runtime: &TestRuntime,
    pipeline: Pipeline<impl potok::Source<Key = u8, Record = T>>,
    time_of: impl Fn(&T) -> u8,
) -> Vec<Item<T>> {
    let item = |item| match item {
        Item::Record((time, record)) => {
            assert_eq!(time, time_of(&record), "a record keeps its key");
            Item::Record(record)
        }
        Item::Complete(time) => Item::Complete(time),
        Item::Failed(name, time) => Item::Failed(name, time),
    };
    let items = read_with_keys(runtime, pipeline);
    items.into_iter().map(item).collect()
}

/// Reads everything, each record with its key.
pub fn read_with_keys<T>(
    runtime: &TestRuntime,
    pipeline: Pipeline<impl potok::Source<Key = u8, Record = T>>,
) -> Vec<Item<(u8, T)>> {
    let item = |event: EventResult<u8, T>| match event {
        Ok(Event::Record(time, record)) => Item::Record((time, record)),
        Ok(Event::CompleteTo(time)) => Item::Complete(time),
        Err(error) => {
            let name = error.input().unwrap().chars().next().unwrap();
            Item::Failed(name, error.key().map(|key| key.parse().unwrap()))
        }
    };
    runtime.run(pipeline.into_events().map(item).collect())
}

/// Which records a step in front leaves out, by their position in the input.
pub fn left_out() -> impl Strategy<Value = Vec<bool>> {
    prop_oneof![
        Just(vec![false; 12]),
        prop::collection::vec(prop::bool::weighted(0.3), 12)
    ]
}

/// The same input without those records.
pub fn without(items: &[Item], left_out: &[bool]) -> Vec<Item> {
    let stays = |item: &&Item| !matches!(item, Item::Record(record) if left_out[record.2]);
    items.iter().filter(stays).cloned().collect()
}

/// The last time that the input comes to, before anything is left out.
pub fn last_time(items: &[Item]) -> u8 {
    let time = |item: &Item| match item {
        Item::Record(record) => Some(record.0),
        Item::Complete(time) => Some(*time),
        Item::Failed(_, time) => *time,
    };
    items.iter().filter_map(time).max().unwrap_or(0)
}

pub fn delays() -> impl Strategy<Value = Vec<u64>> {
    prop::collection::vec(prop_oneof![Just(0), 0_u64..50], 13)
}
