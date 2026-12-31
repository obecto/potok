//! Random chains of steps against a plain model of how far the input came.
//!
//! In the model, a stream is a list of items. Each one has its key, and the time that the input had
//! come to with it. That one is earlier for a window that the end of the input cut short.

mod support;

use std::collections::BTreeMap;

use futures::stream::{self, TryStreamExt};
use potok::prelude::*;
use potok::{Boxed, Source};
use proptest::prelude::*;
use support::TestRuntime;

/// The records are their own keys.
type Stream = Pipeline<Boxed<'static, u64, u64>>;

#[derive(Clone, Debug, Default)]
struct Model {
    /// The key and the time of the input, which is at most the key.
    items: Vec<(u64, u64)>,
    /// The last time of the input. `None` if there was no record at all.
    end: Option<u64>,
    /// The latest signal. A stream that goes on after this one has to begin later.
    signal: Option<u64>,
}

/// The distance from the record before, and whether a `filter` leaves it out.
type Input = Vec<(u64, bool)>;

#[derive(Clone, Debug)]
enum Op {
    Buffer(usize),
    LeaveOut(u64),
    Take(usize),
    TakeWhile(u64),
    Chunks(usize),
    ChunksInGraph(usize),
    Windows {
        groups: u64,
        length: u64,
        step: u64,
    },
    Sessions {
        groups: u64,
        gap: u64,
    },
    Concat(Second),
    Merge {
        input: Input,
        cut: Option<u64>,
        is_left: bool,
    },
}

#[derive(Clone, Debug)]
enum Second {
    /// Goes on after the first stream, and can end with windows that were cut short too.
    Goes { input: Input, cut: Option<u64> },
    /// Says nothing new.
    OldSignal(u64),
}

fn keys(start: u64, input: &Input) -> Vec<(u64, bool)> {
    let keys = input.iter().scan(start, |last, (distance, is_kept)| {
        *last += distance;
        Some((*last, *is_kept))
    });
    keys.collect()
}

/// An input that begins at this time. The second part of `cut` makes windows of it.
fn input(start: u64, input: &Input, cut: Option<u64>) -> (Stream, Model) {
    let keys = keys(start, input);
    let kept = keys.iter().filter(|(_, is_kept)| *is_kept);
    let model = Model {
        items: kept.map(|(key, _)| (*key, *key)).collect(),
        end: keys.last().map(|(key, _)| *key),
        signal: None,
    };
    let stream = stream::iter(keys).keyed(|(key, _)| *key);
    let stream = stream.filter(|(_, is_kept)| *is_kept).map(|(key, _)| key);
    match cut {
        Some(length) => {
            let stream = stream.window(length).records(99).map(|w| w.end);
            (stream.boxed(), windows(&model, 1, length, length))
        }
        None => (stream.boxed(), model),
    }
}

impl Op {
    fn apply(&self, stream: Stream, model: Model, runtime: &TestRuntime) -> (Stream, Model) {
        match *self {
            Op::Buffer(size) => (stream.buffer_on(size, runtime.clone()).boxed(), model),
            Op::LeaveOut(rest) => {
                let keep = move |key: &u64| key % 4 != rest;
                let mut model = model;
                model.items.retain(|(key, _)| keep(key));
                (stream.filter(keep).boxed(), model)
            }
            Op::Take(count) => (stream.take(count).boxed(), take(model, count)),
            Op::TakeWhile(limit) => {
                let count = model.items.iter().take_while(|(key, _)| *key < limit);
                let count = count.count();
                let mut stopped = take(model.clone(), count + 1);
                stopped.items.truncate(count);
                (stream.take_while(move |key| *key < limit).boxed(), stopped)
            }
            Op::Chunks(size) => {
                let stream = stream.chunks(size).map(|chunk| chunk[chunk.len() - 1]);
                (stream.boxed(), chunks(&model, size))
            }
            Op::ChunksInGraph(size) => {
                let last = |chunk: Vec<u64>| chunk[chunk.len() - 1];
                let stream = stream.graph(move |x| x.chunks(size).map(last));
                (stream.boxed(), chunks(&model, size))
            }
            Op::Windows {
                groups,
                length,
                step,
            } => {
                let stream = stream.group_by(move |key| key % groups, 9);
                let stream = stream.window(length).every(step).records(999);
                let stream = stream.map(|(_, window)| window.end);
                (stream.boxed(), windows(&model, groups, length, step))
            }
            Op::Sessions { groups, gap } => {
                let stream = stream.group_by(move |key| key % groups, 9);
                let stream = stream.session(gap).records(999).map(|(_, w)| w.end);
                (stream.boxed(), sessions(&model, groups, gap))
            }
            Op::Concat(ref second) => {
                let given = model.items.last().map_or(0, |(key, _)| *key);
                let (second, after) = match second {
                    Second::Goes { input: all, cut } => {
                        let start = model.signal.map_or(0, |signal| signal + 1);
                        input(given.max(start), all, *cut)
                    }
                    Second::OldSignal(before) => {
                        let time = given.saturating_sub(*before);
                        let time = time.max(model.signal.unwrap_or(0));
                        let signal = stream::iter([Event::CompleteTo(time)]);
                        let model = Model {
                            items: vec![],
                            end: Some(time),
                            signal: Some(time),
                        };
                        (potok::from_events(signal).boxed(), model)
                    }
                };
                (stream.concat(second).boxed(), concat(model, after))
            }
            Op::Merge {
                input: ref all,
                cut,
                is_left,
            } => {
                let (other, second) = input(0, all, cut);
                if is_left {
                    (other.merge(stream).boxed(), merge(&second, &model))
                } else {
                    (stream.merge(other).boxed(), merge(&model, &second))
                }
            }
        }
    }
}

fn take(mut model: Model, count: usize) -> Model {
    if model.items.len() >= count {
        model.items.truncate(count);
        model.end = model.items.last().map(|(_, time)| *time);
    }
    model
}

fn chunks(model: &Model, size: usize) -> Model {
    let chunks = model.items.chunks(size).map(|chunk| {
        let (key, time) = chunk[chunk.len() - 1];
        // One that is still filling comes only at the end.
        let is_full = chunk.len() == size;
        let end = model.end.expect("a record has come");
        (key, if is_full { time } else { end.min(key) })
    });
    Model {
        items: chunks.collect(),
        ..*model
    }
}

/// `add` puts a record into the windows of its group. A window is its end, its group and its start.
fn close_windows(
    model: &Model,
    mut add: impl FnMut(&mut BTreeMap<(u64, u64, u64), ()>, u64),
) -> Model {
    let mut open = BTreeMap::new();
    let mut items = vec![];
    let mut close = |open: &mut BTreeMap<(u64, u64, u64), ()>, up_to: u64, time: u64| {
        while let Some(first) = open.first_entry().filter(|first| first.key().0 <= up_to) {
            let end = first.remove_entry().0.0;
            items.push((end, time.min(end)));
        }
    };
    for (key, time) in &model.items {
        close(&mut open, *key, *time);
        add(&mut open, *key);
    }
    if let Some(end) = model.end {
        close(&mut open, u64::MAX, end);
    }
    Model { items, ..*model }
}

fn windows(model: &Model, groups: u64, length: u64, step: u64) -> Model {
    close_windows(model, |open, key| {
        let starts = (0..=key / step).map(|number| number * step);
        for start in starts.filter(|start| start + length > key) {
            open.insert((start + length, key % groups, start), ());
        }
    })
}

fn sessions(model: &Model, groups: u64, gap: u64) -> Model {
    close_windows(model, |open, key| {
        let group = key % groups;
        open.retain(|(_, other, _), ()| *other != group);
        open.insert((key + gap, group, 0), ());
    })
}

fn concat(first: Model, second: Model) -> Model {
    // What the first one has given, but no later than its input came in all.
    let given = first.items.last().map(|(key, _)| *key).min(first.end);
    let end = match second.end {
        None => first.end,
        end => end.max(given),
    };
    let mut items = first.items;
    // The keys of the second one are not earlier than the last one of the first.
    let later = second.items.into_iter();
    items.extend(later.map(|(key, time)| (key, Some(time).max(given).unwrap())));
    let signal = second.signal.or(first.signal);
    Model { items, end, signal }
}

fn merge(left: &Model, right: &Model) -> Model {
    let (mut l, mut r) = (left.items.as_slice(), right.items.as_slice());
    let mut items = vec![];
    // An input counts with its next item, or with its end.
    let time = |rest: &[(u64, u64)], end| rest.first().map(|(_, time)| *time).or(end);
    while let Some(key) = l.first().into_iter().chain(r.first()).map(|x| x.0).min() {
        let time = time(l, left.end).max(time(r, right.end)).unwrap();
        items.push((key, time.min(key)));
        let side = if l.first().is_some_and(|x| x.0 == key) {
            &mut l
        } else {
            &mut r
        };
        *side = &side[1..];
    }
    let end = left.end.max(right.end);
    let signal = left.signal.max(right.signal);
    Model { items, end, signal }
}

/// The windows of this length, also those without records: `(end, count, is_complete)`.
fn expected(model: &Model, length: u64) -> Vec<(u64, u32, bool)> {
    let mut all = vec![];
    let mut open: Option<(u64, u32)> = None;
    // `up_to` closes windows, and `time` says which of them are complete.
    let mut close = |open: &mut Option<(u64, u32)>, up_to: u64, time: u64| {
        while let Some((end, count)) = open.take_if(|(end, _)| *end <= up_to) {
            let is_complete = end <= time;
            if count > 0 || is_complete {
                all.push((end, count, is_complete));
            }
            *open = Some((end + length, 0));
        }
    };
    for (key, time) in &model.items {
        close(&mut open, *key, *time);
        open.get_or_insert((key - key % length + length, 0)).1 += 1;
    }
    if let Some(time) = model.end {
        close(&mut open, time, time);
    }
    all.extend(
        open.filter(|(_, count)| *count > 0)
            .map(|(end, count)| (end, count, false)),
    );
    all
}

fn inputs() -> impl Strategy<Value = Input> {
    let record = (0..12_u64, prop::bool::weighted(0.7));
    prop::collection::vec(record, 0..6)
}

fn cuts() -> impl Strategy<Value = Option<u64>> {
    prop::option::of(5..20_u64)
}

fn ops() -> impl Strategy<Value = Op> {
    let goes = (inputs(), cuts()).prop_map(|(input, cut)| Second::Goes { input, cut });
    let second = prop_oneof![3 => goes, 1 => (0..30_u64).prop_map(Second::OldSignal)];
    let windows = (1..3_u64, 5..30_u64, 1..=10_u64);
    let windows = windows.prop_map(|(groups, length, step)| Op::Windows {
        groups,
        length,
        step: step.min(length),
    });
    let merge = (inputs(), cuts(), any::<bool>());
    prop_oneof![
        4 => (1..5_usize).prop_map(Op::Buffer),
        2 => (0..4_u64).prop_map(Op::LeaveOut),
        1 => (0..8_usize).prop_map(Op::Take),
        1 => (0..60_u64).prop_map(Op::TakeWhile),
        1 => (1..4_usize).prop_map(Op::Chunks),
        1 => (1..4_usize).prop_map(Op::ChunksInGraph),
        2 => windows,
        1 => (1..3_u64, 1..20_u64).prop_map(|(groups, gap)| Op::Sessions { groups, gap }),
        4 => second.prop_map(Op::Concat),
        2 => merge.prop_map(|(input, cut, is_left)| Op::Merge { input, cut, is_left }),
    ]
}

fn chain(
    first: &(Input, Option<u64>),
    ops: &[Op],
    runtime: &TestRuntime,
) -> (
    Pipeline<impl Source<Key = u64, Record = u64> + use<>>,
    Model,
) {
    let start = input(0, &first.0, first.1);
    ops.iter().fold(start, |(stream, model), op| {
        op.apply(stream, model, runtime)
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn every_chain_knows_how_far_its_input_came(
        first in (inputs(), cuts()),
        ops in prop::collection::vec(ops(), 0..6),
        length in 3..15_u64,
        seed in any::<u64>(),
        read_before in 0..3_usize,
    ) {
        let runtime = TestRuntime::new(seed);
        let (stream, model) = chain(&first, &ops, &runtime);
        let windows = stream.window(length).with_empty().accumulate(0, |n, _| *n += 1);
        let windows = windows.map(|w| (w.end, w.value, w.is_complete));
        let windows: Vec<_> = runtime.run(windows.try_collect()).unwrap();
        prop_assert_eq!(windows, expected(&model, length));

        // The same for a group, and for windows that are attached to a stream that was read before.
        let (mut stream, mut model) = chain(&first, &ops, &runtime);
        for _ in 0..read_before.min(model.items.len()) {
            let (key, _) = model.items.remove(0);
            prop_assert_eq!(runtime.run(stream.try_next()).unwrap(), Some(key));
        }
        let windows = stream.group_by(|_| (), 1).window(length).with_empty();
        let windows = windows.accumulate(0, |n, _| *n += 1);
        let windows = windows.map(|((), w)| (w.end, w.value, w.is_complete));
        let windows: Vec<_> = runtime.run(windows.try_collect()).unwrap();
        prop_assert_eq!(windows, expected(&model, length));
    }
}
