//! Random chains of steps against a plain model of how far the input came.
//!
//! In the model, a stream is a list of events. Each one has its key, and the time that the input had
//! come to with it. That one is earlier for a window that the end of the input cut short. It belongs
//! to the event for good, so no step of the model can ask for it later.
//!
//! The inputs are not always ready. That must not change any result.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::task::Poll;

use futures::FutureExt;
use futures::stream::{self, TryStreamExt};
use potok::prelude::*;
use potok::{Boxed, Source, Unkeyed};
use proptest::prelude::*;
use support::TestRuntime;

/// The records are their own keys.
type Stream = Pipeline<Boxed<'static, u64, u64>>;

/// For the same key, a signal comes after the records.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Record,
    Signal,
}

#[derive(Clone, Copy, Debug)]
struct Item {
    key: u64,
    kind: Kind,
    /// How far the input had come, at most the key.
    time: u64,
}

fn record(key: u64, time: u64) -> Item {
    let (kind, time) = (Kind::Record, time.min(key));
    Item { key, kind, time }
}

/// A signal is always for a time that the input came to.
fn signal(key: u64) -> Item {
    let (kind, time) = (Kind::Signal, key);
    Item { key, kind, time }
}

/// How the stream ends. The time is the last one of the input, or `None` if nothing came at all.
#[derive(Clone, Copy, Debug)]
enum End {
    Of(Option<u64>),
    /// An error, and the key of the record that failed, if there is one.
    Failed(Option<u64>, Option<u64>),
}

impl End {
    fn time(self) -> Option<u64> {
        let (End::Of(time) | End::Failed(_, time)) = self;
        time
    }
}

#[derive(Clone, Debug)]
struct Model {
    items: Vec<Item>,
    end: End,
}

impl Model {
    /// How far the input had come with the last of these items.
    fn given(&self) -> Option<u64> {
        self.items.iter().map(|item| item.time).max()
    }

    /// The model of a stream that stops after so many items.
    fn cut(&self, count: usize) -> Model {
        let items = self.items[..count].to_vec();
        let end = End::Of(items.iter().map(|item| item.time).max());
        Model { items, end }
    }

    fn after_records(&self, count: usize) -> Option<usize> {
        let records = self.items.iter().enumerate();
        let mut records = records.filter(|(_, item)| item.kind == Kind::Record);
        match count.checked_sub(1) {
            None => Some(0),
            Some(before) => records.nth(before).map(|(index, _)| index + 1),
        }
    }

    fn records(&self) -> usize {
        let items = self.items.iter();
        items.filter(|item| item.kind == Kind::Record).count()
    }

    fn first_record(&self, is_it: impl Fn(u64) -> bool) -> Option<usize> {
        let mut items = self.items.iter();
        items.position(|item| item.kind == Kind::Record && is_it(item.key))
    }
}

#[derive(Clone, Copy, Debug)]
enum What {
    /// The distance from the latest time so far, and whether a `filter` lets it through.
    Record(u64, bool),
    /// The same distance for a signal. For an old one it is negative.
    Complete(i64),
    /// Nothing comes after it.
    Failure,
}

/// What comes, and how often the input is not ready before it and before its end.
type Input = (Vec<(usize, What)>, usize);

#[derive(Clone, Debug)]
enum Op {
    Buffer(usize),
    LeaveOut(u64),
    KeepBelow(u64),
    FailAt(u64),
    /// Up to so many calls at a time. How long one takes depends on the key.
    MapAsync(usize),
    FailAtAsync(usize, u64),
    Take(usize),
    TakeWhile(u64),
    TakeUntil(Other),
    WithLatest(Other),
    JoinAsOf(Option<u64>),
    Chunks(usize),
    ChunksInGraph(usize),
    ChunksAndWindowsInGraph(usize, u64),
    Windows {
        groups: u64,
        length: u64,
        step: u64,
    },
    Sessions {
        groups: u64,
        gap: u64,
    },
    Concat {
        second: Input,
        cut: Option<u64>,
        /// Whether a `filter` after it lets the second stream through.
        is_kept: bool,
    },
    Merge {
        input: Input,
        cut: Option<u64>,
        is_left: bool,
    },
}

/// Another stream. It says one thing, when so many records of the main one are left, and after so many
/// polls.
#[derive(Clone, Copy, Debug)]
struct Other {
    left: usize,
    polls: usize,
    says: Says,
}

#[derive(Clone, Copy, Debug)]
enum Says {
    Value,
    Nothing,
    Failure,
}

/// How many records had reached the step when the other stream spoke. It may never have.
type Seen = Arc<OnceLock<usize>>;

impl Other {
    fn attach(
        self,
        main: Stream,
        chain: &Chain,
    ) -> (Stream, Pipeline<Boxed<'static, Unkeyed, ()>>, Seen) {
        // After another step like this, nobody knows how many records there will be.
        let records = match chain.is_sure {
            true => (chain.models)()[0].records().saturating_sub(self.left),
            false => self.left,
        };
        let count = Arc::new(AtomicUsize::new(0));
        let seen = Seen::default();
        let (counted, noted, mut polls) = (count.clone(), seen.clone(), self.polls);
        let main = main.map(move |key| {
            counted.fetch_add(1, SeqCst);
            key
        });
        let other = stream::poll_fn(move |cx| {
            let count = count.load(SeqCst);
            if noted.get().is_some() {
                return Poll::Ready(None);
            }
            if count >= records && polls == 0 {
                noted.set(count).unwrap();
                let says_something = !matches!(self.says, Says::Nothing);
                return Poll::Ready(says_something.then_some(self.says));
            }
            polls -= usize::from(count >= records);
            cx.waker().wake_by_ref();
            Poll::Pending
        });
        let other = other.pipeline().try_map(|says| match says {
            Says::Failure => Err("failed"),
            _ => Ok(()),
        });
        (main.boxed(), other.boxed(), seen)
    }
}

/// After how many items the other stream spoke. It counts the records only, so there is one answer for
/// each signal that may have come after the last of them.
fn places(model: &Model, seen: usize) -> Vec<usize> {
    let Some(first) = model.after_records(seen) else {
        return vec![];
    };
    let signals = model.items[first..].iter();
    let signals = signals.take_while(|item| item.kind == Kind::Signal);
    (first..=first + signals.count()).collect()
}

struct Chain {
    stream: Stream,
    /// What the stream can give, asked after it has ended. There can be several answers after a step
    /// with an [`Other`].
    models: Box<dyn Fn() -> Vec<Model>>,
    /// Whether there is only one answer.
    is_sure: bool,
    /// No key can be later.
    limit: u64,
}

impl Chain {
    fn step(
        self,
        stream: Pipeline<impl Source<Key = u64, Record = u64> + Send + 'static>,
        model: impl Fn(&Model) -> Model + 'static,
    ) -> Self {
        Self {
            stream: stream.boxed(),
            models: Box::new(move || (self.models)().iter().map(&model).collect()),
            ..self
        }
    }

    /// A step with several answers. All of them have the same records and the same latest signal.
    fn steps(
        self,
        stream: Pipeline<impl Source<Key = u64, Record = u64> + Send + 'static>,
        models: impl Fn(&Model) -> Vec<Model> + 'static,
    ) -> Self {
        let is_sure = self.is_sure;
        let chain = self.race(stream.boxed(), models);
        Self { is_sure, ..chain }
    }

    fn filter(mut self, keep: impl Fn(&u64) -> bool + Copy + Send + 'static) -> Self {
        let stream = std::mem::replace(&mut self.stream, no_records());
        self.step(stream.filter(keep), move |model| {
            let mut model = model.clone();
            let is_kept = |item: &Item| item.kind == Kind::Signal || keep(&item.key);
            model.items.retain(is_kept);
            model
        })
    }

    fn race(self, stream: Stream, models: impl Fn(&Model) -> Vec<Model> + 'static) -> Self {
        Self {
            stream,
            models: Box::new(move || (self.models)().iter().flat_map(&models).collect()),
            is_sure: false,
            limit: self.limit,
        }
    }
}

/// An input whose records begin at this time. With `cut`, windows of this length are made of it.
fn input(start: u64, (all, pending_at_end): &Input, cut: Option<u64>) -> Chain {
    let mut events = vec![];
    // The latest time so far, and the first one that a record can have.
    let (mut came, mut next) = (None, start);
    let mut items = vec![];
    let mut has_failed = false;
    for (pending, what) in all {
        let last = came.unwrap_or(start);
        let event = match *what {
            What::Record(distance, is_kept) => {
                let key = (last + distance).max(next);
                came = came.max(Some(key));
                next = key;
                items.extend(is_kept.then(|| record(key, key)));
                Ok(Event::Record(key, (key, is_kept)))
            }
            What::Complete(distance) => {
                let key = last.saturating_add_signed(distance);
                came = came.max(Some(key));
                next = next.max(key + 1);
                items.push(signal(key));
                Ok(Event::CompleteTo(key))
            }
            What::Failure => {
                has_failed = true;
                Err("failed")
            }
        };
        events.push((*pending, event));
        if has_failed {
            break;
        }
    }
    let end = if has_failed {
        End::Failed(None, came)
    } else {
        End::Of(came)
    };

    let events = events
        .into_iter()
        .map(|(pending, event)| (pending, Some(event)));
    let mut events = events.chain([(*pending_at_end, None)]).collect::<Vec<_>>();
    events.reverse();
    let events = stream::poll_fn(move |cx| match events.last_mut() {
        Some((pending @ 1.., _)) => {
            *pending -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
        _ => Poll::Ready(events.pop().and_then(|(_, event)| event)),
    });
    let stream = potok::try_from_events(events).filter(|(_, is_kept)| *is_kept);
    let model = Model { items, end };
    let chain = Chain {
        stream: stream.map(|(key, _)| key).boxed(),
        models: Box::new(move || vec![model.clone()]),
        is_sure: true,
        limit: next.max(came.unwrap_or(0)),
    };
    match cut {
        Some(length) => Op::windows(chain, 1, length, length),
        None => chain,
    }
}

impl Op {
    fn windows(mut chain: Chain, groups: u64, length: u64, step: u64) -> Chain {
        chain.limit += length;
        let stream = std::mem::replace(&mut chain.stream, no_records());
        let model = move |model: &Model| windows(model, groups, length, step);
        if groups == 1 {
            let windows = stream.window(length).every(step).records(999);
            return chain.step(windows.map(|w| w.end), model);
        }
        let stream = stream.group_by(move |key| key % groups, 9);
        let windows = stream.window(length).every(step).records(999);
        chain.step(windows.map(|(_, w)| w.end), model)
    }

    fn apply(&self, mut chain: Chain, runtime: &TestRuntime) -> Chain {
        let stream = std::mem::replace(&mut chain.stream, no_records());
        match *self {
            Op::Buffer(size) => chain.step(stream.buffer_on(size, runtime.clone()), Model::clone),
            Op::LeaveOut(rest) => {
                chain.stream = stream;
                chain.filter(move |key| key % 4 != rest)
            }
            Op::KeepBelow(limit) => {
                chain.stream = stream;
                chain.filter(move |key| *key < limit)
            }
            Op::FailAt(time) => {
                let check = move |key| if key < time { Ok(key) } else { Err("too late") };
                chain.step(stream.try_map(check), move |model| fail_at(model, time))
            }
            Op::MapAsync(count) => {
                chain.steps(stream.map_async(slowly, count), some_signals_waited)
            }
            Op::FailAtAsync(count, time) => {
                let check = move |key| if key < time { Ok(key) } else { Err("too late") };
                let stream = stream.try_map_async(move |key| slowly(key).map(check), count);
                chain.steps(stream, move |model| {
                    some_signals_waited(&fail_at(model, time))
                })
            }
            Op::Take(count) => chain.step(stream.take(count), move |model| {
                let end = model.after_records(count);
                end.map_or_else(|| model.clone(), |end| model.cut(end))
            }),
            Op::TakeWhile(limit) => {
                let stream = stream.take_while(move |key| *key < limit);
                chain.step(stream, move |model| stop_at(model, |key| key >= limit))
            }
            Op::TakeUntil(other) => {
                let (stream, until, seen) = other.attach(stream, &chain);
                chain.race(stream.take_until(until).boxed(), move |model| {
                    let Some(seen) = seen.get() else {
                        return vec![model.clone()];
                    };
                    let places = places(model, *seen).into_iter();
                    let stopped = places.map(|place| {
                        let cut = model.cut(place);
                        match other.says {
                            Says::Value => cut,
                            Says::Nothing => model.clone(),
                            Says::Failure => failed(cut),
                        }
                    });
                    stopped.collect()
                })
            }
            Op::WithLatest(other) => {
                let (stream, latest, seen) = other.attach(stream, &chain);
                let stream = stream.with_latest_from(latest).map(|(key, ())| key);
                chain.race(stream.boxed(), move |model| {
                    // Until then, only the signals go on.
                    let signals = |mut before: Model| {
                        before.items.retain(|item| item.kind == Kind::Signal);
                        before
                    };
                    let Some(seen) = seen.get() else {
                        return vec![signals(model.clone())];
                    };
                    let places = places(model, *seen).into_iter();
                    let results = places.map(|place| {
                        let before = signals(model.cut(place));
                        match other.says {
                            Says::Value => {
                                let items = [&before.items, &model.items[place..]].concat();
                                Model { items, ..*model }
                            }
                            Says::Nothing => before,
                            Says::Failure => failed(before),
                        }
                    });
                    results.collect()
                })
            }
            Op::JoinAsOf(value) => {
                let other = stream::iter(value).keyed(|key| *key);
                let stream = stream.join_as_of(other).map(|(key, _)| key);
                chain.step(stream, move |model| match value {
                    // Without any value, no pair is possible.
                    None => stop_at(model, |_| true),
                    Some(value) => {
                        let mut model = model.clone();
                        let is_signal = |item: &Item| item.kind == Kind::Signal;
                        model.items.retain(|x| is_signal(x) || x.key >= value);
                        model
                    }
                })
            }
            Op::Chunks(size) => {
                let stream = stream.chunks(size).map(|chunk| chunk[chunk.len() - 1]);
                chain.step(stream, move |model| chunks(model, size))
            }
            Op::ChunksInGraph(size) => {
                let last = |chunk: Vec<u64>| chunk[chunk.len() - 1];
                let stream = stream.graph(move |x| x.chunks(size).map(last));
                chain.step(stream, move |model| chunks(model, size))
            }
            Op::ChunksAndWindowsInGraph(size, length) => {
                chain.limit += length;
                let last = |chunk: Vec<u64>| chunk[chunk.len() - 1];
                let stream = stream.graph(move |x| {
                    let windows = x.chunks(size).map(last).window(length).records(999);
                    windows.map(|w| w.end)
                });
                chain.step(stream, move |model| chunks_and_windows(model, size, length))
            }
            Op::Windows {
                groups,
                length,
                step,
            } => {
                chain.stream = stream;
                Self::windows(chain, groups, length, step)
            }
            Op::Sessions { groups, gap } => {
                chain.limit += gap;
                let stream = stream.group_by(move |key| key % groups, 9);
                let stream = stream.session(gap).records(999).map(|(_, w)| w.end);
                chain.step(stream, move |model| sessions(model, groups, gap))
            }
            Op::Concat {
                ref second,
                cut,
                is_kept,
            } => {
                // The second stream has to go on where the first one stops.
                let mut start = chain.limit + 1;
                if chain.is_sure {
                    let items = &(chain.models)()[0].items;
                    let next = |item: &Item| item.key + u64::from(item.kind == Kind::Signal);
                    start = items.iter().map(next).max().unwrap_or(0);
                }
                let second = input(start, second, cut);
                chain.limit = chain.limit.max(second.limit);
                let after = (second.models)().remove(0);
                let stream = stream.concat(second.stream);
                let chain = chain.step(stream, move |model| concat(model, &after));
                chain.filter(move |key| is_kept || *key < start)
            }
            Op::Merge {
                input: ref all,
                cut,
                is_left,
            } => {
                let other = input(0, all, cut);
                chain.limit = chain.limit.max(other.limit);
                let second = (other.models)().remove(0);
                if is_left {
                    let stream = other.stream.merge(stream);
                    chain.step(stream, move |model| merge(&second, model))
                } else {
                    let stream = stream.merge(other.stream);
                    chain.step(stream, move |model| merge(model, &second))
                }
            }
        }
    }
}

fn no_records() -> Stream {
    stream::empty().keyed(|key| *key).boxed()
}

/// An error of another stream has no key in this one.
fn failed(model: Model) -> Model {
    let end = End::Failed(None, model.end.time());
    Model { end, ..model }
}

/// Gives the key back, but later calls can be faster.
fn slowly(key: u64) -> impl Future<Output = u64> + Send {
    let mut pending = key * 7 % 5;
    std::future::poll_fn(move |cx| {
        if pending == 0 {
            return Poll::Ready(key);
        }
        pending -= 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
}

/// Of the signals between two records, some of the first ones can wait for the call before them. Then
/// only the latest of these goes on. How many wait depends on the speed. This can be seen only when a
/// later step fails with a window that this signal ends: what an earlier signal would have ended before
/// is missing then.
fn some_signals_waited(model: &Model) -> Vec<Model> {
    let is_signal = |item: &&Item| item.kind == Kind::Signal;
    let mut all: Vec<Vec<Item>> = vec![vec![]];
    let mut rest = &model.items[..];
    let mut had_record = false;
    while !rest.is_empty() {
        let (signals, after) = rest.split_at(rest.iter().take_while(is_signal).count());
        let choices = if had_record { signals.len().max(1) } else { 1 };
        all = (1..=choices)
            .flat_map(|waited| {
                let (waited, others) = signals.split_at(waited.min(signals.len()));
                let latest = waited.iter().max_by_key(|item| item.key);
                let next = latest.into_iter().chain(others).chain(after.first());
                let next: Vec<_> = next.copied().collect();
                all.iter().map(move |items| [&items[..], &next].concat())
            })
            .collect();
        had_record = true;
        rest = after.get(1..).unwrap_or_default();
    }
    let models = all.into_iter().map(|items| Model { items, ..*model });
    models.collect()
}

/// The first record from this time on is an error.
fn fail_at(model: &Model, time: u64) -> Model {
    let Some(failed) = model.first_record(|key| key >= time) else {
        return model.clone();
    };
    let Item { key, time, .. } = model.items[failed];
    let mut model = model.cut(failed);
    model.end = End::Failed(Some(key), Some(time));
    model
}

/// Reads the first record like this one, and ends the stream before it.
fn stop_at(model: &Model, is_it: impl Fn(u64) -> bool) -> Model {
    let Some(stop) = model.first_record(is_it) else {
        return model.clone();
    };
    let end = model.cut(stop + 1).end;
    Model {
        end,
        ..model.cut(stop)
    }
}

fn chunks(model: &Model, size: usize) -> Model {
    let mut items = vec![];
    // The number of records in the chunk, the last one of them, and a signal that came after it.
    let (mut count, mut last, mut held) = (0, 0, None);
    for item in &model.items {
        match item.kind {
            Kind::Record => {
                items.extend(held.take().map(signal));
                (count, last) = (count + 1, item.key);
                if count == size {
                    items.push(*item);
                    count = 0;
                }
            }
            Kind::Signal if count == 0 => items.push(*item),
            Kind::Signal => held = held.max(Some(item.key)),
        }
    }
    if let End::Of(Some(end)) = model.end {
        // One that is still filling comes only at the end.
        items.extend((count > 0).then(|| record(last, end)));
        items.extend(held.map(signal));
    }
    Model { items, ..*model }
}

/// Both steps in one graph. The windows there see the time of every record at once, also of one that
/// stays in a chunk.
fn chunks_and_windows(model: &Model, size: usize, length: u64) -> Model {
    let mut items = vec![];
    // The ends of the open windows.
    let mut open = BTreeSet::new();
    let end_of = |key| key - key % length + length;
    let close = |open: &mut BTreeSet<u64>, items: &mut Vec<Item>, up_to, time| {
        while let Some(end) = open.first().copied().filter(|end| *end <= up_to) {
            open.remove(&end);
            items.push(record(end, time));
        }
    };
    // The number of records in the chunk, the last one of them, and the latest signal since then.
    let (mut count, mut last, mut held) = (0, 0, None);
    for item in &model.items {
        let is_record = item.kind == Kind::Record;
        if !is_record {
            held = held.max(Some(item.key));
        }
        if let Some(key) = held.take_if(|_| is_record || count == 0) {
            close(&mut open, &mut items, key, item.time);
            items.push(signal(key));
        }
        if is_record {
            close(&mut open, &mut items, item.key, item.time);
            (count, last) = (count + 1, item.key);
            if count == size {
                open.insert(end_of(last));
                count = 0;
            }
        }
    }
    if let End::Of(Some(end)) = model.end {
        // The last chunk goes on first, and it gives no result itself.
        open.extend((count > 0).then(|| end_of(last)));
        if let Some(key) = held {
            close(&mut open, &mut items, key, end);
            items.push(signal(key));
        }
        close(&mut open, &mut items, u64::MAX, end);
    }
    Model { items, ..*model }
}

/// The end of a window, its group and its start.
type Open = BTreeMap<(u64, u64, u64), ()>;

/// `add` puts a record into the windows of its group.
fn close_windows(model: &Model, add: impl Fn(&mut Open, u64)) -> Model {
    let mut open = Open::new();
    let mut items = vec![];
    let close = |open: &mut Open, items: &mut Vec<Item>, up_to: u64, time: u64| {
        while let Some(first) = open.first_entry().filter(|first| first.key().0 <= up_to) {
            items.push(record(first.remove_entry().0.0, time));
        }
    };
    for item in &model.items {
        close(&mut open, &mut items, item.key, item.time);
        match item.kind {
            Kind::Record => add(&mut open, item.key),
            Kind::Signal => items.push(*item),
        }
    }
    if let End::Of(Some(end)) = model.end {
        close(&mut open, &mut items, u64::MAX, end);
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

fn concat(first: &Model, second: &Model) -> Model {
    if let End::Failed(..) = first.end {
        return first.clone();
    }
    let given = first.given();
    let last = |kind| {
        let items = first.items.iter().filter(|item| item.kind == kind);
        items.map(|item| item.key).max()
    };
    let (record, complete) = (last(Kind::Record), last(Kind::Signal));
    // A signal that says nothing new is left out.
    let is_new = |item: &&Item| {
        item.kind == Kind::Record || Some(item.key) > complete && Some(item.key) >= record
    };
    let second_items = second.items.iter().filter(is_new).map(|item| Item {
        time: Some(item.time).max(given).unwrap(),
        ..*item
    });
    let time = match second.end.time() {
        None => first.end.time(),
        time => time.max(given),
    };
    let end = match second.end {
        End::Of(_) => End::Of(time),
        End::Failed(key, _) => End::Failed(key, time),
    };
    let items = first.items.iter().copied().chain(second_items).collect();
    Model { items, end }
}

/// The place in the order, and the item or the error there.
type Placed = (Option<(u64, Kind)>, Result<Item, End>);

/// One input of a merge, with the place of each item in time. An error has a place too, and `None`
/// goes before everything.
struct Side {
    items: Vec<Placed>,
    end: Option<u64>,
}

impl Side {
    fn new(model: &Model) -> Self {
        let mut items: Vec<(_, Result<Item, End>)> = vec![];
        let mut last = None;
        for item in &model.items {
            let place = Some((item.key, item.kind));
            // An old signal says nothing new.
            if item.kind == Kind::Record || place > last {
                items.push((place, Ok(*item)));
                last = place;
            }
        }
        if let End::Failed(key, _) = model.end {
            // Without a record that failed, it comes directly after the last item.
            let place = key.map(|key| (key, Kind::Record));
            items.push((place.max(last), Err(model.end)));
        }
        items.reverse();
        let end = model.end.time();
        Self { items, end }
    }

    /// An input counts with its next item, or with its end.
    fn time(&self) -> Option<u64> {
        match self.items.last() {
            Some((_, Ok(item))) => Some(item.time),
            Some((_, Err(end))) => end.time(),
            None => self.end,
        }
    }

    fn drop_old_signals(&mut self, complete: Option<u64>) {
        let is_old = |item: &Item| item.kind == Kind::Signal && Some(item.key) <= complete;
        while let Some((_, Ok(_))) = self
            .items
            .last()
            .filter(|(_, x)| x.is_ok_and(|x| is_old(&x)))
        {
            self.items.pop();
        }
    }
}

fn merge(left: &Model, right: &Model) -> Model {
    let (mut left, mut right) = (Side::new(left), Side::new(right));
    let mut items = vec![];
    let mut complete = None;
    loop {
        left.drop_old_signals(complete);
        right.drop_old_signals(complete);
        let time = left.time().max(right.time());
        let is_left = match (left.items.last(), right.items.last()) {
            (None, None) => {
                let end = End::Of(time);
                return Model { items, end };
            }
            (Some((l, _)), Some((r, _))) => l <= r,
            (l, _) => l.is_some(),
        };
        let side = if is_left { &mut left } else { &mut right };
        match side.items.pop().unwrap().1 {
            Ok(item) => {
                if item.kind == Kind::Signal {
                    complete = Some(item.key);
                }
                let time = time.unwrap().min(item.key);
                items.push(Item { time, ..item });
            }
            Err(end) => {
                let End::Failed(key, _) = end else {
                    unreachable!()
                };
                let end = End::Failed(key, time);
                return Model { items, end };
            }
        }
    }
}

/// The windows of this length, also those without records, as `(end, count, is_complete)`, and the
/// end.
type Windows = (Vec<(u64, u32, bool)>, Ending);

/// An error has the key of the record that failed, if there is one. Two errors without a key are not
/// told apart.
type Ending = Result<(), Option<String>>;

fn expected(model: &Model, length: u64) -> Windows {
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
    for Item { key, kind, time } in &model.items {
        close(&mut open, *key, *time);
        if *kind == Kind::Record {
            open.get_or_insert((key - key % length + length, 0)).1 += 1;
        }
    }
    let end = match model.end {
        End::Of(end) => end,
        End::Failed(key, _) => return (all, Err(key.map(|key| key.to_string()))),
    };
    if let Some(time) = end {
        close(&mut open, time, time);
    }
    let open = open.filter(|(_, count)| *count > 0);
    all.extend(open.map(|(end, count)| (end, count, false)));
    (all, Ok(()))
}

fn collect<T>(
    runtime: &TestRuntime,
    mut stream: Pipeline<impl Source<Record = T>>,
) -> (Vec<T>, Ending) {
    let mut all = vec![];
    let end = runtime.run(async {
        while let Some(record) = stream.try_next().await? {
            all.push(record);
        }
        Ok(())
    });
    let key = |error: potok::Error| error.key().map(str::to_owned);
    (all, end.map_err(key))
}

fn inputs() -> impl Strategy<Value = Input> {
    let what = prop_oneof![
        12 => (0..12_u64, any::<bool>()).prop_map(|(distance, is_kept)| {
            What::Record(distance, is_kept)
        }),
        3 => (0..12_i64).prop_map(What::Complete),
        3 => (-30..0_i64).prop_map(What::Complete),
        1 => Just(What::Failure),
    ];
    let pending = || prop_oneof![1 => Just(0), 1 => 1..4_usize];
    (prop::collection::vec((pending(), what), 0..5), pending())
}

fn cuts() -> impl Strategy<Value = Option<u64>> {
    prop::option::weighted(0.6, 5..20_u64)
}

fn others() -> impl Strategy<Value = Other> {
    let says = prop_oneof![Just(Says::Value), Just(Says::Nothing), Just(Says::Failure)];
    (0..4_usize, 0..8_usize, says).prop_map(|(left, polls, says)| Other { left, polls, says })
}

fn ops() -> impl Strategy<Value = Op> {
    let windows = (1..3_u64, 5..30_u64, 1..=10_u64);
    let windows = windows.prop_map(|(groups, length, step)| Op::Windows {
        groups,
        length,
        step: step.min(length),
    });
    let merge = (inputs(), cuts(), any::<bool>());
    let concat = (inputs(), cuts(), any::<bool>());
    let concat = concat.prop_map(|(second, cut, is_kept)| Op::Concat {
        second,
        cut,
        is_kept,
    });
    prop_oneof![
        4 => (1..5_usize).prop_map(Op::Buffer),
        1 => (0..4_u64).prop_map(Op::LeaveOut),
        3 => (0..60_u64).prop_map(Op::KeepBelow),
        1 => (0..60_u64).prop_map(Op::FailAt),
        3 => (1..5_usize).prop_map(Op::MapAsync),
        1 => (1..5_usize, 0..60_u64).prop_map(|(count, time)| Op::FailAtAsync(count, time)),
        1 => (0..8_usize).prop_map(Op::Take),
        1 => (0..60_u64).prop_map(Op::TakeWhile),
        2 => others().prop_map(Op::TakeUntil),
        2 => others().prop_map(Op::WithLatest),
        1 => prop::option::of(0..40_u64).prop_map(Op::JoinAsOf),
        1 => (1..4_usize).prop_map(Op::Chunks),
        1 => (1..4_usize).prop_map(Op::ChunksInGraph),
        2 => (1..4_usize, 5..150_u64).prop_map(|(size, length)| {
            Op::ChunksAndWindowsInGraph(size, length)
        }),
        2 => windows,
        1 => (1..3_u64, 1..20_u64).prop_map(|(groups, gap)| Op::Sessions { groups, gap }),
        4 => concat,
        3 => merge.prop_map(|(input, cut, is_left)| Op::Merge { input, cut, is_left }),
    ]
}

/// One step, or several in a row that seldom meet by chance: a window that ends by a signal from a
/// buffer, and a step that fails with it while another stream goes on. Or a graph that holds a signal
/// and cuts a window short when it ends, and another stream after it. Or async calls that have read this
/// other stream before the windows of the first one come out.
fn some_ops() -> impl Strategy<Value = Vec<Op>> {
    let ahead = prop_oneof![
        (1..5_usize).prop_map(Op::Buffer),
        (1..5_usize).prop_map(Op::MapAsync),
    ];
    let failure = (
        ahead,
        5..30_u64,
        0..15_u64,
        inputs(),
        5..20_u64,
        any::<bool>(),
    );
    let failure = failure.prop_map(|(ahead, length, time, input, cut, is_left)| {
        let (groups, step) = (1, length);
        let windows = Op::Windows {
            groups,
            length,
            step,
        };
        let merge = Op::Merge {
            input,
            cut: Some(cut),
            is_left,
        };
        vec![ahead, windows, Op::FailAt(time), merge]
    });
    let next = (1..4_usize, 5..150_u64, inputs(), cuts());
    let next = next.prop_map(|(size, length, second, cut)| {
        let graph = Op::ChunksAndWindowsInGraph(size, length);
        let is_kept = false;
        vec![
            graph,
            Op::Concat {
                second,
                cut,
                is_kept,
            },
        ]
    });
    let calls = (5..30_u64, 1..=10_u64, inputs(), any::<bool>(), 2..6_usize);
    let calls = calls.prop_map(|(length, step, second, is_kept, count)| {
        let windows = Op::Windows {
            groups: 1,
            length,
            step: step.min(length),
        };
        let concat = Op::Concat {
            second,
            cut: None,
            is_kept,
        };
        vec![windows, concat, Op::MapAsync(count)]
    });
    prop_oneof![
        8 => ops().prop_map(|op| vec![op]),
        2 => failure,
        1 => next,
        1 => calls,
    ]
}

/// The chain, merged with a record at 0, then a `filter` that leaves out what is not below the limit.
/// The windows of that show how far the input came, and have to be those of the model.
fn check(
    first: &(Input, Option<u64>),
    ops: &[Op],
    (length, limit): (u64, u64),
    seed: u64,
    read_before: usize,
) -> Result<(), TestCaseError> {
    let runtime = TestRuntime::new(seed);
    let chain = || {
        let start = input(0, &first.0, first.1);
        let chain = ops
            .iter()
            .fold(start, |chain, op| op.apply(chain, &runtime));
        let zero = Op::Merge {
            input: (vec![(0, What::Record(0, true))], 0),
            cut: None,
            is_left: false,
        };
        let chain = zero.apply(chain, &runtime);
        chain.filter(move |key| *key < limit)
    };
    let all = chain();
    let windows = all.stream.window(length).with_empty();
    let windows = windows.accumulate(0, |n, _| *n += 1);
    let windows = windows.map(|w| (w.end, w.value, w.is_complete));
    let windows = collect(&runtime, windows);
    let models = (all.models)()
        .into_iter()
        .map(|model| expected(&model, length));
    let models: Vec<_> = models.collect();
    prop_assert!(
        models.contains(&windows),
        "{windows:?} is none of {models:?}"
    );

    // The same for a group, and for windows that are attached to a stream that was read before.
    let mut all = chain();
    for _ in 0..read_before {
        let Ok(Some(_)) = runtime.run(all.stream.try_next()) else {
            return Ok(());
        };
    }
    let windows = all.stream.group_by(|_| (), 1).window(length).with_empty();
    let windows = windows.accumulate(0, |n, _| *n += 1);
    let windows = windows.map(|((), w)| (w.end, w.value, w.is_complete));
    let windows = collect(&runtime, windows);
    let models = (all.models)().into_iter().filter_map(|mut model| {
        model.items.drain(..model.after_records(read_before)?);
        Some(expected(&model, length))
    });
    let models: Vec<_> = models.collect();
    prop_assert!(
        models.contains(&windows),
        "{windows:?} is none of {models:?}"
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4000))]

    #[test]
    fn every_chain_knows_how_far_its_input_came(
        first in (inputs(), cuts()),
        ops in prop::collection::vec(some_ops(), 0..6),
        // Windows of one second without records show every time that the input came to.
        length in prop_oneof![2 => Just(1), 1 => 3..15_u64],
        limit in prop_oneof![1 => Just(1), 1 => 0..60_u64],
        seed in any::<u64>(),
        read_before in 0..3_usize,
    ) {
        check(&first, &ops.concat(), (length, limit), seed, read_before)?;
    }
}
