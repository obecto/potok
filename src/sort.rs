//! Sorting an input that is slightly out of order.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key};
use crate::last_time::{LastTime, Note};
use crate::pipeline::{Fused, Pipeline, Records};
use crate::time::Time;
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// The stream of [`Pipeline::sort_by_time`] and [`Pipeline::sort_events`].
pub struct Sorted<S, K: Time, T, L = fn(T)> {
    source: Fused<S>,
    held: Held<K, T>,
    /// The last item that was read, until the held records before it have gone on.
    next: Option<Event<K, T>>,
    /// How the input ended. The held records go on first.
    end: Option<Option<Error>>,
    /// Receives the records that are too late. Without it they are an error.
    on_late: Option<L>,
    /// The latest time of the input, when it has ended.
    last_time: Note<K>,
    turn: Turn,
    step: Step,
}

/// The records that wait, because an earlier one may still come.
struct Held<K: Time, T> {
    distance: K::Distance,
    capacity: usize,
    /// By key, and for equal keys in the order in which they came.
    records: BTreeMap<(K, u64), T>,
    /// The number for the next record.
    number: u64,
    /// The latest key so far.
    latest: Option<K>,
    /// The latest `CompleteTo` so far.
    complete: Option<K>,
}

impl<K: Time, T> Held<K, T> {
    /// What is wrong with a record that comes now, and the key that it should have come before.
    fn too_late(&self, key: &K) -> Option<(ErrorKind, Option<&K>)> {
        if self.is_complete(key) {
            return Some((ErrorKind::AlreadyComplete, self.complete.as_ref()));
        }
        // A time that does not fit in the type is later than every key.
        let limit = key.later(&self.distance)?;
        let latest = self.latest.as_ref();
        (Some(&limit) < latest).then_some((ErrorKind::TooLate, latest))
    }

    /// Whether no earlier record can come any more: a signal says so, or a key later by the
    /// distance has arrived.
    fn is_due(&self, key: &K) -> bool {
        let limit = || key.later(&self.distance);
        self.is_complete(key) || limit().is_some_and(|limit| Some(&limit) <= self.latest.as_ref())
    }

    fn is_complete(&self, key: &K) -> bool {
        Some(key) <= self.complete.as_ref()
    }

    /// The first record, if it is due.
    fn pop_due(&mut self) -> Option<(K, T)> {
        let ((key, _), _) = self.records.first_key_value()?;
        if self.is_due(key) { self.pop() } else { None }
    }

    fn pop(&mut self) -> Option<(K, T)> {
        let ((key, _), value) = self.records.pop_first()?;
        Some((key, value))
    }

    fn push(&mut self, key: K, value: T) {
        self.records.insert((key, self.number), value);
        self.number += 1;
    }
}

impl<S, K: Time, T> Sorted<S, K, T> {
    pub(crate) fn new(
        source: Fused<S>,
        distance: K::Distance,
        capacity: usize,
        step: Step,
    ) -> Self {
        Self {
            source,
            held: Held {
                distance,
                capacity,
                records: BTreeMap::new(),
                number: 0,
                latest: None,
                complete: None,
            },
            next: None,
            end: None,
            on_late: None,
            last_time: Note::default(),
            turn: Turn::default(),
            step,
        }
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Source<Record = Event<K, T>>,
    K: Time,
{
    /// Sorts an input that is slightly out of order and knows when a time is complete.
    ///
    /// Its records are [`Event`]s, whose keys may be out of order. It does the same as
    /// [`sort_by_time`](Self::sort_by_time), which describes the rules and the errors. In addition, a
    /// `CompleteTo` among the events sends on all records that are held up to its time, and then
    /// goes on itself. So an input that is quiet for a while holds back nothing up to that time.
    ///
    /// A record that comes after a `CompleteTo` for its time is late too, even if it is within the
    /// distance. Without [`on_late`](Self::on_late) it is an error of the kind
    /// [`AlreadyComplete`](ErrorKind::AlreadyComplete).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// use Event::{CompleteTo, Record};
    ///
    /// let door = [Record(3_u32, "close"), Record(1, "open"), CompleteTo(60), Record(75, "open")];
    /// let door = futures::stream::iter(door).pipeline();
    /// let mut events = door.sort_events(5, 100).into_events();
    ///
    /// assert_eq!(events.try_next().await?, Some(Record(1, "open")));
    /// assert_eq!(events.try_next().await?, Some(Record(3, "close")));
    /// assert_eq!(events.try_next().await?, Some(CompleteTo(60)));
    /// assert_eq!(events.try_next().await?, Some(Record(75, "open")));
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn sort_events(
        self,
        distance: K::Distance,
        capacity: usize,
    ) -> Pipeline<Sorted<impl Source<Key = K, Record = T>, K, T>> {
        assert!(capacity > 0, "sorting needs room for at least one record");
        let step = Step::here("sort_events");
        let source = Fused::new(Unpacked(Records(self)));
        Pipeline::new(Sorted::new(source, distance, capacity, step))
    }
}

/// Takes the events out of the records of a pipeline.
struct Unpacked<S>(Records<S>);

impl<S, K, T> Stream for Unpacked<S>
where
    S: Source<Record = Event<K, T>>,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = ready!(self.0.poll_next_unpin(cx));
        // The key of the error is not one of this stream.
        Poll::Ready(item.map(|item| item.map_err(Error::without_place)))
    }
}

impl<S, K, T> Source for Unpacked<S>
where
    S: Source<Record = Event<K, T>>,
    K: Time,
{
    type Key = K;
    type Record = T;

    /// The step that sorts is the one that is called `sort_events`.
    fn list(&self, steps: &mut Steps) {
        self.0.0.list(steps);
    }
}

impl<S, K, T> Pipeline<Sorted<S, K, T>>
where
    S: Source<Key = K, Record = T>,
    K: Time,
{
    /// Gives the records that are too late to a function, and the stream goes on.
    ///
    /// It has to come directly after [`sort_by_time`](Pipeline::sort_by_time) or
    /// [`sort_events`](Pipeline::sort_events).
    ///
    /// This includes records that come after a `CompleteTo` for their time. Such an input has broken
    /// its own promise, so count or log these records if that matters to you.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let times = futures::stream::iter([1, 9, 2, 10]).pipeline();
    /// let mut late = Vec::new();
    /// let sorted = times.sort_by_time(|time| *time, 5, 100).on_late(|time| late.push(time));
    /// assert_eq!(sorted.try_collect::<Vec<i32>>().await?, [1, 9, 10]);
    /// assert_eq!(late, [2]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn on_late(self, f: impl FnMut(T)) -> Pipeline<impl Source<Key = K, Record = T>> {
        self.replace(|sorted| Sorted {
            source: sorted.source,
            held: sorted.held,
            next: sorted.next,
            end: sorted.end,
            on_late: Some(f),
            last_time: sorted.last_time,
            turn: sorted.turn,
            step: sorted.step,
        })
    }
}

impl<S: Unpin, K: Time, T, L> Unpin for Sorted<S, K, T, L> {}

impl<S, K, T, L> Stream for Sorted<S, K, T, L>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    L: FnMut(T),
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let held = &mut this.held;
        let record = |(key, value)| Poll::Ready(Some(Ok(Event::Record(key, value))));
        loop {
            if let Some(end) = &mut this.end {
                return match held.pop() {
                    Some(first) => record(first),
                    None => Poll::Ready(end.take().map(Err)),
                };
            }
            if let Some(first) = held.pop_due() {
                return record(first);
            }
            if let Some(next) = this.next.take() {
                let (key, value) = match next {
                    Event::Record(key, value) if !held.is_due(&key) => (key, value),
                    next => return Poll::Ready(Some(Ok(next))),
                };
                if held.records.len() == held.capacity {
                    let error = Error::new(ErrorKind::CapacityReached, this.step);
                    this.end = Some(Some(error.at_key(&key)));
                    continue;
                }
                held.push(key, value);
                ready!(this.turn.poll_go_on(cx));
            }
            match ready!(this.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => {
                    if let Some((kind, limit)) = held.too_late(&key) {
                        if let Some(on_late) = &mut this.on_late {
                            on_late(value);
                            ready!(this.turn.poll_go_on(cx));
                        } else {
                            let limit = limit.and_then(Key::describe);
                            let error = Error::out_of_order(kind, this.step, limit);
                            this.end = Some(Some(error.at_key(&key)));
                        }
                        continue;
                    }
                    if held.latest.as_ref() < Some(&key) {
                        held.latest = Some(key.clone());
                    }
                    this.next = Some(Event::Record(key, value));
                }
                Some(Ok(Event::CompleteTo(key))) => {
                    if held.complete.as_ref() < Some(&key) {
                        held.complete = Some(key.clone());
                    }
                    this.next = Some(Event::CompleteTo(key));
                }
                Some(Err(error)) => this.end = Some(Some(error)),
                None => {
                    let last = held.latest.take().max(held.complete.take());
                    let _ = this.last_time.set(last);
                    this.end = Some(None);
                }
            }
        }
    }
}

impl<S, K, T, L> Source for Sorted<S, K, T, L>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    L: FnMut(T),
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time(&self) -> LastTime<K> {
        LastTime::noted(&self.last_time)
    }
}
