//! Sorting an input that is slightly out of order.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult};
use crate::pipeline::{Fused, Pipeline};
use crate::time::Time;
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// The stream of [`Pipeline::sort_by_time`].
pub struct Sorted<S, K: Time, T, L = fn(T)> {
    source: Fused<S>,
    held: Held<K, T>,
    /// The last record that was read, until the held ones before it have gone on.
    next: Option<(K, T)>,
    /// How the input ended. The held records go on first.
    end: Option<Option<Error>>,
    /// Receives the records that are too late. Without it they are an error.
    on_late: Option<L>,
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
}

impl<K: Time, T> Held<K, T> {
    /// Whether the latest key is later than this one by more than the distance. A time that does
    /// not fit in the type is later than every key.
    fn is_late(&self, key: &K) -> bool {
        let limit = key.later(self.distance);
        limit.is_some_and(|limit| Some(&limit) < self.latest.as_ref())
    }

    /// Whether no earlier record can come any more: a key later by the distance has arrived.
    fn is_due(&self, key: &K) -> bool {
        let limit = key.later(self.distance);
        limit.is_some_and(|limit| Some(&limit) <= self.latest.as_ref())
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
            },
            next: None,
            end: None,
            on_late: None,
            turn: Turn::default(),
            step,
        }
    }
}

impl<S, K, T> Pipeline<Sorted<S, K, T>>
where
    S: Source<Key = K, Record = T>,
    K: Time,
{
    /// Gives the records that are too late to a function, and the stream goes on.
    ///
    /// It has to come directly after [`sort_by_time`](Pipeline::sort_by_time).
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
            if let Some((key, value)) = this.next.take() {
                if held.is_due(&key) {
                    return record((key, value));
                }
                if held.records.len() == held.capacity {
                    let error = Error::new(ErrorKind::CapacityReached, this.step);
                    this.end = Some(Some(error.at_key(&key)));
                    continue;
                }
                held.push(key, value);
                ready!(this.turn.poll_go_on(cx));
            }
            match ready!(this.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) if held.is_late(&key) => {
                    if let Some(on_late) = &mut this.on_late {
                        on_late(value);
                        ready!(this.turn.poll_go_on(cx));
                    } else {
                        let latest = held.latest.as_ref().and_then(|latest| latest.describe());
                        let error = Error::out_of_order(ErrorKind::TooLate, this.step, latest);
                        this.end = Some(Some(error.at_key(&key)));
                    }
                }
                Some(Ok(Event::Record(key, value))) => {
                    if held.latest.as_ref() < Some(&key) {
                        held.latest = Some(key.clone());
                    }
                    this.next = Some((key, value));
                }
                // The step that names the key lets no signal through.
                Some(Ok(Event::CompleteTo(_))) => {}
                Some(Err(error)) => this.end = Some(Some(error)),
                None => this.end = Some(None),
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
}
