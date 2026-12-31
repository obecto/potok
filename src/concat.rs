//! One stream after another.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::chunks::keep_later;
use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::{Fused, Pipeline};
use crate::turn::Turn;
use crate::watch::{Source, Steps, at_most};

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
    K: Key,
{
    /// All records of this stream, then those of the other one, which is not read before that.
    ///
    /// The keys and the signals stay. The other stream must go on where this one stopped. If its
    /// first record has a key below the last one of this stream, or at or below its last
    /// [`CompleteTo`](Event::CompleteTo), the stream ends with an error. A `CompleteTo` of the other
    /// stream that says nothing new is left out: one at or before that last signal, or before that
    /// last record.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let yesterday = futures::stream::iter([(1, 19), (2, 26)]).keyed(|r| r.0);
    /// let today = futures::stream::iter([(3, 22)]).keyed(|r| r.0);
    /// let celsius = yesterday.concat(today).map(|r| r.1);
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [19, 26, 22]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn concat<R>(self, other: Pipeline<R>) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        R: Source<Key = K, Record = T>,
    {
        Pipeline::new(Concat {
            first: self.into_fused(),
            second: other.into_fused(),
            is_first: true,
            second_has_come: false,
            last: None,
            complete: None,
            turn: Turn::default(),
            step: Step::here("concat"),
        })
    }
}

struct Concat<S, R, K> {
    first: Fused<S>,
    second: Fused<R>,
    /// Whether the first stream is still read.
    is_first: bool,
    /// Whether the second stream has given something or has ended. Until then, the last item is one
    /// of the first stream.
    second_has_come: bool,
    /// The key of the last record of the first stream.
    last: Option<K>,
    /// The latest signal of the first stream.
    complete: Option<K>,
    turn: Turn,
    step: Step,
}

impl<S, R, K: Key> Concat<S, R, K> {
    /// The time of the first stream after which this key comes too late, and why.
    fn passed(&self, key: &K) -> Option<(ErrorKind, &K)> {
        match (&self.complete, &self.last) {
            (Some(complete), _) if !key.is_later(complete) => {
                Some((ErrorKind::AlreadyComplete, complete))
            }
            (_, Some(last)) if last.is_later(key) => Some((ErrorKind::BackInTime, last)),
            _ => None,
        }
    }
}

impl<S: Unpin, R: Unpin, K> Unpin for Concat<S, R, K> {}

impl<S, R, K, T> Stream for Concat<S, R, K>
where
    S: Source<Key = K, Record = T>,
    R: Source<Key = K, Record = T>,
    K: Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.is_first {
            let item = ready!(this.first.poll_next_unpin(cx));
            match &item {
                Some(Ok(Event::Record(key, _))) => this.last = Some(key.clone()),
                Some(Ok(Event::CompleteTo(key))) => keep_later(&mut this.complete, key.clone()),
                Some(Err(_)) => {}
                None => this.is_first = false,
            }
            if item.is_some() {
                return Poll::Ready(item);
            }
        }
        loop {
            let item = ready!(this.second.poll_next_unpin(cx));
            match &item {
                Some(Ok(Event::Record(key, _))) => {
                    if let Some((kind, limit)) = this.passed(key) {
                        let error = Error::out_of_order(kind, this.step, limit.describe());
                        return Poll::Ready(Some(Err(error.at_key(key))));
                    }
                }
                Some(Ok(Event::CompleteTo(key))) if this.passed(key).is_some() => {
                    ready!(this.turn.poll_go_on(cx));
                    continue;
                }
                _ => {}
            }
            this.second_has_come = true;
            return Poll::Ready(item);
        }
    }
}

impl<S, R, K, T> Source for Concat<S, R, K>
where
    S: Source<Key = K, Record = T>,
    R: Source<Key = K, Record = T>,
    K: Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.first.list(steps);
        self.second.list(steps);
        steps.add(self.step);
    }

    /// The second stream decides from its first item on, unless it had nothing at all.
    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        let second = self
            .second
            .last_time(limit)
            .filter(|_| self.second_has_come);
        if second.is_none() {
            return self.first.last_time(limit);
        }
        // What the first stream has given still counts, because the time never goes back. Its last
        // key can be the end of a window that was cut short, and then its input did not come so far.
        let given = later(self.last.as_ref(), self.complete.as_ref());
        let given = given.and_then(|given| self.first.last_time(Some(given)));
        later(second, given.map(|given| at_most(given, limit)))
    }
}

fn later<'a, K: Key>(one: Option<&'a K>, other: Option<&'a K>) -> Option<&'a K> {
    match (one, other) {
        (Some(one), Some(other)) if other.is_later(one) => Some(other),
        (one, other) => one.or(other),
    }
}
