//! Groups of a fixed number of records.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::Step;
use crate::event::{Event, EventResult, Key};
use crate::pipeline::Fused;
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// Puts every `size` records into a list. The last one can be shorter.
pub(crate) struct Chunks<S, K, T> {
    source: Fused<S>,
    size: usize,
    chunk: Vec<T>,
    /// The key of the last record in `chunk`.
    key: Option<K>,
    /// The latest signal that came while `chunk` was filling. It goes on with the next record, which is
    /// later, so the chunk will be later too. At the end of the input it goes on after the chunk, and
    /// after an error not at all.
    signal: Option<K>,
    ended: bool,
    turn: Turn,
    step: Step,
}

impl<S, K, T> Chunks<S, K, T> {
    pub(crate) fn new(source: Fused<S>, size: usize, step: Step) -> Self {
        Self {
            source,
            size,
            chunk: Vec::new(),
            key: None,
            signal: None,
            ended: false,
            turn: Turn::default(),
            step,
        }
    }
}

/// Keeps the later one of two signals.
pub(crate) fn keep_later<K: Key>(signal: &mut Option<K>, key: K) {
    if signal.as_ref().is_none_or(|signal| key.is_later(signal)) {
        *signal = Some(key);
    }
}

/// Puts a record into the last `size` ones and gives a copy of them, once there are so many.
#[inline]
pub(crate) fn push_last<T: Clone>(last: &mut Vec<T>, size: usize, value: T) -> Option<Vec<T>> {
    if last.len() == size {
        last.remove(0);
    }
    last.push(value);
    (last.len() == size).then(|| last.clone())
}

impl<S: Unpin, K, T> Unpin for Chunks<S, K, T> {}

impl<S, K, T> Stream for Chunks<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Key,
{
    type Item = EventResult<K, Vec<T>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let signal = |key| Poll::Ready(Some(Ok(Event::CompleteTo(key))));
        loop {
            if this.ended || this.chunk.len() == this.size {
                if let Some(key) = this.key.take() {
                    let chunk = std::mem::take(&mut this.chunk);
                    return Poll::Ready(Some(Ok(Event::Record(key, chunk))));
                }
                // The input has ended, and the last chunk has gone on.
                return this.signal.take().map_or(Poll::Ready(None), signal);
            }
            match ready!(this.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => {
                    this.chunk.push(value);
                    this.key = Some(key);
                    if let Some(time) = this.signal.take() {
                        return signal(time);
                    }
                }
                Some(Ok(Event::CompleteTo(key))) if this.chunk.is_empty() => return signal(key),
                Some(Ok(Event::CompleteTo(key))) => keep_later(&mut this.signal, key),
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => this.ended = true,
            }
            if this.chunk.len() < this.size {
                ready!(this.turn.poll_go_on(cx));
            }
        }
    }
}

impl<S, K, T> Source for Chunks<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Key,
{
    type Key = K;
    type Record = Vec<T>;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}
