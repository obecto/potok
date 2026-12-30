use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::Error;
use crate::event::{Event, EventResult, Key};
use crate::pipeline::Fused;

pub(crate) struct Merge<L, R, K, T> {
    left: Side<L, K, T>,
    right: Side<R, K, T>,
    /// The last `CompleteTo` that was sent on.
    complete: Option<K>,
}

/// One input, with what is known about the records that it can still send.
struct Side<S, K, T> {
    source: Fused<S>,
    /// The next record, or the error at which the input ended.
    head: Option<Result<(K, T), Error>>,
    /// The key of the last record that was read, also if it is still in `head`.
    last: Option<K>,
    /// The last `CompleteTo`.
    complete: Option<K>,
    ended: bool,
}

impl<S, K, T> Side<S, K, T>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
    fn new(source: Fused<S>) -> Self {
        Self {
            source,
            head: None,
            last: None,
            complete: None,
            ended: false,
        }
    }

    /// Reads until there is a record, an error or the end, or until the input has nothing ready.
    fn fill(&mut self, cx: &mut Context<'_>) {
        while self.head.is_none() && !self.ended {
            match self.source.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(Event::Record(key, value)))) => {
                    self.last = Some(key.clone());
                    self.head = Some(Ok((key, value)));
                }
                Poll::Ready(Some(Ok(Event::CompleteTo(key)))) => {
                    self.complete = self.complete.take().max(Some(key));
                }
                Poll::Ready(Some(Err(error))) => self.head = Some(Err(error)),
                Poll::Ready(None) => self.ended = true,
                Poll::Pending => return,
            }
        }
    }

    /// No record below `key` can still come out of this input. The record in `head` counts as one
    /// that can.
    fn none_before(&self, key: &K) -> bool {
        self.finished()
            || self.last.as_ref().is_some_and(|last| last >= key)
            || self
                .complete
                .as_ref()
                .is_some_and(|complete| complete >= key)
    }

    /// The same for `key` itself and everything below it.
    fn none_up_to(&self, key: &K) -> bool {
        self.finished()
            || self.last.as_ref().is_some_and(|last| last > key)
            || self
                .complete
                .as_ref()
                .is_some_and(|complete| complete >= key)
    }

    fn finished(&self) -> bool {
        self.ended && self.head.is_none()
    }

    fn next_key(&self) -> Option<&K> {
        match &self.head {
            Some(Ok((key, _))) => Some(key),
            _ => None,
        }
    }

    fn failed(&self) -> bool {
        matches!(self.head, Some(Err(_)))
    }

    fn send(&mut self) -> Poll<Option<EventResult<K, T>>> {
        let head = self.head.take();
        Poll::Ready(head.map(|head| head.map(|(key, value)| Event::Record(key, value))))
    }
}

impl<L, R, K, T> Merge<L, R, K, T>
where
    L: Stream<Item = EventResult<K, T>> + Unpin,
    R: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
    pub(crate) fn new(left: Fused<L>, right: Fused<R>) -> Self {
        Self {
            left: Side::new(left),
            right: Side::new(right),
            complete: None,
        }
    }

    /// The latest time that is complete in both inputs, if it has not been sent on yet.
    fn newly_complete(&self) -> Option<K> {
        let signals = [&self.left.complete, &self.right.complete]
            .into_iter()
            .flatten();
        signals
            .filter(|key| self.left.none_up_to(key) && self.right.none_up_to(key))
            .max()
            .filter(|key| self.complete.as_ref() < Some(key))
            .cloned()
    }

    /// The left input ended with an error, and no record of the right one belongs before it.
    ///
    /// A record of the right input could go on only with a key below the last one of the left, or
    /// up to the last `CompleteTo` of the left.
    fn left_error_is_next(&self) -> bool {
        self.left.failed()
            && self
                .left
                .last
                .as_ref()
                .is_none_or(|key| self.right.none_before(key))
            && self
                .left
                .complete
                .as_ref()
                .is_none_or(|key| self.right.none_up_to(key))
    }

    /// The same for the right input. Here a record of the left one with an equal key goes first.
    fn right_error_is_next(&self) -> bool {
        let known = self.right.last.as_ref().max(self.right.complete.as_ref());
        self.right.failed() && known.is_none_or(|key| self.left.none_up_to(key))
    }
}

impl<L: Unpin, R: Unpin, K, T> Unpin for Merge<L, R, K, T> {}

impl<L, R, K, T> Stream for Merge<L, R, K, T>
where
    L: Stream<Item = EventResult<K, T>> + Unpin,
    R: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.left.fill(cx);
        this.right.fill(cx);

        // Every record that is still to come has a later key, so the signal goes first.
        if let Some(key) = this.newly_complete() {
            this.complete = Some(key.clone());
            return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
        }
        if this
            .left
            .next_key()
            .is_some_and(|key| this.right.none_before(key))
        {
            return this.left.send();
        }
        if this
            .right
            .next_key()
            .is_some_and(|key| this.left.none_up_to(key))
        {
            return this.right.send();
        }
        if this.left_error_is_next() {
            return this.left.send();
        }
        if this.right_error_is_next() {
            return this.right.send();
        }
        if this.left.finished() && this.right.finished() {
            return Poll::Ready(None);
        }
        Poll::Pending
    }
}
