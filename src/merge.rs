use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::{Error, Step};
use crate::event::{Event, EventResult, Key};
use crate::last_time::LastTime;
use crate::pipeline::Fused;
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// Merges two ordered inputs by the [`Place`] of their items. An item goes on when nothing with an
/// earlier place can come from the other input, so the result does not depend on their speed.
pub(crate) struct Merge<L, R, K, T> {
    left: Side<L, K, T>,
    right: Side<R, K, T>,
    /// The last `CompleteTo` that was sent on.
    complete: Option<K>,
    turn: Turn,
    step: Step,
}

/// The place of an item in time. A signal comes after the records with the same key.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Place<K>(K, Kind);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Record,
    Signal,
}

/// One input. The places of its items never go back.
struct Side<S, K, T> {
    source: Fused<S>,
    /// The next item to go on.
    head: Option<EventResult<K, T>>,
    /// The place of the last item that was read, also if it is still in `head`.
    place: Option<Place<K>>,
    ended: bool,
}

impl<S, K, T> Side<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    fn new(source: Fused<S>) -> Self {
        Self {
            source,
            head: None,
            place: None,
            ended: false,
        }
    }

    /// Reads the next item, unless there is one already or the input has nothing ready.
    ///
    /// Leaves out a signal that is older than the last item or repeats it, as it says nothing new.
    /// After many of them the input counts as one with nothing ready, so it cannot hold back an
    /// item of the other input whose turn has come.
    fn fill(&mut self, turn: &mut Turn, cx: &mut Context<'_>) {
        while self.head.is_none() && !self.ended {
            let Poll::Ready(item) = self.source.poll_next_unpin(cx) else {
                return;
            };
            let place = match &item {
                None => {
                    self.ended = true;
                    return;
                }
                Some(Ok(Event::Record(key, _))) => Some(Place(key.clone(), Kind::Record)),
                Some(Ok(Event::CompleteTo(key))) => {
                    let place = Some(Place(key.clone(), Kind::Signal));
                    if place <= self.place {
                        if turn.poll_go_on(cx).is_pending() {
                            return;
                        }
                        continue;
                    }
                    place
                }
                Some(Err(error)) => self.place_of(error),
            };
            self.place = place;
            self.head = item;
        }
    }

    /// An error stands where the record that failed would stand. Without a known record it comes
    /// directly after the last item.
    fn place_of(&self, error: &Error) -> Option<Place<K>> {
        let record = error.at::<K>().map(|key| Place(key.clone(), Kind::Record));
        record.max(self.place.clone())
    }

    fn finished(&self) -> bool {
        self.ended && self.head.is_none()
    }

    /// Whether the next item is a signal for a time that is complete already.
    fn repeats(&self, complete: &Option<K>) -> bool {
        match &self.head {
            Some(Ok(Event::CompleteTo(key))) => Some(key) <= complete.as_ref(),
            _ => false,
        }
    }
}

impl<L, R, K, T> Merge<L, R, K, T>
where
    L: Source<Key = K, Record = T>,
    R: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    pub(crate) fn new(left: Fused<L>, right: Fused<R>, step: Step) -> Self {
        Self {
            left: Side::new(left),
            right: Side::new(right),
            complete: None,
            turn: Turn::default(),
            step,
        }
    }

    /// Without the merge itself, which is only a part of the step in a list.
    pub(crate) fn list_inputs(&self, steps: &mut Steps) {
        self.left.source.list(steps);
        self.right.source.list(steps);
    }

    /// Reads the next item of each input that has one, without a signal that was sent already.
    ///
    /// This drops at most one signal of each input, because the next one of that input is later.
    fn fill(&mut self, cx: &mut Context<'_>) {
        loop {
            self.left.fill(&mut self.turn, cx);
            self.right.fill(&mut self.turn, cx);
            if self.left.repeats(&self.complete) {
                self.left.head = None;
            } else if self.right.repeats(&self.complete) {
                self.right.head = None;
            } else {
                return;
            }
        }
    }

    /// For equal places the left input goes first, so it does not have to wait for the right one
    /// to go further.
    fn left_is_next(&self) -> bool {
        self.left.head.is_some() && (self.right.finished() || self.left.place <= self.right.place)
    }

    /// The right input has to wait until the left one is past its place. An input that fails
    /// before it sent anything has no place and does not wait.
    fn right_is_next(&self) -> bool {
        self.right.head.is_some()
            && (self.left.finished()
                || self.right.place < self.left.place
                || self.right.place.is_none())
    }
}

impl<L: Unpin, R: Unpin, K, T> Unpin for Merge<L, R, K, T> {}

impl<L, R, K, T> Stream for Merge<L, R, K, T>
where
    L: Source<Key = K, Record = T>,
    R: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.fill(cx);
        let item = if this.left_is_next() {
            this.left.head.take()
        } else if this.right_is_next() {
            this.right.head.take()
        } else if this.left.finished() && this.right.finished() {
            return Poll::Ready(None);
        } else {
            return Poll::Pending;
        };
        if let Some(Ok(Event::CompleteTo(key))) = &item {
            this.complete = Some(key.clone());
        }
        Poll::Ready(item)
    }
}

impl<L, R, K, T> Source for Merge<L, R, K, T>
where
    L: Source<Key = K, Record = T>,
    R: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.list_inputs(steps);
        steps.add(self.step);
    }

    fn last_time(&self) -> LastTime<K> {
        let (left, right) = (&self.left.source, &self.right.source);
        left.last_time().of_both(right.last_time(), Ord::max)
    }
}
