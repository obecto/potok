use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::Error;
use crate::event::{Event, EventResult, Key, Unkeyed};
use crate::pipeline::{Fused, Pipeline};
use crate::turn::Turn;

/// The latest value of two inputs. Both forms of `combine_latest` use it.
pub(crate) struct Latest<A, B> {
    left: Option<A>,
    right: Option<B>,
}

impl<A: Clone, B: Clone> Latest<A, B> {
    pub(crate) fn new() -> Self {
        Self {
            left: None,
            right: None,
        }
    }

    /// Takes the new values first and only then looks at the pair, so values that arrive together
    /// are never seen apart. The pair is a copy, because the values are needed again.
    pub(crate) fn update(&mut self, left: Option<A>, right: Option<B>) -> Option<(A, B)> {
        if left.is_none() && right.is_none() {
            return None;
        }
        if left.is_some() {
            self.left = left;
        }
        if right.is_some() {
            self.right = right;
        }
        match (&self.left, &self.right) {
            (Some(left), Some(right)) => Some((left.clone(), right.clone())),
            _ => None,
        }
    }

    /// Whether another result is possible, given which inputs can still send something.
    fn can_emit(&self, left_open: bool, right_open: bool) -> bool {
        (left_open || right_open)
            && (left_open || self.left.is_some())
            && (right_open || self.right.is_some())
    }
}

pub(crate) struct CombineLatest<L, R, A, B> {
    left: Pipeline<L>,
    right: Pipeline<R>,
    latest: Latest<A, B>,
    left_open: bool,
    right_open: bool,
    /// Which input is asked first. It changes every time, so a busy input cannot block the other.
    right_first: bool,
    turn: Turn,
}

impl<L, R, A: Clone, B: Clone> CombineLatest<L, R, A, B> {
    pub(crate) fn new(left: Pipeline<L>, right: Pipeline<R>) -> Self {
        Self {
            left,
            right,
            latest: Latest::new(),
            left_open: true,
            right_open: true,
            right_first: false,
            turn: Turn::default(),
        }
    }
}

impl<L: Unpin, R: Unpin, A, B> Unpin for CombineLatest<L, R, A, B> {}

impl<L, R, K1, K2, A, B> Stream for CombineLatest<L, R, A, B>
where
    L: Stream<Item = EventResult<K1, A>> + Unpin,
    R: Stream<Item = EventResult<K2, B>> + Unpin,
    A: Clone,
    B: Clone,
{
    type Item = EventResult<Unkeyed, (A, B)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let mut waiting = 0;
        // Ends once both inputs have nothing ready, one after the other.
        while waiting < 2 {
            if !this.latest.can_emit(this.left_open, this.right_open) {
                return Poll::Ready(None);
            }
            // Results count too: the task that fills the other input may need this thread.
            ready!(this.turn.poll_go_on(cx));
            let right = this.right_first;
            this.right_first = !right;
            let pair = if right {
                match this.right.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(value))) => this.latest.update(None, Some(value)),
                    Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                    Poll::Ready(None) => {
                        this.right_open = false;
                        waiting += 1;
                        continue;
                    }
                    Poll::Pending => {
                        waiting += 1;
                        continue;
                    }
                }
            } else {
                match this.left.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(value))) => this.latest.update(Some(value), None),
                    Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                    Poll::Ready(None) => {
                        this.left_open = false;
                        waiting += 1;
                        continue;
                    }
                    Poll::Pending => {
                        waiting += 1;
                        continue;
                    }
                }
            };
            waiting = 0;
            if let Some((left, right)) = pair {
                return Poll::Ready(Some(Ok(Event::Record(Unkeyed, (left, right)))));
            }
        }
        if this.latest.can_emit(this.left_open, this.right_open) {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }
}

pub(crate) struct WithLatestFrom<S, R, B> {
    main: Fused<S>,
    other: Pipeline<R>,
    latest: Option<B>,
    other_open: bool,
    turn: Turn,
}

impl<S, R, B> WithLatestFrom<S, R, B> {
    pub(crate) fn new(main: Fused<S>, other: Pipeline<R>) -> Self {
        Self {
            main,
            other,
            latest: None,
            other_open: true,
            turn: Turn::default(),
        }
    }
}

impl<S: Unpin, R: Unpin, B> Unpin for WithLatestFrom<S, R, B> {}

impl<S, R, K, K2, A, B> Stream for WithLatestFrom<S, R, B>
where
    S: Stream<Item = EventResult<K, A>> + Unpin,
    R: Stream<Item = EventResult<K2, B>> + Unpin,
    K: Key,
    B: Clone,
{
    type Item = EventResult<K, (A, B)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            ready!(this.turn.poll_go_on(cx));
            // One value of the other input and one of the main one, so none can block the other.
            let mut other_is_busy = false;
            if this.other_open {
                match this.other.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(value))) => {
                        this.latest = Some(value);
                        other_is_busy = true;
                    }
                    Poll::Ready(Some(Err(error))) => {
                        // Its key is a time of the other input, not one of the result.
                        return Poll::Ready(Some(Err(Error::without_place(error))));
                    }
                    Poll::Ready(None) => this.other_open = false,
                    Poll::Pending => {}
                }
            }
            if this.latest.is_none() && !this.other_open {
                return Poll::Ready(None);
            }
            match this.main.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(Event::Record(key, value)))) => {
                    if let Some(latest) = &this.latest {
                        let pair = (value, latest.clone());
                        return Poll::Ready(Some(Ok(Event::Record(key, pair))));
                    }
                }
                Poll::Ready(Some(Ok(Event::CompleteTo(key)))) => {
                    return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending if other_is_busy => {}
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}
