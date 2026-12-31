use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;
use futures_util::stream::{Select, select};

use crate::chunks::keep_later;
use crate::error::{Error, Step};
use crate::event::{Event, EventResult, Key, Unkeyed};
use crate::last_time::{EarlyEnd, LastTime};
use crate::pipeline::{Fused, Pipeline, Records};
use crate::turn::Turn;
use crate::watch::{Source, Steps};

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
    step: Step,
}

impl<L, R, A: Clone, B: Clone> CombineLatest<L, R, A, B> {
    pub(crate) fn new(left: Pipeline<L>, right: Pipeline<R>, step: Step) -> Self {
        Self {
            left,
            right,
            latest: Latest::new(),
            left_open: true,
            right_open: true,
            right_first: false,
            turn: Turn::default(),
            step,
        }
    }
}

impl<L: Unpin, R: Unpin, A, B> Unpin for CombineLatest<L, R, A, B> {}

impl<L, R, K1, K2, A, B> Stream for CombineLatest<L, R, A, B>
where
    L: Source<Key = K1, Record = A>,
    R: Source<Key = K2, Record = B>,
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
            let right = this.right_first;
            this.right_first = !right;
            let pair = if right {
                match this.right.poll_record(cx) {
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
                match this.left.poll_record(cx) {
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
            ready!(this.turn.poll_go_on(cx));
        }
        if this.latest.can_emit(this.left_open, this.right_open) {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }
}

impl<L, R, K1, K2, A, B> Source for CombineLatest<L, R, A, B>
where
    L: Source<Key = K1, Record = A>,
    R: Source<Key = K2, Record = B>,
    A: Clone,
    B: Clone,
{
    type Key = Unkeyed;
    type Record = (A, B);

    fn list(&self, steps: &mut Steps) {
        self.left.list(steps);
        self.right.list(steps);
        steps.add(self.step);
    }
}

pub(crate) struct WithLatestFrom<S, R, K, B> {
    main: Fused<S>,
    other: Pipeline<R>,
    latest: Option<B>,
    other_open: bool,
    /// The latest time that the main input had without a value of the other one.
    last: Option<K>,
    early_end: EarlyEnd<K>,
    turn: Turn,
    step: Step,
}

impl<S, R, K, B> WithLatestFrom<S, R, K, B>
where
    S: Source<Key = K>,
    K: Key,
{
    pub(crate) fn new(main: Fused<S>, other: Pipeline<R>, step: Step) -> Self {
        Self {
            early_end: EarlyEnd::new(main.last_time()),
            main,
            other,
            latest: None,
            other_open: true,
            last: None,
            turn: Turn::default(),
            step,
        }
    }
}

impl<S: Unpin, R: Unpin, K, B> Unpin for WithLatestFrom<S, R, K, B> {}

impl<S, R, K, K2, A, B> Stream for WithLatestFrom<S, R, K, B>
where
    S: Source<Key = K, Record = A>,
    R: Source<Key = K2, Record = B>,
    K: Key,
    B: Clone,
{
    type Item = EventResult<K, (A, B)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            // One value of the other input and one of the main one, so none can block the other.
            let mut other_is_busy = false;
            if this.other_open {
                match this.other.poll_record(cx) {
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
                this.early_end.end_at(this.last.take());
                return Poll::Ready(None);
            }
            match this.main.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(Event::Record(key, value)))) => {
                    if let Some(latest) = &this.latest {
                        let pair = (value, latest.clone());
                        return Poll::Ready(Some(Ok(Event::Record(key, pair))));
                    }
                    keep_later(&mut this.last, key);
                }
                Poll::Ready(Some(Ok(Event::CompleteTo(key)))) => {
                    if this.latest.is_none() {
                        keep_later(&mut this.last, key.clone());
                    }
                    return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending if other_is_busy => {}
                Poll::Pending => return Poll::Pending,
            }
            ready!(this.turn.poll_go_on(cx));
        }
    }
}

impl<S, R, K, K2, A, B> Source for WithLatestFrom<S, R, K, B>
where
    S: Source<Key = K, Record = A>,
    R: Source<Key = K2, Record = B>,
    K: Key,
    B: Clone,
{
    type Key = K;
    type Record = (A, B);

    fn list(&self, steps: &mut Steps) {
        self.main.list(steps);
        self.other.list(steps);
        steps.add(self.step);
    }

    fn last_time(&self) -> LastTime<K> {
        self.early_end.last_time()
    }
}

/// The records of two inputs by arrival.
pub(crate) struct Union<L, R> {
    records: Select<Records<L>, Records<R>>,
    step: Step,
}

impl<L, R> Union<L, R>
where
    L: Source,
    R: Source<Record = L::Record>,
{
    pub(crate) fn new(left: Pipeline<L>, right: Pipeline<R>, step: Step) -> Self {
        let records = select(Records(left), Records(right));
        Self { records, step }
    }
}

impl<L, R> Stream for Union<L, R>
where
    L: Source,
    R: Source<Record = L::Record>,
{
    type Item = EventResult<Unkeyed, L::Record>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = ready!(self.records.poll_next_unpin(cx));
        Poll::Ready(item.map(|item| item.map(|value| Event::Record(Unkeyed, value))))
    }
}

impl<L, R> Source for Union<L, R>
where
    L: Source,
    R: Source<Record = L::Record>,
{
    type Key = Unkeyed;
    type Record = L::Record;

    fn list(&self, steps: &mut Steps) {
        let (left, right) = self.records.get_ref();
        left.0.list(steps);
        right.0.list(steps);
        steps.add(self.step);
    }
}
