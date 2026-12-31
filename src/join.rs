//! Joining by the time of the records.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::{Error, Step};
use crate::event::{Event, EventResult, Key};
use crate::last_time::{EarlyEnd, LastTime};
use crate::pipeline::Fused;
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// Each record of the main input with the latest value that the other one has up to the same time.
///
/// It holds one record of the main input, the latest value of the other one and the item after it.
pub(crate) struct JoinAsOf<S, R, K, A, B> {
    main: Fused<S>,
    other: Fused<R>,
    /// The latest time of the main input so far. The other input is read up to it and one item
    /// further, but not more, because a later value may be too late for the next main record.
    time: Option<K>,
    /// The main record with this time, until the other input is complete up to it.
    waiting: Option<A>,
    latest: Option<B>,
    /// The last item of the other input that is not in `latest`.
    next: Option<Next<K, B>>,
    early_end: EarlyEnd<K>,
    turn: Turn,
    step: Step,
}

enum Next<K, B> {
    Record(K, B),
    CompleteTo(K),
    Failed(Error),
    Ended,
}

impl<S, R, K, A, B> JoinAsOf<S, R, K, A, B>
where
    S: Source<Key = K, Record = A>,
    R: Source<Key = K, Record = B>,
    K: Ord + Key,
{
    pub(crate) fn new(main: Fused<S>, other: Fused<R>, step: Step) -> Self {
        Self {
            early_end: EarlyEnd::new(main.last_time()),
            main,
            other,
            time: None,
            waiting: None,
            latest: None,
            next: None,
            turn: Turn::default(),
            step,
        }
    }

    /// Reads the other input until no more records up to `time` can come from it.
    fn poll_catch_up(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(time) = &self.time else {
            return Poll::Ready(());
        };
        let mut again = false;
        loop {
            match self.next.take() {
                None => {}
                Some(Next::Record(key, value)) if key <= *time => self.latest = Some(value),
                // It speaks about earlier times only.
                Some(Next::CompleteTo(key)) if key < *time => {}
                next => {
                    self.next = next;
                    return Poll::Ready(());
                }
            }
            // Often one item is read for each result. Only what comes on top of that counts.
            if again {
                ready!(self.turn.poll_go_on(cx));
            }
            again = true;
            self.next = Some(match ready!(self.other.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => Next::Record(key, value),
                Some(Ok(Event::CompleteTo(key))) => Next::CompleteTo(key),
                Some(Err(error)) => Next::Failed(error),
                None => Next::Ended,
            });
        }
    }
}

impl<S: Unpin, R: Unpin, K, A, B> Unpin for JoinAsOf<S, R, K, A, B> {}

impl<S, R, K, A, B> Stream for JoinAsOf<S, R, K, A, B>
where
    S: Source<Key = K, Record = A>,
    R: Source<Key = K, Record = B>,
    K: Ord + Key,
    B: Clone,
{
    type Item = EventResult<K, (A, B)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if this.waiting.is_none() {
                match this.main.poll_next_unpin(cx) {
                    Poll::Ready(Some(Ok(Event::Record(key, value)))) => {
                        this.time = Some(key);
                        this.waiting = Some(value);
                    }
                    Poll::Ready(Some(Ok(Event::CompleteTo(key)))) => {
                        // An older signal says nothing new, and the time never goes back.
                        if this.time.as_ref().is_none_or(|time| *time < key) {
                            this.time = Some(key.clone());
                        }
                        return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                    }
                    Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Pending => {
                        // Lets the other input go on as far as the last signal allows.
                        let _ = this.poll_catch_up(cx);
                        return Poll::Pending;
                    }
                }
            }
            ready!(this.poll_catch_up(cx));
            match this.next.take() {
                // Its place comes before the main record, or it has none and stands directly after
                // the last item, which does.
                Some(Next::Failed(error)) if error.at() <= this.time.as_ref() => {
                    return Poll::Ready(Some(Err(error)));
                }
                // No result is possible any more. Asked only now, this does not depend on whether
                // the end or the next signal of the main input comes first.
                Some(Next::Ended) if this.latest.is_none() => {
                    this.early_end.end_at(this.time.take());
                    return Poll::Ready(None);
                }
                next => this.next = next,
            }
            let (Some(key), Some(value)) = (this.time.clone(), this.waiting.take()) else {
                unreachable!("a record waits, and it has a time");
            };
            if let Some(latest) = &this.latest {
                let pair = (value, latest.clone());
                return Poll::Ready(Some(Ok(Event::Record(key, pair))));
            }
            ready!(this.turn.poll_go_on(cx));
        }
    }
}

impl<S, R, K, A, B> Source for JoinAsOf<S, R, K, A, B>
where
    S: Source<Key = K, Record = A>,
    R: Source<Key = K, Record = B>,
    K: Ord + Key,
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
