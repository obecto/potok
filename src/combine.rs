use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::event::{Event, EventResult, Unkeyed};
use crate::latest::{EmitOn, Latest};
use crate::pipeline::Pipeline;

pub(crate) struct CombineLatest<L, R, A, B> {
    left: Pipeline<L>,
    right: Pipeline<R>,
    latest: Latest<A, B>,
    left_open: bool,
    right_open: bool,
    /// Which input is asked first. It changes every time, so a busy input cannot block the other.
    right_first: bool,
}

impl<L, R, A: Clone, B: Clone> CombineLatest<L, R, A, B> {
    pub(crate) fn new(left: Pipeline<L>, right: Pipeline<R>, emit_on: EmitOn) -> Self {
        let latest = Latest::new(emit_on);
        Self {
            left,
            right,
            latest,
            left_open: true,
            right_open: true,
            right_first: false,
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
