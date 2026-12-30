//! Giving way to the other tasks of the runtime.

use std::future::poll_fn;
use std::task::{Context, Poll};

/// How many records an operator may handle before it gives way.
const LIMIT: u32 = 128;

/// Counts what an operator does without giving a result, so a source that always has a record ready
/// cannot keep the thread for itself.
///
/// The count goes on from one poll to the next. Several operators in a row that all leave out
/// records therefore give way as often as a single one.
#[derive(Default)]
pub(crate) struct Turn(u32);

impl Turn {
    /// Asked before the next record. `Pending` means that the turn is over: the operator keeps what
    /// it has, returns, and is polled again when the others have had their turn.
    pub(crate) fn poll_go_on(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 < LIMIT {
            self.0 += 1;
            return Poll::Ready(());
        }
        self.0 = 0;
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    /// The same for async functions.
    pub(crate) async fn go_on(&mut self) {
        poll_fn(|cx| self.poll_go_on(cx)).await;
    }

    /// Ends the turn early: the next question is answered with `Pending`.
    pub(crate) fn end(&mut self) {
        self.0 = LIMIT;
    }
}
