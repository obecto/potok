//! Giving way to the other tasks of the runtime.

use std::task::{Context, Poll};

/// How many records may be handled before giving way.
pub(crate) const LIMIT: u32 = 128;

/// Returns to the runtime and asks it to continue this task when the others have had their turn.
///
/// This is rare. Marked as such, it costs the loops around records measurably less.
#[cold]
pub(crate) fn give_way<T>(cx: &mut Context<'_>) -> Poll<T> {
    cx.waker().wake_by_ref();
    Poll::Pending
}

/// Counts records, so a source that always has one ready cannot keep the thread for itself.
///
/// An operator counts only what it does without giving a result. Whoever reads the results, at the
/// end of the pipeline or in the task of a buffer, counts each of them. An operator that counted
/// its results as well would look empty to the next one although it has a record ready.
///
/// The count goes on from one poll to the next. Several operators in a row that all leave out
/// records therefore give way as often as a single one.
#[derive(Default)]
pub(crate) struct Turn(u32);

impl Turn {
    /// Asked before the next record is taken. `Pending` means that the turn is over: the caller
    /// keeps what it has, returns, and is polled again later.
    #[inline]
    pub(crate) fn poll_go_on(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 < LIMIT {
            self.0 += 1;
            return Poll::Ready(());
        }
        self.0 = 0;
        give_way(cx)
    }

    /// Ends the turn early: the next question is answered with `Pending`.
    pub(crate) fn end(&mut self) {
        self.0 = LIMIT;
    }
}
