use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;

/// What potok needs from an async runtime.
///
/// Implement it for the runtime of the program and pass it to the operators that start tasks and to
/// [`retry_on`](crate::retry_on). The `tokio` feature has an implementation for Tokio.
///
/// The tasks and every [`Watch`](crate::Watch) of the pipeline keep the value, so it should be a
/// handle to the runtime and not the runtime itself.
pub trait Runtime: Send + Sync + 'static {
    /// Starts a task that runs on its own until it completes.
    ///
    /// potok ends its tasks itself, so there is nothing to return. A runtime may drop a task that
    /// has not completed when it shuts down. The stream that depends on it then ends with an
    /// error.
    fn spawn(&self, task: BoxFuture<'static, ()>);

    /// Completes after the given time.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;

    /// The current time, which never goes back.
    ///
    /// potok only measures with it how long something waits, and reads it for a buffer only from the
    /// first [`watch`](crate::Pipeline::watch) on. It has no influence on the records.
    fn now(&self) -> Instant;
}

/// Runs the tasks of potok on the Tokio runtime from which the pipeline is read.
///
/// Reading a pipeline outside a Tokio runtime panics once it has a task to start or pauses in `retry`.
/// `live_buffer` starts its task when it is built, so building it there panics already.
///
/// If a test pauses the clock of Tokio, only code that runs in the context of that runtime sees the
/// paused time. Call [`Pipeline::watch`](crate::Pipeline::watch) and
/// [`Watch::steps`](crate::Watch::steps) both there, or [`blocked`](crate::BufferState::blocked)
/// mixes the two clocks.
#[cfg(feature = "tokio")]
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioRuntime;

#[cfg(feature = "tokio")]
impl Runtime for TokioRuntime {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        tokio::spawn(task);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }
}
