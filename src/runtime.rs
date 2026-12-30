use std::time::Duration;

use futures_util::future::BoxFuture;

/// What potok needs from an async runtime.
///
/// Implement it for the runtime of the program and pass it to the operators that start tasks. The
/// `tokio` feature has an implementation for Tokio.
pub trait Runtime {
    /// Starts a task that runs on its own until it completes.
    ///
    /// potok ends its tasks itself, so there is nothing to return. A runtime may drop a task that
    /// has not completed when it shuts down. The stream that depends on it then ends with an
    /// error.
    fn spawn(&self, task: BoxFuture<'static, ()>);

    /// Completes after the given time.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;
}

/// Runs the tasks of potok on the Tokio runtime from which the pipeline is read.
///
/// Reading a pipeline outside a Tokio runtime panics once it has a task to start.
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
}
