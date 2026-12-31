//! Repeating an async call that failed.

use std::future::poll_fn;
use std::time::Duration;

use crate::runtime::Runtime;
#[cfg(feature = "tokio")]
use crate::runtime::TokioRuntime;
use crate::turn::Turn;

/// Repeats an async call until it succeeds, up to `limit` calls in all, also counting the first.
///
/// After a failure, `pause` gets the error and the number of calls that have failed so far. It gives
/// the time to wait before the next call, or `None` to stop at once. A constant pause is
/// `|_, _| Some(SECOND)`. After the last call there is no pause and `pause` is not asked, and its error
/// is the result.
///
/// It is a function around the call and not a step, so it works in
/// [`try_map_async`](crate::Pipeline::try_map_async) and in a function of [`stream`](crate::stream())
/// alike:
///
/// ```
/// use std::time::Duration;
///
/// use futures::TryStreamExt;
/// use potok::{prelude::*, retry};
///
/// const SECOND: Duration = Duration::from_secs(1);
/// # #[derive(Clone)]
/// # struct Order(u32);
/// # #[derive(Debug)]
/// # struct Refused;
/// # impl std::fmt::Display for Refused {
/// #     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("refused") }
/// # }
/// # impl std::error::Error for Refused {}
/// # impl Refused {
/// #     fn is_busy(&self) -> bool { true }
/// # }
/// # async fn find_customer(order: Order) -> Result<u32, Refused> {
/// #     static CALLS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
/// #     match CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
/// #         0 => Err(Refused),
/// #         _ => Ok(order.0),
/// #     }
/// # }
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), potok::Error> {
/// # let orders = futures::stream::iter([Order(1), Order(2)]).pipeline();
/// let customers = orders.try_map_async(
///     |order| {
///         retry(
///             5,
///             move || find_customer(order.clone()),
///             |error, failed| error.is_busy().then(|| SECOND * failed),
///         )
///     },
///     8,
/// );
/// # assert_eq!(customers.try_collect::<Vec<_>>().await?, [1, 2]);
/// # Ok(())
/// # }
/// ```
///
/// There, `on_error` sees only the error of the last call. A call that pauses keeps its place among
/// those that can run at the same time. If the stream is dropped, no further call starts.
///
/// A call that is repeated may run its effects more than once.
///
/// It waits on the Tokio runtime in which it runs. [`retry_on`] works with any runtime.
///
/// # Panics
///
/// If `limit` is 0. Also when it comes to a pause outside a Tokio runtime, or in one whose timers are not
/// enabled (`enable_time` or `enable_all` of its builder).
#[cfg(feature = "tokio")]
#[track_caller]
pub fn retry<T, E, C>(
    limit: u32,
    call: impl FnMut() -> C,
    pause: impl FnMut(&E, u32) -> Option<Duration>,
) -> impl Future<Output = Result<T, E>>
where
    C: Future<Output = Result<T, E>>,
{
    retry_on(limit, call, pause, TokioRuntime)
}

/// Repeats an async call like `retry`, with the pauses of any runtime.
///
/// `limit` counts all calls, also the first. After a failure, `pause` gets the error and the number of
/// calls that have failed so far, and gives the time to wait before the next call, or `None` to stop at
/// once. After the last call there is no pause, and its error is the result.
///
/// Inside [`try_map_async`](crate::Pipeline::try_map_async), every record needs the runtime, so it is
/// cloned there:
///
/// ```
/// use std::time::Duration;
///
/// use futures::TryStreamExt;
/// use potok::{prelude::*, retry_on};
///
/// async fn read(sensor: u32) -> Result<u32, String> {
///     Err(format!("sensor {sensor} does not answer"))
/// }
///
/// fn celsius<K: potok::Key>(
///     sensors: Pipeline<impl potok::Source<Key = K, Record = u32>>,
///     runtime: impl Runtime + Clone,
/// ) -> Pipeline<impl potok::Source<Key = K, Record = u32>> {
///     let call = move |sensor| {
///         let pause = |_: &String, _| Some(Duration::from_secs(1));
///         retry_on(3, move || read(sensor), pause, runtime.clone())
///     };
///     sensors.try_map_async(call, 8)
/// }
/// # let _ = celsius(futures::stream::iter([1]).pipeline(), NoRuntime);
/// # #[derive(Clone)]
/// # struct NoRuntime;
/// # impl Runtime for NoRuntime {
/// #     fn spawn(&self, _: futures::future::BoxFuture<'static, ()>) {}
/// #     fn sleep(&self, _: Duration) -> futures::future::BoxFuture<'static, ()> { unimplemented!() }
/// #     fn now(&self) -> std::time::Instant { unimplemented!() }
/// # }
/// ```
///
/// A call that is repeated may run its effects more than once.
///
/// # Panics
///
/// If `limit` is 0.
#[track_caller]
pub fn retry_on<T, E, C>(
    limit: u32,
    mut call: impl FnMut() -> C,
    mut pause: impl FnMut(&E, u32) -> Option<Duration>,
    runtime: impl Runtime,
) -> impl Future<Output = Result<T, E>>
where
    C: Future<Output = Result<T, E>>,
{
    assert!(limit > 0, "`retry` needs at least one call");
    async move {
        let mut failed = 0;
        // Calls and pauses can be ready at once, so they do not have to make this task wait.
        let mut turn = Turn::default();
        loop {
            poll_fn(|cx| turn.poll_go_on(cx)).await;
            // The failed call and its error are gone before the pause, with everything they hold.
            let result = call().await;
            let duration = match result {
                Ok(value) => return Ok(value),
                Err(error) => {
                    failed += 1;
                    if failed == limit {
                        return Err(error);
                    }
                    match pause(&error, failed) {
                        Some(duration) => duration,
                        None => return Err(error),
                    }
                }
            };
            runtime.sleep(duration).await;
        }
    }
}
