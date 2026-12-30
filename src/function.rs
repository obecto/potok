//! A stream that is written as an async function.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use futures_core::Stream;

use crate::error::{BoxError, Error, Step};
use crate::event::{Event, EventResult, Unkeyed};
use crate::pipeline::Pipeline;
use crate::watch::{Source, Steps};

/// Starts a pipeline from an async function that sends its records.
///
/// This is the general form, for everything that the operators do not cover. The function can read
/// any number of inputs, wait for other services and keep any state.
///
/// It runs only while the pipeline is read. The pipeline ends when the function returns. If it
/// returns an error, for example through `?`, the error comes after all the records before it. An
/// error of another pipeline stays as it is, so it still names the step that failed.
///
/// The records have no time. Name it with [`keyed`](Pipeline::keyed) if they are in order.
///
/// A panic in the function reaches the reader. A record that was handed over in the same step, and
/// that the reader has not received yet, is then lost.
///
/// ```
/// use futures::TryStreamExt;
/// use potok::prelude::*;
///
/// # futures::executor::block_on(async {
/// let mut readings = futures::stream::iter(["21", "26", "27"]).pipeline();
/// let alerts = stream(async move |out| {
///     while let Some(reading) = readings.try_next().await? {
///         let celsius: i32 = reading.parse()?;
///         if celsius > 25 {
///             out.send(celsius).await;
///         }
///     }
///     Ok(())
/// });
/// assert_eq!(alerts.try_collect::<Vec<_>>().await?, [26, 27]);
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
///
/// The function only borrows `out`, so nothing can send after the end. This does not compile,
/// because the task could go on after the function:
///
/// ```compile_fail,E0521
/// # use potok::prelude::*;
/// let numbers = stream(async |out| {
///     tokio::spawn(async move { out.send(1).await });
///     Ok(())
/// });
/// ```
///
/// Neither does this, because the variable lives longer than the function:
///
/// ```compile_fail
/// # use potok::prelude::*;
/// let mut kept = None;
/// let numbers = stream(async |out| {
///     out.send(1).await;
///     kept = Some(out);
///     Ok(())
/// });
/// ```
///
/// Nor can a function inside another one exchange the two, because a record would then go to a
/// stream that has ended:
///
/// ```compile_fail
/// # use potok::prelude::*;
/// let numbers = stream(async |outer| {
///     let nested = stream(async |inner| {
///         std::mem::swap(outer, inner);
///         Ok(())
///     });
///     nested.sink(drop).await?;
///     outer.send(42).await;
///     Ok(())
/// });
/// ```
#[track_caller]
pub fn stream<T, F>(function: F) -> Pipeline<impl Source<Key = Unkeyed, Record = T> + use<T, F>>
where
    F: for<'a> AsyncFnOnce(&mut Out<'a, T>) -> Result<(), BoxError>,
{
    let slot = Arc::new(Mutex::new(Slot {
        record: None,
        sender: None,
    }));
    let inner = slot.clone();
    Pipeline::new(Function {
        body: Some(Box::pin(async move { function(&mut Out(&inner)).await })),
        slot,
        error: None,
        step: Step::here("stream"),
    })
}

/// Sends the records of a [`stream`]. A named function takes it as `&mut Out<'_, T>`.
///
/// The lifetime belongs to one stream, so `Out`s of two streams cannot be exchanged.
pub struct Out<'a, T>(&'a Mutex<Slot<T>>);

impl<T> Out<'_, T> {
    /// Hands over a record. Completes when the reader has taken it and asks for the next one.
    ///
    /// At most one record waits for the reader. For more room put a buffer after the stream.
    ///
    /// The function can stop waiting, for example because another branch of a `select!` was ready
    /// first. The record is handed over at the first poll that finds room. If the function stops
    /// waiting before that, the record is dropped, even if there is room by then. If it stops
    /// after that, the record still goes out.
    pub async fn send(&mut self, record: T) {
        let mut record = Some(record);
        poll_fn(|cx| {
            let mut slot = lock(self.0);
            if slot.record.is_none() {
                match record.take() {
                    Some(record) => slot.record = Some(record),
                    // It was handed over before, and the reader has taken it.
                    None => return Poll::Ready(()),
                }
            }
            match &mut slot.sender {
                Some(sender) => sender.clone_from(cx.waker()),
                None => slot.sender = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
        .await;
    }
}

/// Shared by a function and its reader. An `Out` only borrows it, because two owned shares could be
/// exchanged.
struct Slot<T> {
    record: Option<T>,
    /// Who waits in `send`.
    sender: Option<Waker>,
}

/// No code of the program runs under the lock.
fn lock<T>(slot: &Mutex<Slot<T>>) -> MutexGuard<'_, Slot<T>> {
    slot.lock().expect("nothing panics while it holds the lock")
}

struct Function<T, B> {
    /// `None` after it has returned.
    body: Option<Pin<Box<B>>>,
    /// Empty between two polls, because each poll takes the record out.
    slot: Arc<Mutex<Slot<T>>>,
    /// Waits until the last record is out.
    error: Option<BoxError>,
    step: Step,
}

impl<T, B> Unpin for Function<T, B> {}

impl<T, B> Stream for Function<T, B>
where
    B: Future<Output = Result<(), BoxError>>,
{
    type Item = EventResult<Unkeyed, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(body) = &mut this.body {
            // `send` may wait inside something that polls it only after a wake of its own.
            let elsewhere = |sender: &mut Waker| !sender.will_wake(cx.waker());
            let sender = lock(&this.slot).sender.take_if(elsewhere);
            if let Some(sender) = sender {
                sender.wake();
            }
            if let Poll::Ready(result) = body.as_mut().poll(cx) {
                this.body = None;
                this.error = result.err();
            }
        }
        if let Some(record) = lock(&this.slot).record.take() {
            return Poll::Ready(Some(Ok(Event::Record(Unkeyed, record))));
        }
        if this.body.is_some() {
            return Poll::Pending;
        }
        // The key of an error from another pipeline is not a time of this one.
        let error = this
            .error
            .take()
            .map(|error| Error::step_failed(this.step, error));
        Poll::Ready(error.map(|error| Err(error.without_place())))
    }
}

impl<T, B> Source for Function<T, B>
where
    B: Future<Output = Result<(), BoxError>>,
{
    type Key = Unkeyed;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        steps.add(self.step);
    }
}
