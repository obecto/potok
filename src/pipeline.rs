use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};

use crate::buffer::Buffer;
use crate::combine::{CombineLatest, WithLatestFrom};
use crate::error::{BoxError, Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key, Unkeyed};
use crate::graph::{Graph, Handle};
use crate::merge::Merge;
use crate::runtime::Runtime;
use crate::turn::{LIMIT, Turn, give_way};

/// A stream with the operators of potok.
///
/// It comes from [`IntoPipeline`] or [`from_events`]. Every operator takes it and returns a new
/// one.
///
/// To read the results, use it as a [`futures::Stream`](Stream) or call [`sink`](Self::sink). Each
/// item is a `Result`: the first error ends the stream, after all the results before it.
///
/// A pipeline does nothing until it is read, and stops when it is dropped. It lets other tasks run
/// now and then, also when its source always has a record ready.
///
/// ```
/// use futures::TryStreamExt;
/// use potok::prelude::*;
///
/// # futures::executor::block_on(async {
/// let celsius = futures::stream::iter([21.5, 26.0, 24.0, 27.5]).pipeline();
/// let mut warm = celsius.filter(|c| *c > 25.0).map(|c| c * 1.8 + 32.0);
///
/// while let Some(fahrenheit) = warm.try_next().await? {
///     println!("{fahrenheit}");
/// }
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
#[must_use = "a pipeline does nothing until it is read"]
pub struct Pipeline<S> {
    events: Fused<S>,
    turn: Turn,
}

/// Turns any [`futures::Stream`](Stream) into the input of a pipeline.
pub trait IntoPipeline: Stream + Sized {
    /// Starts a pipeline whose records have no time.
    fn pipeline(self) -> Pipeline<Input<Self>> {
        Pipeline::new(Input(Box::pin(self)))
    }

    /// Starts a pipeline and names the time of its records. See [`Pipeline::keyed`].
    #[track_caller]
    fn keyed<K: Ord + Key>(
        self,
        key: impl FnMut(&Self::Item) -> K,
    ) -> Pipeline<impl Stream<Item = EventResult<K, Self::Item>> + Unpin> {
        self.pipeline().keyed(key)
    }
}

impl<S: Stream> IntoPipeline for S {}

/// Starts a pipeline from a stream that already has keys and can say when a time is complete.
///
/// This is how a quiet input lets the others go on: it sends [`Event::CompleteTo`]. The order of
/// the records is checked as in [`Pipeline::keyed`].
///
/// ```
/// use futures::TryStreamExt;
/// use potok::prelude::*;
///
/// # futures::executor::block_on(async {
/// let door = futures::stream::iter([Event::Record(3, "open"), Event::CompleteTo(60)]);
/// let door = potok::from_events(door);
/// assert_eq!(door.try_collect::<Vec<_>>().await?, ["open"]);
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
#[track_caller]
pub fn from_events<S, K, T>(
    events: S,
) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin + use<S, K, T>>
where
    S: Stream<Item = Event<K, T>>,
    K: Ord + Key,
{
    Pipeline::new(InOrder::new(
        Fused::new(Box::pin(events).map(Ok)),
        Step::here("from_events"),
    ))
}

/// Like [`from_events`], for an input that can fail. The first error ends the stream.
///
/// This is also the way back from [`Pipeline::into_events`]: an error of potok stays as it is, with
/// the key of the record that failed. If you change the keys in between, use [`Pipeline::keyed`]
/// for that.
///
/// ```
/// use futures::TryStreamExt;
/// use potok::prelude::*;
///
/// # futures::executor::block_on(async {
/// let door = [Ok(Event::Record(3, "open")), Err("connection lost")];
/// let mut door = potok::try_from_events(futures::stream::iter(door));
/// assert_eq!(door.try_next().await?, Some("open"));
/// let error = door.try_next().await.unwrap_err();
/// let cause = std::error::Error::source(&error).unwrap();
/// assert_eq!(cause.to_string(), "connection lost");
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
#[track_caller]
pub fn try_from_events<S, K, T, E>(
    events: S,
) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin + use<S, K, T, E>>
where
    S: Stream<Item = Result<Event<K, T>, E>>,
    K: Ord + Key,
    E: Into<BoxError>,
{
    let step = Step::here("try_from_events");
    let events = Box::pin(events).map_err(move |error| Error::step_failed(step, error.into()));
    Pipeline::new(InOrder::new(Fused::new(events), step))
}

impl<S> Pipeline<S> {
    pub(crate) fn new(source: S) -> Self {
        Self {
            events: Fused::new(source),
            turn: Turn::default(),
        }
    }

    pub(crate) fn into_fused(self) -> Fused<S> {
        self.events
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Key,
{
    /// Changes each record.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([20, 25]).pipeline();
    /// let fahrenheit = celsius.map(|c| c * 9 / 5 + 32);
    /// assert_eq!(fahrenheit.try_collect::<Vec<_>>().await?, [68, 77]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn map<U>(
        self,
        mut f: impl FnMut(T) -> U,
    ) -> Pipeline<impl Stream<Item = EventResult<K, U>> + Unpin> {
        self.each(move |value| Ok(Some(f(value))))
    }

    /// Changes each record with a function that can fail. The first error ends the stream.
    ///
    /// It also lets in an input whose own items are `Result`s:
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let lines = futures::stream::iter(["20", "21", "broken"]).pipeline();
    /// let mut readings = lines.try_map(|line| line.parse::<i32>());
    ///
    /// assert_eq!(readings.try_next().await?, Some(20));
    /// assert_eq!(readings.try_next().await?, Some(21));
    /// let error = readings.try_next().await.unwrap_err();
    /// assert_eq!(error.step().operator, "try_map");
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn try_map<U, E>(
        self,
        mut f: impl FnMut(T) -> Result<U, E>,
    ) -> Pipeline<impl Stream<Item = EventResult<K, U>> + Unpin>
    where
        E: Into<BoxError>,
    {
        let step = Step::here("try_map");
        self.each(move |value| match f(value) {
            Ok(value) => Ok(Some(value)),
            Err(error) => Err(Error::step_failed(step, error.into())),
        })
    }

    /// Keeps the records that match.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([19, 26, 22, 28]).pipeline();
    /// let warm = celsius.filter(|c| *c > 25);
    /// assert_eq!(warm.try_collect::<Vec<_>>().await?, [26, 28]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn filter(
        self,
        mut f: impl FnMut(&T) -> bool,
    ) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin> {
        self.each(move |value| Ok(f(&value).then_some(value)))
    }

    /// Keeps a state, updates it with each record and sends the new value.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let rain = futures::stream::iter([2, 0, 5]).pipeline();
    /// let total = rain.accumulate(0, |total, mm| *total += mm);
    /// assert_eq!(total.try_collect::<Vec<_>>().await?, [2, 2, 7]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn accumulate<A: Clone>(
        self,
        mut state: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Stream<Item = EventResult<K, A>> + Unpin> {
        self.each(move |value| {
            f(&mut state, value);
            Ok(Some(state.clone()))
        })
    }

    /// Turns records that hold several items into separate records with the same key.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let packets = futures::stream::iter([vec![1, 2], vec![], vec![3]]).pipeline();
    /// assert_eq!(packets.flatten().try_collect::<Vec<_>>().await?, [1, 2, 3]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn flatten(self) -> Pipeline<impl Stream<Item = EventResult<K, T::Item>> + Unpin>
    where
        T: IntoIterator,
    {
        Pipeline::new(Flatten {
            source: self.events,
            items: None,
            turn: Turn::default(),
        })
    }

    /// Splits the stream into branches and brings them together again.
    ///
    /// The closure gets a [`Handle`] to the input. Each step on a handle gives a new handle, and
    /// any handle can be used more than once. The one that the closure returns is the output.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// #[derive(Clone)]
    /// struct Reading {
    ///     min: i32,
    ///     max: i32,
    /// }
    ///
    /// # futures::executor::block_on(async {
    /// let readings =
    ///     futures::stream::iter([Reading { min: 3, max: 8 }, Reading { min: 5, max: 6 }]);
    /// let range = readings.pipeline().graph(|r| {
    ///     let low = r.map(|x| x.min);
    ///     let high = r.map(|x| x.max);
    ///     low.combine_latest(high).map(|(low, high)| high - low)
    /// });
    /// assert_eq!(range.try_collect::<Vec<_>>().await?, [5, 1]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// A part that is needed in several graphs is an ordinary function:
    ///
    /// ```
    /// use potok::prelude::*;
    ///
    /// fn smooth(value: Handle<'_, f64>, weight: f64) -> Handle<'_, f64> {
    ///     let smoothed = value.accumulate(None, move |last: &mut Option<f64>, x| {
    ///         *last = Some(last.map_or(x, |last| last + weight * (x - last)));
    ///     });
    ///     smoothed.map(|value| value.unwrap_or_default())
    /// }
    ///
    /// let celsius = futures::stream::iter([21.5, 26.0, 24.0]).pipeline();
    /// let difference = celsius.graph(|c| {
    ///     smooth(c, 0.5).combine_latest(smooth(c, 0.1)).map(|(fast, slow)| fast - slow)
    /// });
    /// # let _ = difference;
    /// ```
    pub fn graph<U>(
        self,
        build: impl for<'g> FnOnce(Handle<'g, T>) -> Handle<'g, U>,
    ) -> Pipeline<impl Stream<Item = EventResult<K, U>> + Unpin>
    where
        T: Clone + Send + 'static,
        U: Send + 'static,
    {
        Pipeline::new(Graph::new(self.events, build))
    }

    /// The latest value of both streams, each time one of them has a new one.
    ///
    /// It responds to the order of arrival, so the result has no keys. It remembers both values and
    /// makes a copy of them for each result.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let limit = futures::stream::iter([25]).pipeline();
    /// let celsius = futures::stream::iter([24, 26]).pipeline();
    /// let above = celsius.combine_latest(limit).map(|(celsius, limit)| celsius - limit);
    /// assert_eq!(above.try_collect::<Vec<_>>().await?, [-1, 1]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn combine_latest<R, K2, U>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Stream<Item = EventResult<Unkeyed, (T, U)>> + Unpin>
    where
        R: Stream<Item = EventResult<K2, U>> + Unpin,
        T: Clone,
        U: Clone,
    {
        Pipeline::new(CombineLatest::new(self, other))
    }

    /// Each record of this stream with the latest value of the other one.
    ///
    /// A new value of the other stream gives no result of its own. The records of this stream that
    /// come before its first value are skipped.
    ///
    /// The result keeps the keys and the `CompleteTo` signals of this stream. Which value is the
    /// latest one depends on the order of arrival. The result ends with this stream, or when the
    /// other one ends without a value.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let limit = futures::stream::iter([25]).pipeline();
    /// let celsius = futures::stream::iter([24, 26]).pipeline();
    /// let above = celsius.with_latest_from(limit).filter(|(celsius, limit)| celsius > limit);
    /// assert_eq!(above.try_collect::<Vec<_>>().await?, [(26, 25)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// Together with [`combine_latest`](Self::combine_latest) it covers every choice of streams
    /// that lead to a result: `a.combine_latest(b).with_latest_from(c)` gives one for each new `a`
    /// or `b`, but not for `c`.
    pub fn with_latest_from<R, K2, U>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Stream<Item = EventResult<K, (T, U)>> + Unpin>
    where
        R: Stream<Item = EventResult<K2, U>> + Unpin,
        U: Clone,
    {
        Pipeline::new(WithLatestFrom::new(self.events, other))
    }

    /// The records of both streams in the order in which they arrive.
    ///
    /// The order can differ between runs, so the result has no keys. Use [`merge`](Self::merge)
    /// for a result that can be repeated, and [`union`](crate::union()) for a list of streams.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let front = futures::stream::iter(["front", "front"]).pipeline();
    /// let back = futures::stream::iter(["back"]).pipeline();
    /// let mut doors: Vec<_> = front.union(back).try_collect().await?;
    /// doors.sort();
    /// assert_eq!(doors, ["back", "front", "front"]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn union<R, K2>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Stream<Item = EventResult<Unkeyed, T>> + Unpin>
    where
        R: Stream<Item = EventResult<K2, T>> + Unpin,
    {
        let records = stream::select(self.records(), other.records());
        Pipeline::new(records.map_ok(|value| Event::Record(Unkeyed, value)))
    }

    /// Names the time of each record.
    ///
    /// The key stays with the record through the following steps. The records must be in order: one
    /// with a key below the previous one ends the stream with an error.
    ///
    /// If the stream already has a key, the new one replaces it. A `CompleteTo` before this step
    /// speaks about the old key and goes no further.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([(1, 20), (2, 21)]).pipeline();
    /// let celsius = readings.keyed(|(minute, _)| *minute).map(|(_, celsius)| celsius);
    /// let events: Vec<_> = celsius.into_events().try_collect().await?;
    /// assert_eq!(events, [Event::Record(1, 20), Event::Record(2, 21)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn keyed<K2: Ord + Key>(
        self,
        mut key: impl FnMut(&T) -> K2,
    ) -> Pipeline<impl Stream<Item = EventResult<K2, T>> + Unpin> {
        let records = self
            .records()
            .map_ok(move |value| Event::Record(key(&value), value))
            .map_err(Error::without_place);
        Pipeline::new(InOrder::new(Fused::new(records), Step::here("keyed")))
    }

    /// Gives the stream a name, which appears in the errors that come from it.
    ///
    /// An error keeps the first name it gets, so the name closest to the source wins.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let times = futures::stream::iter([1, 5, 4]);
    /// let mut hall = times.keyed(|time| *time).named("hall");
    /// assert_eq!(hall.try_next().await?, Some(1));
    /// assert_eq!(hall.try_next().await?, Some(5));
    ///
    /// let error = hall.try_next().await.unwrap_err();
    /// assert_eq!(error.input(), Some("hall"));
    /// assert_eq!(error.key(), Some("4"));
    /// assert_eq!(error.previous_key(), Some("5"));
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn named(
        self,
        name: impl Into<String>,
    ) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin> {
        let name = name.into();
        Pipeline::new(self.events.map_err(move |error| error.name_input(&name)))
    }

    /// Gives pipelines that are built differently one common type, for a list or a field.
    ///
    /// Each record then costs an indirect call. The type can be written as
    /// `Pipeline<BoxStream<'static, EventResult<K, T>>>`, with the `BoxStream` of
    /// `futures::stream`.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let hall = futures::stream::iter([1, 4]).keyed(|time| *time).boxed();
    /// let yard = futures::stream::iter(["2", "3"]);
    /// let yard = yard.pipeline().try_map(str::parse).keyed(|time| *time).boxed();
    /// assert_eq!(merge([hall, yard]).try_collect::<Vec<i32>>().await?, [1, 2, 3, 4]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn boxed<'a>(self) -> Pipeline<BoxStream<'a, EventResult<K, T>>>
    where
        S: Send + 'a,
    {
        Pipeline::new(Box::pin(self.events))
    }

    /// Makes room for `capacity` records between the steps before and after this point.
    ///
    /// The steps before it run in a task of their own, so they can go on while the reader is busy.
    /// When the buffer is full they wait. A `CompleteTo` takes the room of one record.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use futures::TryStreamExt;
    /// use futures::future::BoxFuture;
    /// use potok::prelude::*;
    ///
    /// /// Runs each task on a thread of its own.
    /// struct Threads;
    ///
    /// impl Runtime for Threads {
    ///     fn spawn(&self, task: BoxFuture<'static, ()>) {
    ///         std::thread::spawn(|| futures::executor::block_on(task));
    ///     }
    ///
    ///     fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
    ///         let (wake, sleep) = futures::channel::oneshot::channel();
    ///         std::thread::spawn(move || {
    ///             std::thread::sleep(duration);
    ///             let _ = wake.send(());
    ///         });
    ///         Box::pin(async {
    ///             let _ = sleep.await;
    ///         })
    ///     }
    /// }
    ///
    /// # futures::executor::block_on(async {
    /// let numbers = futures::stream::iter(1..=4).pipeline();
    /// let squares = numbers.map(|n| n * n).buffer_on(2, Threads);
    /// assert_eq!(squares.try_collect::<Vec<_>>().await?, [1, 4, 9, 16]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn buffer_on(
        self,
        capacity: usize,
        runtime: impl Runtime,
    ) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        assert!(capacity > 0, "a buffer needs room for at least one record");
        Pipeline::new(Buffer::new(
            self.events,
            capacity,
            runtime,
            Step::here("buffer"),
        ))
    }

    /// [`buffer_on`](Self::buffer_on) the Tokio runtime from which the pipeline is read.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), potok::Error> {
    /// let numbers = futures::stream::iter(1..=4).pipeline();
    /// let squares = numbers.map(|n| n * n).buffer(2).map(|n| n + 1);
    /// assert_eq!(squares.try_collect::<Vec<_>>().await?, [2, 5, 10, 17]);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0, and when the pipeline is first read outside a Tokio runtime.
    #[cfg(feature = "tokio")]
    #[track_caller]
    pub fn buffer(self, capacity: usize) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        self.buffer_on(capacity, crate::runtime::TokioRuntime)
    }

    /// Runs the pipeline and gives each result to a function.
    ///
    /// It completes when the stream ends, and returns the error if there was one. If the stream
    /// always has a result ready, it still lets other tasks run now and then.
    ///
    /// ```
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let mut seen = Vec::new();
    /// let numbers = futures::stream::iter([1, 2, 3]).pipeline();
    /// numbers.map(|n| n * 10).sink(|n| seen.push(n)).await?;
    /// assert_eq!(seen, [10, 20, 30]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub async fn sink(mut self, mut f: impl FnMut(T)) -> Result<(), Error> {
        poll_fn(|cx| {
            // A `Turn` would do the same, but this loop is measurably faster.
            for _ in 0..LIMIT {
                match ready!(self.poll_record(cx)) {
                    Some(Ok(value)) => f(value),
                    Some(Err(error)) => return Poll::Ready(Err(error)),
                    None => return Poll::Ready(Ok(())),
                }
            }
            give_way(cx)
        })
        .await
    }

    /// Reads the records together with their keys and the `CompleteTo` signals between them.
    ///
    /// [`try_from_events`] is the way back into a pipeline.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let door = futures::stream::iter([Event::Record(3, "open"), Event::CompleteTo(60)]);
    /// let mut events = potok::from_events(door).into_events();
    /// assert_eq!(events.try_next().await?, Some(Event::Record(3, "open")));
    /// // Nothing else happened up to and including minute 60.
    /// assert_eq!(events.try_next().await?, Some(Event::CompleteTo(60)));
    /// assert_eq!(events.try_next().await?, None);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn into_events(self) -> impl Stream<Item = EventResult<K, T>> + Unpin {
        Events(self)
    }

    /// The common form of all steps that turn a record into at most one other.
    fn each<U>(
        self,
        f: impl FnMut(T) -> Result<Option<U>, Error>,
    ) -> Pipeline<impl Stream<Item = EventResult<K, U>> + Unpin> {
        Pipeline::new(Each {
            source: self.events,
            f,
            turn: Turn::default(),
        })
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
    /// The records of both streams in the order of their keys. For equal keys, those of `self` go
    /// first.
    ///
    /// The result does not depend on which input is faster. A record goes on only when no earlier
    /// one can come from the other input, so a quiet input holds the other one back. It should
    /// send [`Event::CompleteTo`] now and then, see [`from_events`].
    ///
    /// A signal and an error take their place by time as well. If a step failed at a record, the
    /// error comes where that record would, after the earlier records of the other input. An error
    /// that belongs to no record, such as a lost connection, comes directly after the last item of
    /// its input.
    ///
    /// For a list of streams use [`merge`](crate::merge()).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let hall = futures::stream::iter([(1, "hall"), (4, "hall")]).keyed(|r| r.0);
    /// let yard = futures::stream::iter([(1, "yard"), (3, "yard")]).keyed(|r| r.0);
    /// let both: Vec<_> = hall.merge(yard).try_collect().await?;
    /// assert_eq!(both, [(1, "hall"), (1, "yard"), (3, "yard"), (4, "hall")]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn merge<R>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Stream<Item = EventResult<K, T>> + Unpin>
    where
        R: Stream<Item = EventResult<K, T>> + Unpin,
    {
        Pipeline::new(Merge::new(self.events, other.events))
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
{
    /// The next record, for an operator that reads this pipeline as its input.
    ///
    /// It counts only the signals that it skips. A count of the records would add pauses, and at
    /// each of them the operator would go on with its other input.
    pub(crate) fn poll_record(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, Error>>> {
        loop {
            return Poll::Ready(match ready!(self.events.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(_, value))) => Some(Ok(value)),
                Some(Ok(Event::CompleteTo(_))) => {
                    ready!(self.turn.poll_go_on(cx));
                    continue;
                }
                Some(Err(error)) => Some(Err(error)),
                None => None,
            });
        }
    }

    /// [`poll_record`](Self::poll_record) as a stream.
    fn records(mut self) -> impl Stream<Item = Result<T, Error>> + Unpin {
        stream::poll_fn(move |cx| self.poll_record(cx))
    }
}

/// This is how a program reads the results. Every read counts, so a loop around a source that is
/// always ready gives way too.
impl<S, K, T> Stream for Pipeline<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
{
    type Item = Result<T, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Before the record is taken, or it would be lost.
        ready!(self.turn.poll_go_on(cx));
        self.poll_record(cx)
    }
}

/// The records and signals of a pipeline. Every read counts here too.
struct Events<S>(Pipeline<S>);

impl<S, K, T> Stream for Events<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        ready!(self.0.turn.poll_go_on(cx));
        self.0.events.poll_next_unpin(cx)
    }
}

/// The input of a pipeline: a stream whose items have no key yet.
pub struct Input<S>(Pin<Box<S>>);

impl<S: Stream> Stream for Input<S> {
    type Item = EventResult<Unkeyed, S::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let value = ready!(self.0.as_mut().poll_next(cx));
        Poll::Ready(value.map(|value| Ok(Event::Record(Unkeyed, value))))
    }
}

/// Drops its source at the end or at the first error, and sends nothing after that.
///
/// Every step reads its input through this, so no step has to handle a source that is already
/// finished, and the tasks of a finished source stop at once.
pub(crate) struct Fused<S>(Option<S>);

impl<S> Fused<S> {
    pub(crate) fn new(source: S) -> Self {
        Self(Some(source))
    }
}

impl<S, E> Stream for Fused<S>
where
    S: Stream<Item = Result<E, Error>> + Unpin,
{
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(source) = &mut self.0 else {
            return Poll::Ready(None);
        };
        let item = ready!(source.poll_next_unpin(cx));
        if !matches!(item, Some(Ok(_))) {
            self.0 = None;
        }
        Poll::Ready(item)
    }
}

struct Each<S, F> {
    source: Fused<S>,
    f: F,
    turn: Turn,
}

impl<S: Unpin, F> Unpin for Each<S, F> {}

impl<S, F, K, T, U> Stream for Each<S, F>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    F: FnMut(T) -> Result<Option<U>, Error>,
    K: Key,
{
    type Item = EventResult<K, U>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            return Poll::Ready(match ready!(self.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => match (self.f)(value) {
                    Ok(Some(value)) => Some(Ok(Event::Record(key, value))),
                    Ok(None) => {
                        ready!(self.turn.poll_go_on(cx));
                        continue;
                    }
                    Err(error) => Some(Err(error.at_key(&key))),
                },
                Some(Ok(Event::CompleteTo(key))) => Some(Ok(Event::CompleteTo(key))),
                Some(Err(error)) => Some(Err(error)),
                None => None,
            });
        }
    }
}

struct Flatten<S, K, T: IntoIterator> {
    source: Fused<S>,
    items: Option<(K, T::IntoIter)>,
    turn: Turn,
}

impl<S: Unpin, K, T: IntoIterator> Unpin for Flatten<S, K, T> {}

impl<S, K, T> Stream for Flatten<S, K, T>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Key,
    T: IntoIterator,
{
    type Item = EventResult<K, T::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some((key, items)) = &mut self.items {
                if let Some(item) = items.next() {
                    return Poll::Ready(Some(Ok(Event::Record(key.clone(), item))));
                }
                self.items = None;
                ready!(self.turn.poll_go_on(cx));
            }
            match ready!(self.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => self.items = Some((key, value.into_iter())),
                Some(Ok(Event::CompleteTo(key))) => {
                    return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                }
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => return Poll::Ready(None),
            }
        }
    }
}

/// Checks that the keys of an input never go back.
struct InOrder<S, K> {
    source: Fused<S>,
    step: Step,
    last: Option<K>,
    complete: Option<K>,
}

impl<S, K> InOrder<S, K> {
    fn new(source: Fused<S>, step: Step) -> Self {
        Self {
            source,
            step,
            last: None,
            complete: None,
        }
    }
}

impl<S: Unpin, K> Unpin for InOrder<S, K> {}

impl<S, K, T> Stream for InOrder<S, K>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let event = match ready!(this.source.poll_next_unpin(cx)) {
            Some(Ok(event)) => event,
            other => return Poll::Ready(other),
        };
        let (kind, limit, key) = match &event {
            Event::Record(key, _) if this.complete.as_ref().is_some_and(|c| key <= c) => {
                (ErrorKind::AlreadyComplete, &this.complete, key)
            }
            Event::Record(key, _) if this.last.as_ref().is_some_and(|last| key < last) => {
                (ErrorKind::BackInTime, &this.last, key)
            }
            Event::Record(key, _) => {
                this.last = Some(key.clone());
                return Poll::Ready(Some(Ok(event)));
            }
            Event::CompleteTo(key) => {
                if this.complete.as_ref().is_none_or(|complete| complete < key) {
                    this.complete = Some(key.clone());
                }
                return Poll::Ready(Some(Ok(event)));
            }
        };
        let limit = limit.as_ref().and_then(Key::describe);
        let error = Error::out_of_order(kind, this.step, limit).at_key(key);
        Poll::Ready(Some(Err(error)))
    }
}
