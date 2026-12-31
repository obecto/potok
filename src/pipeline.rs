use std::any::Any;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures_core::Stream;
use futures_util::{StreamExt, TryStreamExt};

use crate::buffer::Buffer;
use crate::chunks::{Chunks, push_last};
use crate::combine::{CombineLatest, Union, WithLatestFrom};
use crate::error::{BoxError, Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key, Unkeyed};
use crate::graph::{Graph, Handle};
use crate::join::JoinAsOf;
use crate::merge::Merge;
use crate::runtime::Runtime;
use crate::sort::Sorted;
use crate::time::Time;
use crate::turn::{LIMIT, Turn, give_way};
use crate::watch::{Source, Steps, Watch, at_most, behind};

/// A stream with the operators of potok.
///
/// It comes from [`IntoPipeline`] or [`from_events`]. Every operator takes it and returns a new
/// one.
///
/// To read the results, use it as a [`futures::Stream`](Stream) or call [`sink`](Self::sink). Each
/// item is a `Result`: the first error ends the stream, after all the results before it.
///
/// A pipeline does nothing until it is read, and stops when it is dropped. Only
/// [`live_buffer`](Self::live_buffer_on) starts when it is built. A pipeline lets other tasks run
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
#[must_use = "a pipeline gives its results only when it is read"]
pub struct Pipeline<S> {
    events: Fused<S>,
    turn: Turn,
}

/// Turns any [`futures::Stream`](Stream) into the input of a pipeline.
pub trait IntoPipeline: Stream + Sized {
    /// Starts a pipeline whose records have no time.
    #[track_caller]
    fn pipeline(self) -> Pipeline<Input<Self>> {
        Pipeline::new(Input {
            source: Box::pin(self),
            step: Step::here("pipeline"),
        })
    }

    /// Starts a pipeline and names the time of its records. See [`Pipeline::keyed`].
    #[track_caller]
    fn keyed<K: Ord + Key>(
        self,
        key: impl FnMut(&Self::Item) -> K,
    ) -> Pipeline<impl Source<Key = K, Record = Self::Item>> {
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
pub fn from_events<S, K, T>(events: S) -> Pipeline<impl Source<Key = K, Record = T> + use<S, K, T>>
where
    S: Stream<Item = Event<K, T>>,
    K: Ord + Key,
{
    Pipeline::new(InOrder::new(
        Fused::new(Outside(Box::pin(events).map(Ok))),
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
) -> Pipeline<impl Source<Key = K, Record = T> + use<S, K, T, E>>
where
    S: Stream<Item = Result<Event<K, T>, E>>,
    K: Ord + Key,
    E: Into<BoxError>,
{
    let step = Step::here("try_from_events");
    let events = Box::pin(events).map_err(move |error| Error::step_failed(step, error.into()));
    Pipeline::new(InOrder::new(Fused::new(Outside(events)), step))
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

    /// Changes the last step. A pipeline that has already ended has no step left, and stays at its
    /// end.
    pub(crate) fn replace<R>(self, change: impl FnOnce(S) -> R) -> Pipeline<R> {
        Pipeline {
            events: self.events.replace(change),
            turn: self.turn,
        }
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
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
    #[track_caller]
    pub fn map<U>(self, mut f: impl FnMut(T) -> U) -> Pipeline<impl Source<Key = K, Record = U>> {
        self.each(Step::here("map"), move |_, value| Ok(Some(f(value))))
    }

    /// Changes each record with a function that can fail. The first error ends the stream, unless
    /// [`on_error`](Pipeline::on_error) comes directly after this step.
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
    pub fn try_map<U, E, F>(self, f: F) -> Pipeline<TryMap<S, F>>
    where
        F: FnMut(T) -> Result<U, E>,
        E: Into<BoxError>,
    {
        Pipeline::new(TryMap {
            source: self.events,
            f,
            step: Step::here("try_map"),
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
    #[track_caller]
    pub fn filter(
        self,
        mut f: impl FnMut(&T) -> bool,
    ) -> Pipeline<impl Source<Key = K, Record = T>> {
        self.each(Step::here("filter"), move |_, value| {
            Ok(f(&value).then_some(value))
        })
    }

    /// Changes each record, and leaves out those for which the function returns `None`.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let lines = futures::stream::iter(["19", "no signal", "26"]).pipeline();
    /// let celsius = lines.filter_map(|line| line.parse::<i32>().ok());
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [19, 26]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn filter_map<U>(
        self,
        mut f: impl FnMut(T) -> Option<U>,
    ) -> Pipeline<impl Source<Key = K, Record = U>> {
        self.each(Step::here("filter_map"), move |_, value| Ok(f(value)))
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
    #[track_caller]
    pub fn accumulate<A: Clone>(
        self,
        mut state: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Source<Key = K, Record = A>> {
        self.each(Step::here("accumulate"), move |_, value| {
            f(&mut state, value);
            Ok(Some(state.clone()))
        })
    }

    /// Puts every `size` records into a list. The last one can be shorter.
    ///
    /// A chunk has the key of its last record. If the input fails, the unfinished chunk does not come
    /// out.
    ///
    /// A [`CompleteTo`](Event::CompleteTo) that comes while a chunk is filling waits for the next
    /// record or the end of the input, because the chunk may not come after its time was declared
    /// complete. If the input fails first, the signal does not come out either.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([20, 22, 21, 25, 24]).pipeline();
    /// let pairs = readings.chunks(2);
    /// assert_eq!(pairs.try_collect::<Vec<_>>().await?, [vec![20, 22], vec![21, 25], vec![24]]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn chunks(self, size: usize) -> Pipeline<impl Source<Key = K, Record = Vec<T>>> {
        assert!(size > 0, "a chunk needs room for at least one record");
        Pipeline::new(Chunks::new(self.events, size, Step::here("chunks")))
    }

    /// The last `size` records, each time a new one comes.
    ///
    /// The first result comes when there are so many. The step remembers the records and makes a copy
    /// of them for each result.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([20, 23, 26, 20]).pipeline();
    /// let smooth = readings.sliding(3).map(|last| last.iter().sum::<i32>() / 3);
    /// assert_eq!(smooth.try_collect::<Vec<_>>().await?, [23, 23]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn sliding(self, size: usize) -> Pipeline<impl Source<Key = K, Record = Vec<T>>>
    where
        T: Clone,
    {
        assert!(size > 0, "`sliding` needs at least one record");
        let mut last = Vec::new();
        self.each(Step::here("sliding"), move |_, value| {
            Ok(push_last(&mut last, size, value))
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
    #[track_caller]
    pub fn flatten(self) -> Pipeline<impl Source<Key = K, Record = T::Item>>
    where
        T: IntoIterator,
    {
        Pipeline::new(Flatten {
            source: self.events,
            items: None,
            turn: Turn::default(),
            step: Step::here("flatten"),
        })
    }

    /// Splits the stream into branches and brings them together again.
    ///
    /// The closure gets a [`Handle`] to the input. Each step on a handle gives a new handle, and
    /// any handle can be used more than once. The one that the closure returns is the output. Only
    /// [`group_by`](Handle::group_by) gives something else: a [`GroupHandle`](crate::GroupHandle),
    /// which can be used once.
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
    /// use potok::{Key, prelude::*};
    ///
    /// fn smooth<K: Key>(value: Handle<'_, K, f64>, weight: f64) -> Handle<'_, K, f64> {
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
    pub fn graph<U, M>(
        self,
        build: impl for<'g> FnOnce(Handle<'g, K, T>) -> Handle<'g, K, U, M>,
    ) -> Pipeline<impl Source<Key = K, Record = U>>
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
    #[track_caller]
    pub fn combine_latest<R, K2, U>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Source<Key = Unkeyed, Record = (T, U)>>
    where
        R: Source<Key = K2, Record = U>,
        T: Clone,
        U: Clone,
    {
        Pipeline::new(CombineLatest::new(
            self,
            other,
            Step::here("combine_latest"),
        ))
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
    #[track_caller]
    pub fn with_latest_from<R, K2, U>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Source<Key = K, Record = (T, U)>>
    where
        R: Source<Key = K2, Record = U>,
        U: Clone,
    {
        Pipeline::new(WithLatestFrom::new(
            self.events,
            other,
            Step::here("with_latest_from"),
        ))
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
    #[track_caller]
    pub fn union<R, K2>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Source<Key = Unkeyed, Record = T>>
    where
        R: Source<Key = K2, Record = T>,
    {
        Pipeline::new(Union::new(self, other, Step::here("union")))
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
        key: impl FnMut(&T) -> K2,
    ) -> Pipeline<impl Source<Key = K2, Record = T>> {
        let records = Records(self);
        Pipeline::new(InOrder::new(
            Fused::new(Keyed { records, key }),
            Step::here("keyed"),
        ))
    }

    /// Names the time of each record, for an input that is slightly out of order, and sorts by it.
    ///
    /// It is used in place of [`keyed`](Self::keyed). A record is held until one has come whose key
    /// is later by `distance`, or until the input ends. Records with equal keys stay in the order in
    /// which they came.
    ///
    /// These end the stream with an error, after all records that are still held:
    ///
    /// - A record that is late by more than `distance`, compared with the latest key so far, unless
    ///   [`on_late`](Pipeline::on_late) receives it.
    /// - A record that would have to be held when `capacity` others already are.
    /// - An error of the input.
    ///
    /// A `CompleteTo` before this step speaks about the old key and goes no further. So the last
    /// records of an input that becomes quiet are held until the next one comes. An input that knows
    /// when a time is complete can use [`sort_events`](Self::sort_events).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = [(1, 20), (4, 23), (2, 21), (6, 25), (3, 22)];
    /// let readings = futures::stream::iter(readings).pipeline();
    /// let sorted = readings.sort_by_time(|(minute, _): &(u64, i32)| *minute, 3, 100);
    /// let celsius = sorted.map(|(_, celsius)| celsius);
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [20, 21, 22, 23, 25]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// The type of the distance follows from the type of the key, so that one must be known. If the
    /// keys are bare numbers, name it, here with `1_u64`:
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let times = futures::stream::iter([1_u64, 4, 2]).pipeline();
    /// let sorted = times.sort_by_time(|time| *time, 3, 100);
    /// assert_eq!(sorted.try_collect::<Vec<_>>().await?, [1, 2, 4]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn sort_by_time<K2: Time>(
        self,
        key: impl FnMut(&T) -> K2,
        distance: K2::Distance,
        capacity: usize,
    ) -> Pipeline<Sorted<impl Source<Key = K2, Record = T>, K2, T>> {
        assert!(capacity > 0, "sorting needs room for at least one record");
        let records = Records(self);
        let step = Step::here("sort_by_time");
        let source = Fused::new(Keyed { records, key });
        Pipeline::new(Sorted::new(source, distance, capacity, step))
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
    pub fn named(self, name: impl Into<String>) -> Pipeline<impl Source<Key = K, Record = T>> {
        Pipeline::new(Named {
            source: self.events,
            name: name.into(),
        })
    }

    /// Gives pipelines that are built differently one common type, for a list or a field.
    ///
    /// Each record then costs an indirect call. For a pipeline that borrows nothing, the type is
    /// `Pipeline<Boxed<'static, K, T>>`.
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
    pub fn boxed<'a>(self) -> Pipeline<Boxed<'a, K, T>>
    where
        S: Send + 'a,
    {
        Pipeline::new(Boxed(Box::new(self.events)))
    }

    /// Makes room for `capacity` records between the steps before and after this point.
    ///
    /// The steps before it run in a task of their own, so they can go on while the reader is busy.
    /// When the buffer is full they wait. A `CompleteTo` takes the room of one record.
    ///
    /// ```
    /// use std::time::{Duration, Instant};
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
    ///
    ///     fn now(&self) -> Instant {
    ///         Instant::now()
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
    ) -> Pipeline<impl Source<Key = K, Record = T>>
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
    pub fn buffer(self, capacity: usize) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        self.buffer_on(capacity, crate::runtime::TokioRuntime)
    }

    /// A buffer for an input that does not wait. It ends with an error if a record finds no room for
    /// longer than `max_wait`.
    ///
    /// It has room for `capacity` records. **It collects from the moment it is built**, even if nobody
    /// reads yet, and the steps before it start with it. Dropping it stops them, also before the first
    /// read.
    ///
    /// The time counts from the moment a record waits because the buffer is full, until there is room
    /// for it. A `CompleteTo` takes the room of one record and waits like one. The end of the input
    /// and its own error may wait for any time, because nothing comes after them. With a `max_wait` of
    /// 0, the first record that finds no room is an error.
    ///
    /// The error is of the kind [`WaitedTooLong`](crate::ErrorKind::WaitedTooLong). It has the key of
    /// the record that found no room, which is where the gap begins. The stream first gives the
    /// records that were accepted, and then the error. [`watch`](Self::watch) shows it
    /// [at once](crate::BufferState::error). In a [`merge`](Self::merge), the error has the place of a
    /// record with this key, also if it was a `CompleteTo`, which itself would come out after the
    /// records of that time.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use futures::TryStreamExt;
    /// use potok::{ErrorKind, prelude::*};
    ///
    /// # #[cfg(feature = "tokio")]
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), potok::Error> {
    /// # let runtime = potok::TokioRuntime;
    /// let sensor = futures::stream::iter(1..).keyed(|time| *time);
    /// let mut live = sensor.live_buffer_on(2, Duration::from_secs(5), runtime);
    ///
    /// // The program is busy for too long.
    /// runtime.sleep(Duration::from_secs(60)).await;
    /// assert_eq!(live.try_next().await?, Some(1));
    /// assert_eq!(live.try_next().await?, Some(2));
    /// let error = live.try_next().await.unwrap_err();
    /// assert_eq!(error.kind(), ErrorKind::WaitedTooLong);
    /// assert_eq!(error.key(), Some("3"));
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "tokio"))]
    /// # fn main() {}
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn live_buffer_on(
        self,
        capacity: usize,
        max_wait: Duration,
        runtime: impl Runtime,
    ) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        assert!(capacity > 0, "a buffer needs room for at least one record");
        Pipeline::new(Buffer::live(
            self.events,
            capacity,
            max_wait,
            runtime,
            Step::here("live_buffer"),
        ))
    }

    /// [`live_buffer_on`](Self::live_buffer_on) the Tokio runtime in which it is built.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), potok::Error> {
    /// let sensor = futures::stream::iter([20.5, 21.0]).pipeline();
    /// let live = sensor.live_buffer(1000, Duration::from_secs(5));
    /// assert_eq!(live.try_collect::<Vec<_>>().await?, [20.5, 21.0]);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0, and when it is built outside a Tokio runtime.
    /// If the timers of that runtime are not enabled, the first wait for room stops the task, and the
    /// stream ends with [`TaskStopped`](crate::ErrorKind::TaskStopped).
    #[cfg(feature = "tokio")]
    #[track_caller]
    pub fn live_buffer(
        self,
        capacity: usize,
        max_wait: Duration,
    ) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        self.live_buffer_on(capacity, max_wait, crate::runtime::TokioRuntime)
    }

    /// Gives a handle that shows from another task how full the buffers are while the pipeline runs.
    ///
    /// It shows the steps up to this one. Ask for it before the first read, because an input that
    /// has ended is not there any more. What a function in [`stream`](crate::stream()) reads is not
    /// visible, nor is what comes before [`into_events`](Self::into_events). Watch those pipelines
    /// separately.
    ///
    /// The watcher clones the last key of a buffer while the buffer is locked. So the `Clone` of a
    /// [`Key`] must not use the pipeline or its watcher, and should be cheap.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # #[cfg(feature = "tokio")]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), potok::Error> {
    /// let mut readings = futures::stream::iter(1..).keyed(|time| *time).buffer(3);
    /// let watch = readings.watch();
    ///
    /// readings.try_next().await?;
    /// readings.try_next().await?;
    /// // Another task would do this now and then.
    /// for step in watch.steps() {
    ///     if let Some(buffer) = step.buffer {
    ///         println!("{}: {} of {}", step.step, buffer.filled, buffer.capacity);
    /// #       assert_eq!(buffer.capacity, 3);
    /// #       assert_eq!(buffer.last_key.as_deref(), Some("1"));
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "tokio"))]
    /// # fn main() {}
    /// ```
    pub fn watch(&self) -> Watch {
        Watch::new(&self.events)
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
    pub(crate) fn each<U>(
        self,
        step: Step,
        f: impl FnMut(&K, T) -> Result<Option<U>, Error>,
    ) -> Pipeline<impl Source<Key = K, Record = U>> {
        Pipeline::new(Each {
            source: self.events,
            f,
            turn: Turn::default(),
            step,
        })
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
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
    #[track_caller]
    pub fn merge<R>(self, other: Pipeline<R>) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        R: Source<Key = K, Record = T>,
    {
        Pipeline::new(Merge::new(self.events, other.events, Step::here("merge")))
    }

    /// Each record of this stream with the latest value that the other one has up to the same time.
    ///
    /// The result does not depend on which input is faster. If several values of the other stream
    /// have the same time, the last one counts. So a record waits until the other stream is
    /// complete up to its time: until a later record, [`Event::CompleteTo`] or the end. A quiet
    /// input should send this signal now and then, see [`from_events`].
    ///
    /// Records of this stream that come before the first value of the other one are skipped. When
    /// the other stream ends, its last value stays in use. The result has the keys and the signals
    /// of this stream and ends with it.
    ///
    /// Only the records of this stream wait for the other one. An error of the other stream comes
    /// out with the first record of this one at or after the time of the failure, so not while this
    /// stream is quiet. If the other stream ends without a value, the result ends at the first
    /// record of this one whose time was not already complete there.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// // The minute, and the degrees or the percent.
    /// let celsius = futures::stream::iter([(1, 20), (4, 21), (9, 23)]).keyed(|r| r.0);
    /// let humidity = futures::stream::iter([(2, 40), (4, 45), (7, 50)]).keyed(|r| r.0);
    /// let both = celsius.map(|r| r.1).join_as_of(humidity.map(|r| r.1));
    /// assert_eq!(both.try_collect::<Vec<_>>().await?, [(21, 45), (23, 50)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// To use only values from before the time of the record, give the other stream a key that is
    /// later by the smallest step of its time type:
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([(4, 21), (5, 22)]).keyed(|r| r.0);
    /// let humidity = futures::stream::iter([(3, 40), (4, 45)]).keyed(|r| r.0 + 1);
    /// let both = celsius.map(|r| r.1).join_as_of(humidity.map(|r| r.1));
    /// assert_eq!(both.try_collect::<Vec<_>>().await?, [(21, 40), (22, 45)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn join_as_of<R, U>(
        self,
        other: Pipeline<R>,
    ) -> Pipeline<impl Source<Key = K, Record = (T, U)>>
    where
        R: Source<Key = K, Record = U>,
        U: Clone,
    {
        Pipeline::new(JoinAsOf::new(
            self.events,
            other.events,
            Step::here("join_as_of"),
        ))
    }
}

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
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

    pub(crate) fn list(&self, steps: &mut Steps) {
        self.events.list(steps);
    }
}

/// This is how a program reads the results. Every read counts, so a loop around a source that is
/// always ready gives way too.
impl<S, K, T> Stream for Pipeline<S>
where
    S: Source<Key = K, Record = T>,
{
    type Item = Result<T, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Before the record is taken, or it would be lost.
        ready!(self.turn.poll_go_on(cx));
        self.poll_record(cx)
    }
}

/// [`Pipeline::poll_record`] as a stream, for an operator that needs one.
pub(crate) struct Records<S>(pub(crate) Pipeline<S>);

impl<S: Source> Stream for Records<S> {
    type Item = Result<S::Record, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_record(cx)
    }
}

/// The records and signals of a pipeline. Every read counts here too.
struct Events<S>(Pipeline<S>);

impl<S, K, T> Stream for Events<S>
where
    S: Source<Key = K, Record = T>,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        ready!(self.0.turn.poll_go_on(cx));
        self.0.events.poll_next_unpin(cx)
    }
}

/// The input of a pipeline: a stream whose items have no key yet.
pub struct Input<S> {
    source: Pin<Box<S>>,
    step: Step,
}

impl<S: Stream> Stream for Input<S> {
    type Item = EventResult<Unkeyed, S::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let value = ready!(self.source.as_mut().poll_next(cx));
        Poll::Ready(value.map(|value| Ok(Event::Record(Unkeyed, value))))
    }
}

impl<S: Stream> Source for Input<S> {
    type Key = Unkeyed;
    type Record = S::Item;

    fn list(&self, steps: &mut Steps) {
        steps.add(self.step);
    }
}

/// The events of a stream that does not come from potok. The step that checks their order stands for
/// both in a list of the steps.
struct Outside<S>(S);

impl<S: Stream + Unpin> Stream for Outside<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

impl<S, K, T> Source for Outside<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, _: &mut Steps) {}
}

/// The stream of [`Pipeline::boxed`].
pub struct Boxed<'a, K, T>(Box<Hidden<'a, K, T>>);

type Hidden<'a, K, T> = dyn Source<Key = K, Record = T, Item = EventResult<K, T>> + Send + 'a;

impl<K: Key, T> Stream for Boxed<'_, K, T> {
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

impl<K: Key, T> Source for Boxed<'_, K, T> {
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.0.list(steps);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.0.last_time(limit)
    }
}

/// Drops its source at the end or at the first error, and sends nothing after that.
///
/// Every step reads its input through this, so no step has to handle a source that is already
/// finished, and the tasks of a finished source stop at once.
pub(crate) enum Fused<S> {
    Open(S),
    /// What is left of the source: the [last time](Source::last_time) of its input. It is a key of
    /// the source, but naming that type here would need a bound on every type that holds a source.
    Ended(Option<Box<dyn Any + Send + Sync>>),
}

impl<S> Fused<S> {
    pub(crate) fn new(source: S) -> Self {
        Self::Open(source)
    }

    fn replace<R>(self, change: impl FnOnce(S) -> R) -> Fused<R> {
        match self {
            Self::Open(source) => Fused::Open(change(source)),
            Self::Ended(last) => Fused::Ended(last),
        }
    }
}

impl<S: Source> Fused<S> {
    /// Drops the source at the item that has just come from it, or before the first one. The stream
    /// has ended then, although its input may go on. `last` is the key of the item. A step that has
    /// asked for more since then needs a [`Noted`] source.
    pub(crate) fn close_at(&mut self, last: Option<&S::Key>) {
        let last = last.and_then(|last| self.last_time(Some(last)));
        *self = Self::ended(last.cloned());
    }

    fn ended(last: Option<S::Key>) -> Self {
        Self::Ended(last.map(|last| Box::new(last) as _))
    }
}

impl<S: Source> Stream for Fused<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Self::Open(source) = &mut *self else {
            return Poll::Ready(None);
        };
        // Records go on as they are. Unwrapping and rebuilding them, or keeping the item while the
        // source is dropped, can make the compiler copy every one of them.
        match source.poll_next_unpin(cx) {
            Poll::Ready(None) => {
                let last = source.last_time(None).cloned();
                *self = Self::ended(last);
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error))) => {
                // While the error waits in a merge, the other input goes on, and this time counts.
                let last = source.last_time(None).cloned();
                *self = Self::ended(last);
                Poll::Ready(Some(Err(error)))
            }
            item => item,
        }
    }
}

impl<S: Source> Source for Fused<S> {
    type Key = S::Key;
    type Record = S::Record;

    fn list(&self, steps: &mut Steps) {
        if let Self::Open(source) = self {
            source.list(steps);
        }
    }

    fn last_time<'a>(&'a self, limit: Option<&'a S::Key>) -> Option<&'a S::Key> {
        match self {
            Self::Open(source) => source.last_time(limit),
            Self::Ended(last) => {
                let last = last.as_ref()?.downcast_ref()?;
                Some(at_most(last, limit))
            }
        }
    }
}

/// A source for a step that has to know how far the input had come with the last item, also after it
/// has asked for the next one.
///
/// By then the source can have read and left out others. How many depends on the speed, so it must not
/// be asked any more. This one notes the answer with every item.
pub(crate) struct Noted<S, K> {
    source: Fused<S>,
    /// The time of the last item, if that is earlier than its key.
    behind: Option<K>,
}

impl<S: Source> Noted<S, S::Key> {
    pub(crate) fn new(source: Fused<S>) -> Self {
        Self {
            source,
            behind: None,
        }
    }

    /// How far the input had come with the last item. `last` is the latest key so far.
    pub(crate) fn given<'a>(&'a self, last: &'a S::Key) -> &'a S::Key {
        self.behind.as_ref().unwrap_or(last)
    }

    /// Drops the source. The stream has ended then with its last item, although its input may go on.
    pub(crate) fn close_at(&mut self, last: Option<&S::Key>) {
        let last = last.map(|last| self.given(last).clone());
        self.source = Fused::ended(last);
    }
}

impl<S: Unpin, K> Unpin for Noted<S, K> {}

impl<S: Source> Stream for Noted<S, S::Key> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // It goes on as it is, like in `Fused`.
        let item = self.source.poll_next_unpin(cx);
        if let Poll::Ready(Some(Ok(Event::Record(key, _) | Event::CompleteTo(key)))) = &item {
            // After a key that the input never came to, no signal is older than that key.
            self.behind = behind(&self.source, key);
        }
        item
    }
}

impl<S: Source> Source for Noted<S, S::Key> {
    type Key = S::Key;
    type Record = S::Record;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a S::Key>) -> Option<&'a S::Key> {
        self.source.last_time(limit)
    }
}

/// Puts a name on the errors that have none.
struct Named<S> {
    source: Fused<S>,
    name: String,
}

impl<S: Source> Stream for Named<S> {
    type Item = EventResult<S::Key, S::Record>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = ready!(self.source.poll_next_unpin(cx));
        Poll::Ready(item.map(|item| item.map_err(|error| error.name_input(&self.name))))
    }
}

impl<S: Source> Source for Named<S> {
    type Key = S::Key;
    type Record = S::Record;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a S::Key>) -> Option<&'a S::Key> {
        self.source.last_time(limit)
    }
}

struct Each<S, F> {
    source: Fused<S>,
    f: F,
    turn: Turn,
    step: Step,
}

impl<S: Unpin, F> Unpin for Each<S, F> {}

impl<S, F, K, T, U> Stream for Each<S, F>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(&K, T) -> Result<Option<U>, Error>,
    K: Key,
{
    type Item = EventResult<K, U>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            return Poll::Ready(match ready!(self.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => match (self.f)(&key, value) {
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

impl<S, F, K, T, U> Source for Each<S, F>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(&K, T) -> Result<Option<U>, Error>,
    K: Key,
{
    type Key = K;
    type Record = U;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}

/// The stream of [`Pipeline::try_map`].
pub struct TryMap<S, F> {
    source: Fused<S>,
    f: F,
    step: Step,
}

impl<S, F, K, T, U, E> Pipeline<TryMap<S, F>>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(T) -> Result<U, E>,
    K: Key,
    E: Into<BoxError>,
{
    /// Decides what happens when the function of the [`try_map`](Self::try_map) directly before
    /// fails.
    ///
    /// `g` gets the error, with the key of the record, and returns one of these:
    ///
    /// - `Ok(Some(value))` goes on with this value in place of the result. It has the key of the
    ///   record and its place in the order.
    /// - `Ok(None)` skips the record, as [`filter`](Self::filter) does. The steps before have already
    ///   handled it, so an [`accumulate`](Self::accumulate) there has counted it.
    /// - `Err(error)` ends the stream. To end it with the same error, return `Err(error.into())`.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let lines = futures::stream::iter(["20", "broken", "22"]).pipeline();
    /// let celsius = lines
    ///     .try_map(|line| line.parse::<i32>())
    ///     .on_error(|error| {
    ///         eprintln!("skipped: {error}");
    ///         Ok(None)
    ///     });
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [20, 22]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// Errors from the steps before are not handled here: they have already ended the stream. An
    /// input that can go on after a failure gives `Result`s as its records:
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([Ok(20), Err("no answer"), Ok(22)]).pipeline();
    /// let celsius = readings.try_map(|reading| reading).on_error(|_| Ok(Some(0)));
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [20, 0, 22]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// The record itself has moved into the function of `try_map`. If `g` needs it, that function
    /// can put it into its error. The cause is the [`source`](std::error::Error::source) of the
    /// error.
    ///
    /// `g` always gets an error of this step. When the function returns an [`Error`] of another
    /// pipeline, that one is the cause. Without `on_error`, the error keeps its original step and any
    /// key it already has. If it has no key, it takes the current record's key, if any.
    ///
    /// It has to come directly after the step:
    ///
    /// ```compile_fail,E0599
    /// # use potok::prelude::*;
    /// let lines = futures::stream::iter(["20", "broken"]).pipeline();
    /// let celsius = lines.try_map(|line| line.parse::<i32>()).map(|c| c + 1);
    /// let _ = celsius.on_error(|_| Ok(None));
    /// ```
    pub fn on_error(
        self,
        mut g: impl FnMut(Error) -> Result<Option<U>, BoxError>,
    ) -> Pipeline<impl Source<Key = K, Record = U>> {
        self.replace(|failing| {
            let (step, mut f) = (failing.step, failing.f);
            let f = move |key: &K, value| match f(value) {
                Ok(value) => Ok(Some(value)),
                Err(error) => {
                    let error = Error::caused_by(step, error.into()).at_key(key);
                    g(error).map_err(|error| Error::step_failed(step, error))
                }
            };
            Each {
                source: failing.source,
                f,
                turn: Turn::default(),
                step,
            }
        })
    }
}

impl<S: Unpin, F> Unpin for TryMap<S, F> {}

impl<S, F, K, T, U, E> Stream for TryMap<S, F>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(T) -> Result<U, E>,
    K: Key,
    E: Into<BoxError>,
{
    type Item = EventResult<K, U>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(match ready!(self.source.poll_next_unpin(cx)) {
            Some(Ok(Event::Record(key, value))) => Some(match (self.f)(value) {
                Ok(value) => Ok(Event::Record(key, value)),
                Err(error) => Err(Error::step_failed(self.step, error.into()).at_key(&key)),
            }),
            Some(Ok(Event::CompleteTo(key))) => Some(Ok(Event::CompleteTo(key))),
            Some(Err(error)) => Some(Err(error)),
            None => None,
        })
    }
}

impl<S, F, K, T, U, E> Source for TryMap<S, F>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(T) -> Result<U, E>,
    K: Key,
    E: Into<BoxError>,
{
    type Key = K;
    type Record = U;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}

struct Flatten<S, K, T: IntoIterator> {
    source: Fused<S>,
    items: Option<(K, T::IntoIter)>,
    turn: Turn,
    step: Step,
}

impl<S: Unpin, K, T: IntoIterator> Unpin for Flatten<S, K, T> {}

impl<S, K, T> Stream for Flatten<S, K, T>
where
    S: Source<Key = K, Record = T>,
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

impl<S, K, T> Source for Flatten<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    T: IntoIterator,
{
    type Key = K;
    type Record = T::Item;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}

/// Gives the records of a pipeline a key.
struct Keyed<S, F> {
    records: Records<S>,
    key: F,
}

impl<S: Unpin, F> Unpin for Keyed<S, F> {}

impl<S, F, K> Stream for Keyed<S, F>
where
    S: Source,
    F: FnMut(&S::Record) -> K,
{
    type Item = EventResult<K, S::Record>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = ready!(self.records.poll_next_unpin(cx));
        Poll::Ready(item.map(|item| match item {
            Ok(value) => Ok(Event::Record((self.key)(&value), value)),
            // The key of the error is not one of this stream.
            Err(error) => Err(error.without_place()),
        }))
    }
}

impl<S, F, K> Source for Keyed<S, F>
where
    S: Source,
    F: FnMut(&S::Record) -> K,
    K: Key,
{
    type Key = K;
    type Record = S::Record;

    /// The step that checks the order is the one that is called `keyed`.
    fn list(&self, steps: &mut Steps) {
        self.records.0.list(steps);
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
    S: Source<Key = K, Record = T>,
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

impl<S, K, T> Source for InOrder<S, K>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        let last = self.last.as_ref().max(self.complete.as_ref())?;
        Some(at_most(last, limit))
    }
}
