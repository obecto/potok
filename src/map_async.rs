//! Async calls that run side by side. Their results keep the order of the records.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::{Ready, ready};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::future::{Join, join};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};

use crate::chunks::keep_later;
use crate::error::{BoxError, Error, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::{Fused, Pipeline};
use crate::turn::Turn;
use crate::watch::{Source, Steps, at_most};

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
    K: Key,
{
    /// Changes each record with an async function, for example one that asks a database. Up to
    /// `count` calls run at the same time.
    ///
    /// The calls start in the order of the records, and the results come out in that order too, each
    /// as soon as it and all before it are finished. A finished result that waits for an earlier one
    /// still counts as one of the `count`, so a single slow call can hold back the start of new ones.
    ///
    /// Signals keep their place behind the records before them, and all of them go on. Up to `count` of
    /// them can wait there as well. The step then reads on only after some of them have gone on.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// async fn city_of(sensor: u32) -> &'static str {
    ///     // A real one would ask a database here.
    ///     if sensor < 10 { "Sofia" } else { "Varna" }
    /// }
    ///
    /// # futures::executor::block_on(async {
    /// let sensors = futures::stream::iter([7, 12, 8]).pipeline();
    /// let cities = sensors.map_async(|sensor| city_of(sensor), 4);
    /// assert_eq!(cities.try_collect::<Vec<_>>().await?, ["Sofia", "Varna", "Sofia"]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// The calls run in the task that reads the pipeline, so they go on only while it is read. A
    /// `buffer` after this step keeps them going while the reader is busy.
    ///
    /// A call that is still running when the stream ends early or is dropped is dropped too. What it
    /// has already done stays done. Work that it has already handed to another task or service may
    /// still finish.
    ///
    /// # Panics
    ///
    /// If `count` is 0.
    ///
    /// A panic in a call goes to the reader, or becomes an error if a `buffer` comes after this step.
    /// Drop the stream after a panic: reading on can miss a record or wait forever.
    #[track_caller]
    pub fn map_async<U, C>(
        self,
        mut f: impl FnMut(T) -> C,
        count: usize,
    ) -> Pipeline<impl Source<Key = K, Record = U>>
    where
        C: Future<Output = U>,
    {
        let f = move |value| f(value).map(Ok::<U, Infallible>);
        self.call_async(f, count, Step::here("map_async"))
    }

    /// [`map_async`](Self::map_async) with a function that can fail. The first error in the order of
    /// the records ends the stream, unless `on_error` comes directly after this step.
    ///
    /// The results before the error come out first. No call starts after a failure, and those that
    /// have already started for later records are dropped with the end of the stream.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// async fn read(sensor: u32) -> Result<i32, String> {
    ///     match sensor {
    ///         1 => Ok(20),
    ///         _ => Err(format!("sensor {sensor} does not answer")),
    ///     }
    /// }
    ///
    /// # futures::executor::block_on(async {
    /// let sensors = futures::stream::iter([1, 2]).pipeline();
    /// let mut celsius = sensors.try_map_async(|sensor| read(sensor), 4);
    ///
    /// assert_eq!(celsius.try_next().await?, Some(20));
    /// let error = celsius.try_next().await.unwrap_err();
    /// assert_eq!(error.step().operator, "try_map_async");
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If `count` is 0.
    ///
    /// A panic in a call goes to the reader, or becomes an error if a `buffer` comes after this step.
    /// Drop the stream after a panic: reading on can miss a record or wait forever.
    #[track_caller]
    pub fn try_map_async<U, E, F, C>(self, f: F, count: usize) -> Pipeline<TryMapAsync<S, K, F, C>>
    where
        F: FnMut(T) -> C,
        C: Future<Output = Result<U, E>>,
        E: Into<BoxError>,
    {
        self.call_async(f, count, Step::here("try_map_async"))
    }

    #[track_caller]
    fn call_async<F, C>(self, f: F, count: usize, step: Step) -> Pipeline<TryMapAsync<S, K, F, C>>
    where
        C: Future,
    {
        let name = step.operator;
        assert!(count > 0, "`{name}` needs room for at least one call");
        Pipeline::new(TryMapAsync {
            source: self.into_fused(),
            f,
            count,
            places: VecDeque::new(),
            records: 0,
            signals: 0,
            first: 0,
            calls: FuturesUnordered::new(),
            has_failed: false,
            error: None,
            last_time: None,
            turn: Turn::default(),
            step,
        })
    }
}

/// The stream of [`Pipeline::try_map_async`].
pub struct TryMapAsync<S, K, F, C: Future> {
    source: Fused<S>,
    f: F,
    count: usize,
    /// The records and signals inside the step, in their order.
    places: VecDeque<Place<K, C::Output>>,
    /// How many of the places are records, at most `count`.
    records: usize,
    /// How many of the places are signals, also at most `count`.
    signals: usize,
    /// The number of the first place, counted from the start of the stream.
    first: u64,
    /// The running calls, each with the number of its place.
    calls: Calls<C>,
    has_failed: bool,
    /// The error of the input. It goes on after the last place.
    error: Option<Error>,
    /// How far the input had come with the last item that went on. It has come further by now.
    last_time: Option<K>,
    turn: Turn,
    step: Step,
}

type Calls<C> = FuturesUnordered<Join<Ready<u64>, Pin<Box<C>>>>;

enum Place<K, R> {
    Record {
        key: K,
        /// How far the input had come with this record.
        time: Option<K>,
        /// `None` while the call is running.
        result: Option<R>,
    },
    Signal(K),
}

impl<S, K, F, C: Future> Unpin for TryMapAsync<S, K, F, C> {}

impl<S, K, T, U, E, F, C> TryMapAsync<S, K, F, C>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(T) -> C,
    C: Future<Output = Result<U, E>>,
    E: Into<BoxError>,
{
    /// The next item. `on_error` decides about the error of a call when its place is the first. If
    /// the stream always ends then, `goes_on` is false, and no call starts after a failure.
    fn poll_item(
        &mut self,
        cx: &mut Context<'_>,
        goes_on: bool,
        mut on_error: impl FnMut(Step, &K, E) -> Result<Option<U>, Error>,
    ) -> Poll<Option<EventResult<K, U>>> {
        loop {
            while let Poll::Ready(Some((number, result))) = self.calls.poll_next_unpin(cx) {
                self.has_failed |= result.is_err();
                match &mut self.places[(number - self.first) as usize] {
                    Place::Record { result: place, .. } => *place = Some(result),
                    Place::Signal(_) => unreachable!("only a record has a call"),
                }
            }
            match self.take_first() {
                Some(Event::CompleteTo(key)) => {
                    return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                }
                Some(Event::Record(key, result)) => {
                    match result.map(Some).or_else(|e| on_error(self.step, &key, e)) {
                        Ok(Some(value)) => return Poll::Ready(Some(Ok(Event::Record(key, value)))),
                        Ok(None) => {
                            ready!(self.turn.poll_go_on(cx));
                            continue;
                        }
                        Err(error) => return Poll::Ready(Some(Err(error.at_key(&key)))),
                    }
                }
                None => {}
            }
            let is_full = self.records == self.count || self.signals == self.count;
            if is_full || (self.has_failed && !goes_on) {
                return Poll::Pending;
            }
            if !self.places.is_empty() {
                ready!(self.turn.poll_go_on(cx));
            }
            match ready!(self.source.poll_next_unpin(cx)) {
                Some(Ok(Event::Record(key, value))) => self.start(key, value, cx),
                Some(Ok(Event::CompleteTo(key))) => {
                    self.places.push_back(Place::Signal(key));
                    self.signals += 1;
                }
                Some(Err(error)) => self.error = Some(error),
                // The input has ended. An error that ended it has waited for the last place.
                None if self.places.is_empty() => {
                    self.last_time = self.source.last_time(None).cloned();
                    return Poll::Ready(self.error.take().map(Err));
                }
                None => return Poll::Pending,
            }
        }
    }

    /// Starts the call for the next record.
    fn start(&mut self, key: K, value: T, cx: &mut Context<'_>) {
        let time = self.source.last_time(Some(&key)).cloned();
        let mut call = Box::pin((self.f)(value));
        // The first poll is here and not left to `calls`, which can put it off. A later call would
        // then start although this one fails at once.
        let result = match call.as_mut().poll(cx) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => {
                let number = self.first + self.places.len() as u64;
                self.calls.push(join(ready(number), call));
                None
            }
        };
        self.has_failed |= matches!(result, Some(Err(_)));
        self.places.push_back(Place::Record { key, time, result });
        self.records += 1;
    }

    /// Takes out what is first, unless it is a record whose call is still running.
    fn take_first(&mut self) -> Option<Event<K, Result<U, E>>> {
        if let Place::Record { result: None, .. } = self.places.front()? {
            return None;
        }
        let place = self.places.pop_front()?;
        self.first += 1;
        match place {
            Place::Record { key, time, result } => {
                self.records -= 1;
                if let Some(time) = time {
                    keep_later(&mut self.last_time, time);
                }
                Some(Event::Record(key, result?))
            }
            Place::Signal(key) => {
                self.signals -= 1;
                keep_later(&mut self.last_time, key.clone());
                Some(Event::CompleteTo(key))
            }
        }
    }
}

impl<S, K, T, U, E, F, C> Stream for TryMapAsync<S, K, F, C>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(T) -> C,
    C: Future<Output = Result<U, E>>,
    E: Into<BoxError>,
{
    type Item = EventResult<K, U>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_item(cx, false, |step, _, error| {
            Err(Error::step_failed(step, error.into()))
        })
    }
}

impl<S, K, T, U, E, F, C> Source for TryMapAsync<S, K, F, C>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(T) -> C,
    C: Future<Output = Result<U, E>>,
    E: Into<BoxError>,
{
    type Key = K;
    type Record = U;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        let last = self.last_time.as_ref()?;
        Some(at_most(last, limit))
    }
}

impl<S, K, T, U, E, F, C> Pipeline<TryMapAsync<S, K, F, C>>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(T) -> C,
    C: Future<Output = Result<U, E>>,
    E: Into<BoxError>,
{
    /// Decides what happens when a call of the [`try_map_async`](Self::try_map_async) directly before
    /// fails.
    ///
    /// `g` gets the error, with the key of the record, and returns one of these:
    ///
    /// - `Ok(Some(value))` goes on with this value in place of the result. It has the key of the
    ///   record and its place in the order.
    /// - `Ok(None)` skips the record.
    /// - `Err(error)` ends the stream. To end it with the same error, return `Err(error.into())`.
    ///
    /// The errors come in the order of the records. While one waits for the results before it, new
    /// calls go on starting. If it then ends the stream, the calls for later records are dropped,
    /// even if they have already started.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// async fn read(sensor: u32) -> Result<i32, String> {
    ///     match sensor {
    ///         2 => Err(format!("sensor {sensor} does not answer")),
    ///         _ => Ok(20),
    ///     }
    /// }
    ///
    /// # futures::executor::block_on(async {
    /// let sensors = futures::stream::iter([1, 2, 3]).pipeline();
    /// let celsius = sensors
    ///     .try_map_async(|sensor| read(sensor), 4)
    ///     .on_error(|error| {
    ///         eprintln!("skipped: {error}");
    ///         Ok(None)
    ///     });
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [20, 20]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// Errors from the steps before are not handled here. What the error of a call looks like, and
    /// how `g` gets the record itself, is the same as after a [`try_map`](Self::try_map).
    pub fn on_error(
        self,
        g: impl FnMut(Error) -> Result<Option<U>, BoxError>,
    ) -> Pipeline<impl Source<Key = K, Record = U>> {
        self.replace(|calls| Handled { calls, g })
    }
}

/// The calls of [`Pipeline::try_map_async`] with an `on_error`.
struct Handled<S, K, F, C: Future, G> {
    calls: TryMapAsync<S, K, F, C>,
    g: G,
}

impl<S, K, F, C: Future, G> Unpin for Handled<S, K, F, C, G> {}

impl<S, K, T, U, E, F, C, G> Stream for Handled<S, K, F, C, G>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(T) -> C,
    C: Future<Output = Result<U, E>>,
    E: Into<BoxError>,
    G: FnMut(Error) -> Result<Option<U>, BoxError>,
{
    type Item = EventResult<K, U>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Self { calls, g } = &mut *self;
        calls.poll_item(cx, true, |step, key, error| {
            let error = Error::caused_by(step, error.into()).at_key(key);
            g(error).map_err(|error| Error::step_failed(step, error))
        })
    }
}

impl<S, K, T, U, E, F, C, G> Source for Handled<S, K, F, C, G>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(T) -> C,
    C: Future<Output = Result<U, E>>,
    E: Into<BoxError>,
    G: FnMut(Error) -> Result<Option<U>, BoxError>,
{
    type Key = K;
    type Record = U;

    fn list(&self, steps: &mut Steps) {
        self.calls.list(steps);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.calls.last_time(limit)
    }
}
