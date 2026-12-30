//! Summarizing the records of a period of time.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult};
use crate::pipeline::{Fused, Pipeline};
use crate::time::Time;
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// What a period of time contained. It comes from [`Pipeline::window`] or [`Pipeline::session`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window<K, V> {
    /// The first time that belongs to the window.
    pub start: K,
    /// The first time after it. This is also the key of the window in the stream.
    pub end: K,
    /// What the program keeps of the records.
    pub value: V,
    /// Whether the time went on to the end of the window. It is `false` only if the input ended
    /// before that.
    pub is_complete: bool,
}

impl<K, V> Window<K, V> {
    fn new(start: K, end: K, value: V) -> Self {
        Self {
            start,
            end,
            value,
            is_complete: true,
        }
    }
}

/// Which times belong together.
enum Shape<K: Time> {
    /// Equal periods. A new one starts at each multiple of `step`.
    Periods {
        length: K::Distance,
        step: K::Distance,
        with_empty: bool,
    },
    /// A window goes on until nothing has come for `gap`.
    Session { gap: K::Distance },
}

/// The windows that have started and not ended. It knows nothing of streams: the caller says which
/// time has come, and gets the windows that end up to it.
struct Open<K: Time, V, E> {
    shape: Shape<K>,
    /// In the order of their ends. Each one contains the last record.
    windows: VecDeque<Window<K, V>>,
    /// The start of the period after the last one that was in `windows` or came out empty. There is
    /// none before the first record.
    next: Option<K>,
    /// Gives the value of a window without records.
    empty: E,
}

impl<K: Time, V, E: Fn() -> V> Open<K, V, E> {
    fn new(shape: Shape<K>, empty: E) -> Self {
        Self {
            shape,
            windows: VecDeque::new(),
            next: None,
            empty,
        }
    }

    /// Takes the first window that ends at this time or earlier.
    ///
    /// This also finds the windows without records, one by one, so that a gap of any length takes no
    /// memory.
    fn pop_due(&mut self, time: &K) -> Result<Option<Window<K, V>>, ErrorKind> {
        if let Some(first) = self.windows.front() {
            let is_due = first.end <= *time;
            return Ok(if is_due {
                self.windows.pop_front()
            } else {
                None
            });
        }
        let (
            Shape::Periods {
                length,
                step,
                with_empty: true,
            },
            Some(start),
        ) = (&self.shape, &self.next)
        else {
            return Ok(None);
        };
        // A period whose end does not fit in the type is never over.
        if start.later(length).is_none_or(|end| end > *time) {
            return Ok(None);
        }
        let end = exactly_later(start, length)?;
        let next = exactly_later(start, step)?;
        let start = self.next.replace(next);
        Ok(start.map(|start| Window::new(start, end, (self.empty)())))
    }

    /// The first window when no more records come. Its time has not gone on to the end.
    fn pop_unfinished(&mut self) -> Option<Window<K, V>> {
        let first = self.windows.pop_front()?;
        Some(Window {
            is_complete: false,
            ..first
        })
    }

    /// Starts the windows of a record and gives all that contain it. Those that end up to this time
    /// must be gone already.
    fn at(&mut self, time: &K) -> Result<&mut VecDeque<Window<K, V>>, ErrorKind> {
        match &self.shape {
            Shape::Periods { length, step, .. } => {
                let is_first = self.windows.is_empty();
                if is_first || self.next.as_ref().is_some_and(|next| next <= time) {
                    // The last one that contains the record has the latest end. If that does not fit,
                    // there is no need to go through all the others.
                    let last = last_start(time, length, step)?;
                    if is_first {
                        self.next = Some(first_start(last, time, length, step)?);
                    }
                }
                while let Some(start) = self.next.take_if(|start| *start <= *time) {
                    let end = exactly_later(&start, length)?;
                    self.next = Some(exactly_later(&start, step)?);
                    let window = Window::new(start, end, (self.empty)());
                    self.windows.push_back(window);
                }
            }
            Shape::Session { gap } => {
                let end = exactly_later(time, gap)?;
                match self.windows.front_mut() {
                    Some(session) => session.end = end,
                    None => {
                        let window = Window::new(time.clone(), end, (self.empty)());
                        self.windows.push_back(window);
                    }
                }
            }
        }
        Ok(&mut self.windows)
    }
}

/// The time that is later by this distance, which is not zero.
///
/// It is an error if the type cannot represent it exactly. This does not rely on the type: a time
/// that does not move would otherwise give windows without an end.
fn exactly_later<K: Time>(time: &K, distance: &K::Distance) -> Result<K, ErrorKind> {
    time.later(distance)
        .filter(|later| later > time && later.earlier(distance).as_ref() == Some(time))
        .ok_or(ErrorKind::TimeOutOfRange)
}

/// The start of the last period that contains this time.
fn last_start<K: Time>(time: &K, length: &K::Distance, step: &K::Distance) -> Result<K, ErrorKind> {
    let start = time.period_start(step).filter(|start| start <= time);
    let start = start.ok_or(ErrorKind::TimeOutOfRange)?;
    if exactly_later(&start, length)? <= *time {
        return Err(ErrorKind::TimeOutOfRange);
    }
    Ok(start)
}

/// The start of the first period that contains this time, going back from the last one.
///
/// Periods that would start before the smallest time of the type do not exist.
fn first_start<K: Time>(
    last: K,
    time: &K,
    length: &K::Distance,
    step: &K::Distance,
) -> Result<K, ErrorKind> {
    let mut first = last;
    // Whether the steps are exact shows when the periods start.
    while let Some(start) = first.earlier(step).filter(|start| *start < first) {
        if exactly_later(&start, length)? <= *time {
            break;
        }
        first = start;
    }
    Ok(first)
}

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
    K: Time,
{
    /// Groups the records by equal periods of time.
    ///
    /// The next call says what to keep of each period: [`records`](Windows::records) or
    /// [`accumulate`](Windows::accumulate). The result is a stream of [`Window`]s, and the key of
    /// each is its end.
    ///
    /// A period starts at a multiple of the length, counted from the zero of the time type, which is
    /// the Unix epoch for [`SystemTime`](std::time::SystemTime). It includes its start but not its
    /// end.
    ///
    /// A window comes out with the first record at or after its end, or with a
    /// [`CompleteTo`](Event::CompleteTo) for its end or later. When the input ends, any windows that
    /// are still open come out too, and their `is_complete` is `false`. After an error, unfinished
    /// windows do not come out.
    ///
    /// A period without records gives no window, unless [`with_empty`](Windows::with_empty) asks for
    /// it.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::{Window, prelude::*};
    ///
    /// # futures::executor::block_on(async {
    /// // The second, and the rain since the last reading.
    /// let rain = [(10_u64, 1), (50, 2), (60, 4), (185, 3)];
    /// let rain = futures::stream::iter(rain).keyed(|r| r.0).map(|r| r.1);
    /// let mut minutes = rain.window(60).accumulate(0, |total, mm| *total += mm);
    ///
    /// let first = minutes.try_next().await?;
    /// assert_eq!(first, Some(Window { start: 0, end: 60, value: 3, is_complete: true }));
    /// let second = minutes.try_next().await?;
    /// assert_eq!(second, Some(Window { start: 60, end: 120, value: 4, is_complete: true }));
    /// let last = minutes.try_next().await?;
    /// assert_eq!(last, Some(Window { start: 180, end: 240, value: 3, is_complete: false }));
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    ///
    /// A record ends the stream with [`TimeOutOfRange`](ErrorKind::TimeOutOfRange) if the end of its
    /// window does not fit in the type of the key, or if no window that contains it does. The same
    /// happens if the type is too coarse for the length or the step, as with a few nanoseconds for a
    /// [`SystemTime`](std::time::SystemTime) that counts in steps of 100.
    ///
    /// # Panics
    ///
    /// If the length is zero.
    #[track_caller]
    pub fn window(self, length: K::Distance) -> Windows<S> {
        assert!(!is_zero::<K>(&length), "a window needs a length");
        Windows {
            input: self,
            step: length.clone(),
            length,
            copy: None,
            with_empty: false,
            place: Step::here("window"),
        }
    }

    /// Groups the records by activity: a session ends when nothing has come for `gap`.
    ///
    /// The next call says what to keep of each session: [`records`](Sessions::records) or
    /// [`accumulate`](Sessions::accumulate). The result is a stream of [`Window`]s. Each one starts
    /// with its first record and ends `gap` after its last one. A record that comes exactly then
    /// starts a new session.
    ///
    /// A session comes out in the same way as a [`window`](Self::window).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// // The seconds in which a sensor saw somebody.
    /// let seen = futures::stream::iter([3_u64, 8, 15, 40, 41]).keyed(|second| *second);
    /// let visits = seen.session(10).accumulate(0, |count, _| *count += 1);
    /// let visits = visits.map(|visit| (visit.start, visit.end, visit.value));
    /// assert_eq!(visits.try_collect::<Vec<_>>().await?, [(3, 25, 3), (40, 51, 2)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    ///
    /// A session whose end does not fit in the type of the key ends the stream with
    /// [`TimeOutOfRange`](ErrorKind::TimeOutOfRange), and so does a gap for which the type is too
    /// coarse.
    ///
    /// # Panics
    ///
    /// If the gap is zero.
    #[track_caller]
    pub fn session(self, gap: K::Distance) -> Sessions<S> {
        assert!(!is_zero::<K>(&gap), "a session needs a gap");
        Sessions {
            input: self,
            gap,
            place: Step::here("session"),
        }
    }
}

fn is_zero<K: Time>(distance: &K::Distance) -> bool {
    *distance == K::Distance::default()
}

/// `Clone::clone` of a record, so that only [`Windows::every`] asks for it.
type CopyOf<T> = fn(&T) -> T;

/// Equal periods of time, from [`Pipeline::window`]. What to keep of them is still to be said.
#[must_use = "`records` or `accumulate` says what to keep of each window"]
pub struct Windows<S: Source<Key: Time>> {
    input: Pipeline<S>,
    length: <S::Key as Time>::Distance,
    step: <S::Key as Time>::Distance,
    /// Set if a record can belong to several windows.
    copy: Option<CopyOf<S::Record>>,
    with_empty: bool,
    place: Step,
}

impl<S, K, T> Windows<S>
where
    S: Source<Key = K, Record = T>,
    K: Time,
{
    /// Starts a new period every `step`, so that they overlap.
    ///
    /// A record goes into each period that contains it, so it must be `Clone`. When the input ends,
    /// several windows can be cut short. They come out in the order of their ends.
    ///
    /// The maximum number of overlapping windows is the length divided by the step, rounded up:
    /// `window(5).every(2)` can have three open. One record can open all of them. Each takes work and
    /// memory of its own, also with [`accumulate`](Self::accumulate).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([(5_u64, 2), (25, 4), (45, 1)]);
    /// let readings = readings.keyed(|r| r.0).map(|r| r.1);
    /// // The last 40 seconds, every 20 seconds.
    /// let highest = readings.window(40).every(20).accumulate(0, |high, x| *high = x.max(*high));
    /// let highest = highest.map(|w| (w.start, w.end, w.value));
    /// assert_eq!(highest.try_collect::<Vec<_>>().await?, [(0, 40, 4), (20, 60, 4), (40, 80, 1)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// Windows that would start before the smallest time of the type do not exist. So the first one
    /// above starts at 0, because the keys are `u64`. With `i64` there is an earlier one:
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([5_i64]).keyed(|second| *second);
    /// let windows = readings.window(40).every(20).records(10).map(|w| (w.start, w.end));
    /// assert_eq!(windows.try_collect::<Vec<_>>().await?, [(-20, 20), (0, 40)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the step is zero or longer than the window. Records between two windows would disappear.
    #[track_caller]
    pub fn every(self, step: K::Distance) -> Self
    where
        T: Clone,
    {
        assert!(!is_zero::<K>(&step), "overlapping windows need a step");
        assert!(
            step <= self.length,
            "with a step longer than the window, records between two windows would disappear"
        );
        Self {
            step,
            copy: Some(T::clone),
            ..self
        }
    }

    /// Also gives the periods without records.
    ///
    /// Their value is an empty list, or the start value of [`accumulate`](Self::accumulate). They
    /// begin after the first record and come one by one, each when its time is complete. A period
    /// that is not over when the input ends gives no empty window.
    ///
    /// A gap of any length takes no memory, but a wrong time far ahead gives a window for every
    /// period up to it. So do not use a `CompleteTo` with the largest time to say that nothing more
    /// comes. The end of the input says that.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let seen = futures::stream::iter([10_u64, 20, 190]).keyed(|second| *second);
    /// let count = seen.window(60).with_empty().accumulate(0, |count, _| *count += 1);
    /// assert_eq!(count.map(|w| w.value).try_collect::<Vec<_>>().await?, [2, 0, 0, 1]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    pub fn with_empty(self) -> Self {
        Self {
            with_empty: true,
            ..self
        }
    }

    /// Keeps the records of each window, up to `capacity`.
    ///
    /// One more in the same window ends the stream with an error of the kind
    /// [`CapacityReached`](ErrorKind::CapacityReached), because waiting would never free any room.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = [(0_u64, 20.0), (30, 22.0), (60, 25.0)];
    /// let celsius = futures::stream::iter(celsius).keyed(|r| r.0).map(|r| r.1);
    /// let average = celsius.window(60).records(1_000).map(|w| {
    ///     w.value.iter().sum::<f64>() / w.value.len() as f64
    /// });
    /// assert_eq!(average.try_collect::<Vec<_>>().await?, [21.0, 25.0]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn records(
        self,
        capacity: usize,
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, Vec<T>>>> {
        self.keep(Vec::new, push_up_to(capacity))
    }

    /// Keeps only a running value of each window, so it needs no capacity.
    ///
    /// Every window begins with a copy of `start`.
    pub fn accumulate<A: Clone>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, A>>> {
        let add = move |state: &mut A, value| {
            f(state, value);
            Ok(())
        };
        self.keep(move || start.clone(), add)
    }

    fn keep<A>(
        self,
        empty: impl Fn() -> A,
        add: impl FnMut(&mut A, T) -> Result<(), ErrorKind>,
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, A>>> {
        let shape = Shape::Periods {
            length: self.length,
            step: self.step,
            with_empty: self.with_empty,
        };
        let open = Open::new(shape, empty);
        Grouped::pipeline(self.input, open, self.copy, add, self.place)
    }
}

/// Periods of activity, from [`Pipeline::session`]. What to keep of them is still to be said.
#[must_use = "`records` or `accumulate` says what to keep of each session"]
pub struct Sessions<S: Source<Key: Time>> {
    input: Pipeline<S>,
    gap: <S::Key as Time>::Distance,
    place: Step,
}

impl<S, K, T> Sessions<S>
where
    S: Source<Key = K, Record = T>,
    K: Time,
{
    /// Keeps the records of each session, up to `capacity`, like [`Windows::records`].
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn records(
        self,
        capacity: usize,
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, Vec<T>>>> {
        self.keep(Vec::new, push_up_to(capacity))
    }

    /// Keeps only a running value of each session, like [`Windows::accumulate`].
    pub fn accumulate<A: Clone>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, A>>> {
        let add = move |state: &mut A, value| {
            f(state, value);
            Ok(())
        };
        self.keep(move || start.clone(), add)
    }

    fn keep<A>(
        self,
        empty: impl Fn() -> A,
        add: impl FnMut(&mut A, T) -> Result<(), ErrorKind>,
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, A>>> {
        let open = Open::new(Shape::Session { gap: self.gap }, empty);
        Grouped::pipeline(self.input, open, None, add, self.place)
    }
}

#[track_caller]
fn push_up_to<T>(capacity: usize) -> impl FnMut(&mut Vec<T>, T) -> Result<(), ErrorKind> {
    assert!(capacity > 0, "a window needs room for at least one record");
    move |records, value| {
        if records.len() == capacity {
            return Err(ErrorKind::CapacityReached);
        }
        records.push(value);
        Ok(())
    }
}

/// The step behind windows and sessions.
struct Grouped<S, K: Time, T, A, E, F> {
    source: Fused<S>,
    open: Open<K, A, E>,
    /// The last item that was read, until the windows before it have gone on.
    next: Option<Event<K, T>>,
    ended: bool,
    copy: Option<CopyOf<T>>,
    add: F,
    turn: Turn,
    step: Step,
}

impl<S, K, T, A, E, F> Grouped<S, K, T, A, E, F>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    E: Fn() -> A,
    F: FnMut(&mut A, T) -> Result<(), ErrorKind>,
{
    fn pipeline(
        input: Pipeline<S>,
        open: Open<K, A, E>,
        copy: Option<CopyOf<T>>,
        add: F,
        step: Step,
    ) -> Pipeline<Self> {
        Pipeline::new(Self {
            source: input.into_fused(),
            open,
            next: None,
            ended: false,
            copy,
            add,
            turn: Turn::default(),
            step,
        })
    }

    /// Adds the record to every window that contains it.
    fn add(&mut self, key: &K, value: T) -> Result<(), ErrorKind> {
        let windows = self.open.at(key)?;
        if let Some(copy) = self.copy {
            let others = windows.len() - 1;
            for window in windows.iter_mut().take(others) {
                (self.add)(&mut window.value, copy(&value))?;
            }
        }
        let last = windows.back_mut().expect("a record is in a window");
        (self.add)(&mut last.value, value)
    }
}

impl<S: Unpin, K: Time, T, A, E, F> Unpin for Grouped<S, K, T, A, E, F> {}

impl<S, K, T, A, E, F> Stream for Grouped<S, K, T, A, E, F>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    E: Fn() -> A,
    F: FnMut(&mut A, T) -> Result<(), ErrorKind>,
{
    type Item = EventResult<K, Window<K, A>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let record = |window: Window<K, A>| Ok(Event::Record(window.end.clone(), window));
        loop {
            if this.ended {
                return Poll::Ready(this.open.pop_unfinished().map(record));
            }
            if let Some(Event::Record(time, _) | Event::CompleteTo(time)) = &this.next {
                match this.open.pop_due(time) {
                    Ok(None) => {}
                    Ok(Some(window)) => return Poll::Ready(Some(record(window))),
                    Err(kind) => {
                        let error = Error::new(kind, this.step).at_key(time);
                        return Poll::Ready(Some(Err(error)));
                    }
                }
            }
            match this.next.take() {
                Some(Event::Record(key, value)) => {
                    if let Err(kind) = this.add(&key, value) {
                        let error = Error::new(kind, this.step).at_key(&key);
                        return Poll::Ready(Some(Err(error)));
                    }
                    ready!(this.turn.poll_go_on(cx));
                }
                Some(Event::CompleteTo(key)) => {
                    return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                }
                None => {}
            }
            match ready!(this.source.poll_next_unpin(cx)) {
                Some(Ok(event)) => this.next = Some(event),
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => this.ended = true,
            }
        }
    }
}

impl<S, K, T, A, E, F> Source for Grouped<S, K, T, A, E, F>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    E: Fn() -> A,
    F: FnMut(&mut A, T) -> Result<(), ErrorKind>,
{
    type Key = K;
    type Record = Window<K, A>;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }
}
