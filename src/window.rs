//! Summarizing the records of a period of time.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult};
use crate::group::PerGroup;
use crate::pipeline::{Fused, Pipeline};
use crate::time::{Time, exactly_later};
use crate::turn::Turn;
use crate::watch::{Source, Steps, came_to};

/// What a period of time contained. It comes from [`Pipeline::window`] or [`Pipeline::session`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window<K, V> {
    /// The first time that belongs to the window.
    pub start: K,
    /// The first time after it. This is also the key of the window in the stream.
    pub end: K,
    /// What the program keeps of the records.
    pub value: V,
    /// Whether the input came to the end of the window, with a record or a signal for that time or
    /// later. A record counts even if a step before the window left it out. The end of another window
    /// that was cut short does not count, because the input never came to that time.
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
pub enum Shape<K: Time> {
    /// Equal periods. A new one starts at each multiple of `step`.
    Periods {
        length: K::Distance,
        step: K::Distance,
        with_empty: bool,
    },
    /// A window goes on until nothing has come for `gap`.
    Session { gap: K::Distance },
}

/// The windows that have started and not ended, of all records or of one group.
pub struct Open<K, V> {
    /// In the order of their ends. Each one contains the last record.
    windows: VecDeque<Window<K, V>>,
    /// The start of the period after the last one that was in `windows` or came out empty. There is
    /// none before the first record.
    next: Option<K>,
}

impl<K, V> Open<K, V> {
    fn new() -> Self {
        Self {
            windows: VecDeque::new(),
            next: None,
        }
    }

    /// The first window when no more records come. Its time has not gone on to the end.
    fn pop_unfinished(&mut self) -> Option<Window<K, V>> {
        let first = self.windows.pop_front()?;
        Some(Window {
            is_complete: false,
            ..first
        })
    }
}

/// What to keep of which periods. It knows nothing of streams: the caller says which time has come,
/// and gets the windows that end up to it.
pub struct Summary<K: Time, T, E, F> {
    pub(crate) shape: Shape<K>,
    /// Gives the value of a window without records.
    pub(crate) empty: E,
    /// Set if a record can belong to several windows.
    pub(crate) copy: Option<CopyOf<T>>,
    pub(crate) add: F,
    pub(crate) step: Step,
}

impl<K, T, V, E, F> Summary<K, T, E, F>
where
    K: Time,
    E: Fn() -> V,
    F: FnMut(&mut V, T) -> Result<(), ErrorKind>,
{
    /// The start and the end of the next period without records, if the program asks for those.
    fn next_empty<'a>(&self, open: &'a Open<K, V>) -> Option<(&'a K, K)> {
        match &self.shape {
            Shape::Periods {
                length,
                with_empty: true,
                ..
            } if open.windows.is_empty() => {
                let start = open.next.as_ref()?;
                // A period whose end does not fit in the type is never over.
                Some((start, start.later(length)?))
            }
            _ => None,
        }
    }

    /// Takes the first window that ends at `due` or earlier. `time` is the one that has come, and it is
    /// not earlier.
    ///
    /// This also finds the windows without records, one by one, so that a gap of any length takes no
    /// memory.
    ///
    /// The time can be the end of another window that was cut short, so `came_to` says whether the
    /// input came to the end of this one. If not, no window without records comes out up to `time`, and
    /// they are passed over in one go, because there can be any number of them.
    fn pop_due(
        &self,
        open: &mut Open<K, V>,
        due: &K,
        time: &K,
        came_to: impl FnOnce(&K) -> bool,
    ) -> Result<Option<Window<K, V>>, ErrorKind> {
        if let Some(first) = open.windows.front() {
            if first.end > *due {
                return Ok(None);
            }
            let window = open.windows.pop_front();
            return Ok(window.map(|window| Window {
                is_complete: came_to(&window.end),
                ..window
            }));
        }
        let (Shape::Periods { length, step, .. }, Some((start, end))) =
            (&self.shape, self.next_empty(open))
        else {
            return Ok(None);
        };
        if end > *due {
            return Ok(None);
        }
        exactly_later(start, length)?;
        if !came_to(&end) {
            // If no period fits here, the record with this time brings the error.
            let last = last_start(time, length, step);
            let next = last.and_then(|last| first_start(last, time, length, step));
            open.next = next.ok();
            return Ok(None);
        }
        let next = exactly_later(start, step)?;
        let start = open.next.replace(next);
        Ok(start.map(|start| Window::new(start, end, (self.empty)())))
    }

    /// Starts the windows of a record. Those that end up to this time must be gone already.
    fn open_at(&self, open: &mut Open<K, V>, time: &K) -> Result<(), ErrorKind> {
        match &self.shape {
            Shape::Periods { length, step, .. } => {
                let is_first = open.windows.is_empty();
                if is_first || open.next.as_ref().is_some_and(|next| next <= time) {
                    // The last one that contains the record has the latest end. If that does not fit,
                    // there is no need to go through all the others.
                    let last = last_start(time, length, step)?;
                    if is_first {
                        open.next = Some(first_start(last, time, length, step)?);
                    }
                }
                while let Some(start) = open.next.take_if(|start| *start <= *time) {
                    let end = exactly_later(&start, length)?;
                    open.next = Some(exactly_later(&start, step)?);
                    let window = Window::new(start, end, (self.empty)());
                    open.windows.push_back(window);
                }
            }
            Shape::Session { gap } => {
                let end = exactly_later(time, gap)?;
                match open.windows.front_mut() {
                    Some(session) => session.end = end,
                    None => {
                        let window = Window::new(time.clone(), end, (self.empty)());
                        open.windows.push_back(window);
                    }
                }
            }
        }
        Ok(())
    }

    /// Adds the record to every window that contains it.
    fn add(&mut self, open: &mut Open<K, V>, key: &K, value: T) -> Result<(), ErrorKind> {
        self.open_at(open, key)?;
        let windows = &mut open.windows;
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

/// The windows of one group.
impl<K, T, V, E, F> PerGroup<K, T> for Summary<K, T, E, F>
where
    K: Time,
    E: Fn() -> V,
    F: FnMut(&mut V, T) -> Result<(), ErrorKind>,
{
    type State = Open<K, V>;
    type Output = Window<K, V>;

    fn step(&self) -> Step {
        self.step
    }

    fn start(&self) -> Open<K, V> {
        Open::new()
    }

    fn add(
        &mut self,
        open: &mut Open<K, V>,
        key: &K,
        value: T,
    ) -> Result<Option<Window<K, V>>, ErrorKind> {
        Summary::add(self, open, key, value)?;
        Ok(None)
    }

    fn due(&self, open: &Open<K, V>, idle: Option<&K>) -> Option<K> {
        if let Some(first) = open.windows.front() {
            return Some(first.end.clone());
        }
        let empty = self.next_empty(open).map(|(_, end)| end);
        match (empty, idle) {
            (Some(end), Some(idle)) => Some(end.min(idle.clone())),
            (end, idle) => end.or(idle.cloned()),
        }
    }

    fn end(
        &mut self,
        open: &mut Open<K, V>,
        due: &K,
        time: &K,
        came_to: impl FnOnce(&K) -> bool,
        idle: Option<&K>,
    ) -> Result<(Option<Window<K, V>>, bool), ErrorKind> {
        let window = self.pop_due(open, due, time, came_to)?;
        let is_over = match self.shape {
            _ if !open.windows.is_empty() => false,
            Shape::Periods {
                with_empty: true, ..
            } => idle.is_some_and(|idle| idle <= due),
            _ => true,
        };
        Ok((window, is_over))
    }

    fn unfinished(&self, open: &Open<K, V>, _: &K) -> Option<K> {
        open.windows.front().map(|window| window.end.clone())
    }

    fn finish(&mut self, open: &mut Open<K, V>) -> Option<Window<K, V>> {
        open.pop_unfinished()
    }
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
    /// are still open come out too. Their `is_complete` is `false`, unless the input came to their end
    /// with a record that a step before the window left out. After an error, unfinished windows do not
    /// come out.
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
    pub fn window(self, length: K::Distance) -> Windows<Self> {
        Windows::new(self, length)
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
    pub fn session(self, gap: K::Distance) -> Sessions<Self> {
        Sessions::new(self, gap)
    }
}

pub(crate) fn is_zero<K: Time>(distance: &K::Distance) -> bool {
    *distance == K::Distance::default()
}

/// `Clone::clone` of a record, so that only [`Windows::every`] asks for it.
pub(crate) type CopyOf<T> = fn(&T) -> T;

/// What windows can be made of: a [`Pipeline`], or its [`Groups`](crate::Groups).
pub trait WindowInput {
    type Key: Time;
    type Record;
    /// What comes out for a window with this value: the window, or its group together with it.
    type Result<V>;

    fn summarize<V, E, F>(
        self,
        summary: Summary<Self::Key, Self::Record, E, F>,
    ) -> Pipeline<impl Source<Key = Self::Key, Record = Self::Result<V>>>
    where
        E: Fn() -> V,
        F: FnMut(&mut V, Self::Record) -> Result<(), ErrorKind>;
}

impl<S, K, T> WindowInput for Pipeline<S>
where
    S: Source<Key = K, Record = T>,
    K: Time,
{
    type Key = K;
    type Record = T;
    type Result<V> = Window<K, V>;

    fn summarize<V, E, F>(
        self,
        summary: Summary<K, T, E, F>,
    ) -> Pipeline<impl Source<Key = K, Record = Window<K, V>>>
    where
        E: Fn() -> V,
        F: FnMut(&mut V, T) -> Result<(), ErrorKind>,
    {
        Pipeline::new(Summarized {
            source: self.into_fused(),
            summary,
            open: Open::new(),
            next: None,
            end: None,
            ended: false,
            turn: Turn::default(),
        })
    }
}

/// Equal periods of time, from [`Pipeline::window`] or [`Groups::window`](crate::Groups::window).
/// What to keep of them is still to be said.
#[must_use = "`records` or `accumulate` says what to keep of each window"]
pub struct Windows<I: WindowInput> {
    input: I,
    length: <I::Key as Time>::Distance,
    step: <I::Key as Time>::Distance,
    /// Set if a record can belong to several windows.
    copy: Option<CopyOf<I::Record>>,
    with_empty: bool,
    place: Step,
}

impl<I, K, T> Windows<I>
where
    I: WindowInput<Key = K, Record = T>,
    K: Time,
{
    #[track_caller]
    pub(crate) fn new(input: I, length: K::Distance) -> Self {
        assert!(!is_zero::<K>(&length), "a window needs a length");
        Self {
            input,
            step: length.clone(),
            length,
            copy: None,
            with_empty: false,
            place: Step::here("window"),
        }
    }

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
    ) -> Pipeline<impl Source<Key = K, Record = I::Result<Vec<T>>>> {
        self.keep(Vec::new, push_up_to(capacity))
    }

    /// Keeps only a running value of each window, so it needs no capacity.
    ///
    /// Every window begins with a copy of `start`.
    pub fn accumulate<A: Clone>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Source<Key = K, Record = I::Result<A>>> {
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
    ) -> Pipeline<impl Source<Key = K, Record = I::Result<A>>> {
        let shape = Shape::Periods {
            length: self.length,
            step: self.step,
            with_empty: self.with_empty,
        };
        self.input.summarize(Summary {
            shape,
            empty,
            copy: self.copy,
            add,
            step: self.place,
        })
    }
}

/// Periods of activity, from [`Pipeline::session`] or [`Groups::session`](crate::Groups::session).
/// What to keep of them is still to be said.
#[must_use = "`records` or `accumulate` says what to keep of each session"]
pub struct Sessions<I: WindowInput> {
    input: I,
    gap: <I::Key as Time>::Distance,
    place: Step,
}

impl<I, K, T> Sessions<I>
where
    I: WindowInput<Key = K, Record = T>,
    K: Time,
{
    #[track_caller]
    pub(crate) fn new(input: I, gap: K::Distance) -> Self {
        assert!(!is_zero::<K>(&gap), "a session needs a gap");
        Self {
            input,
            gap,
            place: Step::here("session"),
        }
    }

    /// Keeps the records of each session, up to `capacity`, like [`Windows::records`].
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn records(
        self,
        capacity: usize,
    ) -> Pipeline<impl Source<Key = K, Record = I::Result<Vec<T>>>> {
        self.keep(Vec::new, push_up_to(capacity))
    }

    /// Keeps only a running value of each session, like [`Windows::accumulate`].
    pub fn accumulate<A: Clone>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Source<Key = K, Record = I::Result<A>>> {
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
    ) -> Pipeline<impl Source<Key = K, Record = I::Result<A>>> {
        self.input.summarize(Summary {
            shape: Shape::Session { gap: self.gap },
            empty,
            copy: None,
            add,
            step: self.place,
        })
    }
}

#[track_caller]
pub(crate) fn push_up_to<T>(
    capacity: usize,
) -> impl FnMut(&mut Vec<T>, T) -> Result<(), ErrorKind> {
    assert!(capacity > 0, "a window needs room for at least one record");
    move |records, value| {
        if records.len() == capacity {
            return Err(ErrorKind::CapacityReached);
        }
        records.push(value);
        Ok(())
    }
}

/// The step behind windows and sessions without groups.
struct Summarized<S, K: Time, T, V, E, F> {
    source: Fused<S>,
    summary: Summary<K, T, E, F>,
    open: Open<K, V>,
    /// The last item that was read, until the windows before it have gone on.
    next: Option<Event<K, T>>,
    /// The last time of the input, when it has ended.
    end: Option<K>,
    ended: bool,
    turn: Turn,
}

impl<S: Unpin, K: Time, T, V, E, F> Unpin for Summarized<S, K, T, V, E, F> {}

impl<S, K, T, V, E, F> Stream for Summarized<S, K, T, V, E, F>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    E: Fn() -> V,
    F: FnMut(&mut V, T) -> Result<(), ErrorKind>,
{
    type Item = EventResult<K, Window<K, V>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let step = this.summary.step;
        let record = |window: Window<K, V>| Ok(Event::Record(window.end.clone(), window));
        loop {
            let time = match &this.next {
                Some(Event::Record(time, _) | Event::CompleteTo(time)) => Some(time),
                None => this.end.as_ref(),
            };
            if let Some(time) = time {
                let came_to = |end: &K| came_to(&this.source, end);
                match this.summary.pop_due(&mut this.open, time, time, came_to) {
                    Ok(None) => {}
                    Ok(Some(window)) => return Poll::Ready(Some(record(window))),
                    Err(kind) => {
                        let error = Error::new(kind, step).at_key(time);
                        return Poll::Ready(Some(Err(error)));
                    }
                }
            }
            if this.ended {
                return Poll::Ready(this.open.pop_unfinished().map(record));
            }
            match this.next.take() {
                Some(Event::Record(key, value)) => {
                    if let Err(kind) = this.summary.add(&mut this.open, &key, value) {
                        let error = Error::new(kind, step).at_key(&key);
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
                None => {
                    this.ended = true;
                    this.end = this.source.last_time(None).cloned();
                }
            }
        }
    }
}

impl<S, K, T, V, E, F> Source for Summarized<S, K, T, V, E, F>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    E: Fn() -> V,
    F: FnMut(&mut V, T) -> Result<(), ErrorKind>,
{
    type Key = K;
    type Record = Window<K, V>;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.summary.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}
