//! A separate state for each group of records.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, hash_map};
use std::hash::Hash;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::chunks::{keep_later, push_last};
use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::{Fused, Pipeline};
use crate::select::keep_change;
use crate::time::{Time, exactly_later_or_never};
use crate::turn::Turn;
use crate::watch::{Source, Steps, came_to};
use crate::window::{Sessions, Summary, Window, WindowInput, Windows};

/// When a group ends after a record with this key, or `None` if that time does not fit in the type.
type IdleEnd<K> = Box<dyn Fn(&K) -> Result<Option<K>, ErrorKind> + Send>;

/// The records of each group, from [`Pipeline::group_by`]. The next step is still to be said.
#[must_use = "the next step says what to do with each group"]
pub struct Groups<S: Source, F> {
    input: Pipeline<S>,
    group: F,
    capacity: usize,
    idle: Option<IdleEnd<S::Key>>,
    place: Step,
}

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
    K: Key,
{
    /// Keeps a separate state for each group in the next step, for up to `capacity` groups.
    ///
    /// The function says to which group a record belongs. The result is the group together with the
    /// value, and the grouping ends after that one step.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let rain = [("north", 2), ("south", 1), ("north", 3)];
    /// let rain = futures::stream::iter(rain).pipeline();
    /// let totals = rain.group_by(|r| r.0, 100).accumulate(0, |total, r| *total += r.1);
    /// let totals: Vec<_> = totals.try_collect().await?;
    /// assert_eq!(totals, [("north", 2), ("south", 1), ("north", 5)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// When the time of several groups comes together, such as the end of their windows, the group that
    /// started first comes first. The same holds for what they still hold when the input ends. A group
    /// that ended and comes back starts again.
    ///
    /// # Errors
    ///
    /// One more group ends the stream with an error of the kind
    /// [`CapacityReached`](ErrorKind::CapacityReached), because waiting would never free any room.
    /// A group with [`window`](Groups::window) or [`session`](Groups::session) ends by itself. For
    /// other steps, [`idle`](Groups::idle) ends the groups that have no more records.
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn group_by<G, F>(self, group: F, capacity: usize) -> Groups<S, F>
    where
        F: FnMut(&T) -> G,
        G: Eq + Hash + Clone,
    {
        assert!(capacity > 0, "`group_by` needs room for at least one group");
        Groups {
            input: self,
            group,
            capacity,
            idle: None,
            place: Step::here("group_by"),
        }
    }
}

impl<S, K, T, F, G> Groups<S, F>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(&T) -> G,
    G: Eq + Hash + Clone,
{
    /// Ends a group that has had no record for this distance, in the time of the data.
    ///
    /// The group is then forgotten and makes room for another one. If it comes back, it starts anew,
    /// also with a record that comes exactly at that time.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// // The second, and the person who was seen.
    /// let seen = [(1_u64, "Ana"), (5, "Boris"), (8, "Ana"), (70, "Ana")];
    /// let seen = futures::stream::iter(seen).keyed(|s| s.0);
    /// let times = seen.group_by(|s| s.1, 100).idle(60).accumulate(0, |count, _| *count += 1);
    /// let times: Vec<_> = times.try_collect().await?;
    /// assert_eq!(times, [("Ana", 1), ("Boris", 1), ("Ana", 2), ("Ana", 1)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// What a group still holds comes out when it ends, see [`chunks`](Self::chunks). A group whose
    /// windows are still open ends after the last of them.
    ///
    /// # Errors
    ///
    /// A distance for which the type of the key is too coarse ends the stream with
    /// [`TimeOutOfRange`](ErrorKind::TimeOutOfRange). A group whose end would not fit in the type
    /// does not end.
    ///
    /// # Panics
    ///
    /// If the distance is zero.
    #[track_caller]
    pub fn idle(self, distance: K::Distance) -> Self
    where
        K: Time,
    {
        assert!(
            distance != K::Distance::default(),
            "a group needs some time in which it is not idle"
        );
        Self {
            idle: Some(Box::new(move |last| {
                exactly_later_or_never(last, &distance)
            })),
            ..self
        }
    }

    /// Like [`Pipeline::accumulate`], with a state for each group. Every group begins with a copy of
    /// `start`.
    #[track_caller]
    pub fn accumulate<A: Clone>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T),
    ) -> Pipeline<impl Source<Key = K, Record = (G, A)>> {
        self.each(Running {
            start: move || start.clone(),
            add: move |state: &mut A, value| {
                f(state, value);
                Some(state.clone())
            },
            step: Step::here("accumulate"),
        })
    }

    /// Like [`Pipeline::changes`], with each group compared on its own.
    ///
    /// A group that ended by [`idle`](Self::idle) starts anew, so its next record always goes on.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let doors = [("front", "open"), ("back", "open"), ("front", "open"), ("back", "shut")];
    /// let doors = futures::stream::iter(doors).pipeline();
    /// let changes = doors.group_by(|d| d.0, 100).changes().map(|(_, door)| door);
    /// let changes: Vec<_> = changes.try_collect().await?;
    /// assert_eq!(changes, [("front", "open"), ("back", "open"), ("back", "shut")]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn changes(self) -> Pipeline<impl Source<Key = K, Record = (G, T)>>
    where
        T: PartialEq + Clone,
    {
        self.each(Running {
            start: || None,
            add: keep_change,
            step: Step::here("changes"),
        })
    }

    /// Like [`Pipeline::chunks`], with a chunk for each group.
    ///
    /// The unfinished chunk of a group that ends by [`idle`](Self::idle) comes out with the time of
    /// that end as its key. When the input ends, the unfinished chunks of all groups come out with
    /// the key of the last record of all groups, or of the last result if that is later.
    ///
    /// A [`CompleteTo`](Event::CompleteTo) that comes while any chunk is filling waits for the next
    /// record of any group or the end of the input.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let doors = [(1_u64, 'a'), (2, 'b'), (3, 'a'), (4, 'a'), (30, 'b')];
    /// let doors = futures::stream::iter(doors).keyed(|d| d.0);
    /// let pairs = doors.group_by(|d| d.1, 10).idle(20).chunks(2);
    /// let pairs = pairs.map(|(door, chunk)| (door, chunk.iter().map(|d| d.0).collect::<Vec<_>>()));
    /// let pairs: Vec<_> = pairs.try_collect().await?;
    /// assert_eq!(pairs, [('a', vec![1, 3]), ('b', vec![2]), ('a', vec![4]), ('b', vec![30])]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn chunks(self, size: usize) -> Pipeline<impl Source<Key = K, Record = (G, Vec<T>)>> {
        assert!(size > 0, "a chunk needs room for at least one record");
        self.each(Filling {
            size,
            step: Step::here("chunks"),
        })
    }

    /// Like [`Pipeline::sliding`], with the last records of each group.
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn sliding(self, size: usize) -> Pipeline<impl Source<Key = K, Record = (G, Vec<T>)>>
    where
        T: Clone,
    {
        assert!(size > 0, "`sliding` needs at least one record");
        self.each(Running {
            start: Vec::new,
            add: move |last: &mut Vec<T>, value| push_last(last, size, value),
            step: Step::here("sliding"),
        })
    }

    /// Like [`Pipeline::window`], with windows for each group.
    ///
    /// A group ends after its last window. With [`with_empty`](Windows::with_empty) it goes on, and
    /// has a window for each period, until [`idle`](Self::idle) ends it.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// // The second, the room, and the temperature.
    /// let readings = [(10_u64, "hall", 20), (15, "attic", 26), (50, "hall", 22), (70, "attic", 28)];
    /// let readings = futures::stream::iter(readings).keyed(|r| r.0);
    /// let highest = readings
    ///     .group_by(|r| r.1, 100)
    ///     .window(60)
    ///     .accumulate(0, |high, r| *high = r.2.max(*high));
    /// let highest = highest.map(|(room, w)| (room, w.end, w.value));
    /// let highest: Vec<_> = highest.try_collect().await?;
    /// assert_eq!(highest, [("hall", 60, 22), ("attic", 60, 26), ("attic", 120, 28)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the length is zero.
    #[track_caller]
    pub fn window(self, length: K::Distance) -> Windows<Self>
    where
        K: Time,
    {
        Windows::new(self, length)
    }

    /// Like [`Pipeline::session`], with sessions for each group. A group ends with its session.
    ///
    /// # Panics
    ///
    /// If the gap is zero.
    #[track_caller]
    pub fn session(self, gap: K::Distance) -> Sessions<Self>
    where
        K: Time,
    {
        Sessions::new(self, gap)
    }

    fn each<P: PerGroup<K, T>>(
        self,
        each: P,
    ) -> Pipeline<impl Source<Key = K, Record = (G, P::Output)>> {
        let source = self.input.into_fused();
        Pipeline::new(Grouped {
            source,
            group: self.group,
            capacity: self.capacity,
            idle: self.idle,
            place: self.place,
            each,
            groups: HashMap::new(),
            started: 0,
            due: BTreeMap::new(),
            filling: 0,
            next: None,
            signal: None,
            last: None,
            end: None,
            ending: None,
            unfinished: BTreeMap::new(),
            turn: Turn::default(),
        })
    }
}

impl<S, K, T, F, G> WindowInput for Groups<S, F>
where
    S: Source<Key = K, Record = T>,
    K: Time,
    F: FnMut(&T) -> G,
    G: Eq + Hash + Clone,
{
    type Key = K;
    type Record = T;
    type Result<V> = (G, Window<K, V>);

    fn summarize<V, E, A>(
        self,
        summary: Summary<K, T, E, A>,
    ) -> Pipeline<impl Source<Key = K, Record = (G, Window<K, V>)>>
    where
        E: Fn() -> V,
        A: FnMut(&mut V, T) -> Result<(), ErrorKind>,
    {
        self.each(summary)
    }
}

/// The step after `group_by`. It is the same for all groups, and each group has its own `State`.
pub trait PerGroup<K, T> {
    type State;
    type Output;

    fn step(&self) -> Step;

    fn start(&self) -> Self::State;

    fn add(
        &mut self,
        state: &mut Self::State,
        key: &K,
        value: T,
    ) -> Result<Option<Self::Output>, ErrorKind>;

    /// When the group has a result, or ends, without another record. `idle` is the time at which it
    /// ends because it has had none. Another record can only make this later.
    fn due(&self, _: &Self::State, idle: Option<&K>) -> Option<K>;

    /// Called when that time, `due`, has come. `time` is how far the stream is by now, which can be
    /// later. Gives the result, and whether the group is over. `came_to` says whether the input came to
    /// a time that is not later than `due`.
    fn end(
        &mut self,
        state: &mut Self::State,
        due: &K,
        time: &K,
        came_to: impl FnOnce(&K) -> bool,
        idle: Option<&K>,
    ) -> Result<(Option<Self::Output>, bool), ErrorKind>;

    /// The key of the next result of [`finish`](Self::finish), if there is one. `last` is the latest
    /// time so far.
    fn unfinished(&self, state: &Self::State, last: &K) -> Option<K>;

    /// Gives what the group still holds when the input ends.
    fn finish(&mut self, state: &mut Self::State) -> Option<Self::Output>;

    /// Whether the group holds something whose key is not known yet, so that signals have to wait.
    fn is_filling(&self, _: &Self::State) -> bool {
        false
    }
}

/// A step that gives its results at once and holds nothing back.
struct Running<E, F> {
    start: E,
    add: F,
    step: Step,
}

impl<K, T, A, U, E, F> PerGroup<K, T> for Running<E, F>
where
    K: Clone,
    E: Fn() -> A,
    F: FnMut(&mut A, T) -> Option<U>,
{
    type State = A;
    type Output = U;

    fn step(&self) -> Step {
        self.step
    }

    fn start(&self) -> A {
        (self.start)()
    }

    fn add(&mut self, state: &mut A, _: &K, value: T) -> Result<Option<U>, ErrorKind> {
        Ok((self.add)(state, value))
    }

    fn due(&self, _: &A, idle: Option<&K>) -> Option<K> {
        idle.cloned()
    }

    fn end(
        &mut self,
        _: &mut A,
        _: &K,
        _: &K,
        _: impl FnOnce(&K) -> bool,
        _: Option<&K>,
    ) -> Result<(Option<U>, bool), ErrorKind> {
        Ok((None, true))
    }

    fn unfinished(&self, _: &A, _: &K) -> Option<K> {
        None
    }

    fn finish(&mut self, _: &mut A) -> Option<U> {
        None
    }
}

/// `chunks`, with a list for each group.
struct Filling {
    size: usize,
    step: Step,
}

impl<K: Clone, T> PerGroup<K, T> for Filling {
    type State = Vec<T>;
    type Output = Vec<T>;

    fn step(&self) -> Step {
        self.step
    }

    fn start(&self) -> Vec<T> {
        Vec::new()
    }

    fn add(&mut self, chunk: &mut Vec<T>, _: &K, value: T) -> Result<Option<Vec<T>>, ErrorKind> {
        chunk.push(value);
        Ok((chunk.len() == self.size).then(|| std::mem::take(chunk)))
    }

    fn due(&self, _: &Vec<T>, idle: Option<&K>) -> Option<K> {
        idle.cloned()
    }

    fn end(
        &mut self,
        chunk: &mut Vec<T>,
        _: &K,
        _: &K,
        _: impl FnOnce(&K) -> bool,
        _: Option<&K>,
    ) -> Result<(Option<Vec<T>>, bool), ErrorKind> {
        Ok((PerGroup::<K, T>::finish(self, chunk), true))
    }

    fn unfinished(&self, chunk: &Vec<T>, last: &K) -> Option<K> {
        (!chunk.is_empty()).then(|| last.clone())
    }

    fn finish(&mut self, chunk: &mut Vec<T>) -> Option<Vec<T>> {
        (!chunk.is_empty()).then(|| std::mem::take(chunk))
    }

    fn is_filling(&self, chunk: &Vec<T>) -> bool {
        !chunk.is_empty()
    }
}

/// A key as the time of something that is due. A key of a stream without keys is never later than
/// another.
#[derive(Clone)]
struct Moment<K>(K);

impl<K: Key> Ord for Moment<K> {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0.is_later(&other.0) {
            Ordering::Greater
        } else if other.0.is_later(&self.0) {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

impl<K: Key> PartialOrd for Moment<K> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: Key> PartialEq for Moment<K> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl<K: Key> Eq for Moment<K> {}

struct Group<K, A> {
    /// How many groups started before this one.
    number: u64,
    state: A,
    /// When it ends if no other record comes.
    idle: Option<K>,
    /// Whether it is in the list of the groups that have something to do.
    is_listed: bool,
}

/// `group_by` together with the step after it.
struct Grouped<S, K, T, F, G, P: PerGroup<K, T>> {
    source: Fused<S>,
    group: F,
    capacity: usize,
    idle: Option<IdleEnd<K>>,
    place: Step,
    each: P,
    groups: HashMap<G, Group<K, P::State>>,
    /// How many groups have started so far.
    started: u64,
    /// The groups that have something to do, with a time that is not later than it. A record can only
    /// move it to a later time, so the list is corrected when the time in it comes. For equal times,
    /// the group that started first goes first.
    due: BTreeMap<(Moment<K>, u64), G>,
    /// How many groups have a chunk that is not full.
    filling: usize,
    /// The last item that was read, until everything that is due before it has gone on.
    next: Option<Event<K, T>>,
    /// The latest signal that waits because a chunk is filling.
    signal: Option<K>,
    /// The latest time of a record or a result.
    last: Option<K>,
    /// Set when the input has ended: its last time, until everything that is due up to it has gone on.
    end: Option<Option<K>>,
    /// Set after that: the groups that have not been looked at since then.
    ending: Option<hash_map::IntoIter<G, Group<K, P::State>>>,
    /// The groups that still hold something at the end, in the order of their results.
    unfinished: BTreeMap<(Moment<K>, u64), (G, P::State)>,
    turn: Turn,
}

type Output<K, G, U> = Option<Event<K, (G, U)>>;

impl<S, K, T, F, G, P> Grouped<S, K, T, F, G, P>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(&T) -> G,
    G: Eq + Hash + Clone,
    P: PerGroup<K, T>,
{
    fn add(&mut self, key: K, value: T) -> Result<Output<K, G, P::Output>, Error> {
        let name = (self.group)(&value);
        let is_full = self.groups.len() == self.capacity;
        let group = match self.groups.get_mut(&name) {
            Some(group) => group,
            None if is_full => {
                return Err(Error::new(ErrorKind::CapacityReached, self.place).at_key(&key));
            }
            None => {
                let group = Group {
                    number: self.started,
                    state: self.each.start(),
                    idle: None,
                    is_listed: false,
                };
                self.started += 1;
                self.groups.entry(name.clone()).or_insert(group)
            }
        };
        if let Some(end) = &self.idle {
            let end = end(&key).map_err(|kind| Error::new(kind, self.place).at_key(&key))?;
            group.idle = end;
        }
        self.filling -= usize::from(self.each.is_filling(&group.state));
        let result = self.each.add(&mut group.state, &key, value);
        let value = result.map_err(|kind| Error::new(kind, self.each.step()).at_key(&key))?;
        self.filling += usize::from(self.each.is_filling(&group.state));

        if !group.is_listed {
            if let Some(time) = self.each.due(&group.state, group.idle.as_ref()) {
                self.due.insert((Moment(time), group.number), name.clone());
                group.is_listed = true;
            }
        }
        self.last = Some(key.clone());
        Ok(value.map(|value| Event::Record(key, (name, value))))
    }

    /// Handles the first group in the list up to this time. Returns whether there was one, and its
    /// result.
    fn pop_due(&mut self, time: &K) -> Result<Option<Output<K, G, P::Output>>, Error> {
        let Some(first) = self.due.first_entry() else {
            return Ok(None);
        };
        if first.key().0.0.is_later(time) {
            return Ok(None);
        }
        let ((Moment(listed), number), name) = first.remove_entry();
        let group = self.groups.get_mut(&name).expect("a group in the list");
        let mut due = self.each.due(&group.state, group.idle.as_ref());
        let mut output = None;
        // Otherwise the records since then have moved it to a later time.
        if due.as_ref().is_some_and(|due| !due.is_later(&listed)) {
            self.filling -= usize::from(self.each.is_filling(&group.state));
            let came_to = |time: &K| came_to(&self.source, time);
            let (state, idle) = (&mut group.state, group.idle.as_ref());
            let result = self.each.end(state, &listed, time, came_to, idle);
            let (value, is_over) =
                result.map_err(|kind| Error::new(kind, self.each.step()).at_key(time))?;
            output = value.map(|value| {
                self.last = Some(listed.clone());
                Event::Record(listed, (name.clone(), value))
            });
            if is_over {
                self.groups.remove(&name);
                return Ok(Some(output));
            }
            due = self.each.due(&group.state, group.idle.as_ref());
        }
        group.is_listed = due.is_some();
        if let Some(time) = due {
            self.due.insert((Moment(time), number), name);
        }
        Ok(Some(output))
    }

    /// After the end of the input: looks at one more group. Returns `false` if there was none left.
    ///
    /// There can be many groups, so everything about them goes one by one, also giving up the list of
    /// the times that are due. It has at most one entry for each group.
    fn end_next(&mut self) -> bool {
        self.due.pop_first();
        let Some((name, group)) = self.ending.as_mut().and_then(Iterator::next) else {
            return false;
        };
        let last = self.last.as_ref().expect("a group had a record");
        if let Some(time) = self.each.unfinished(&group.state, last) {
            let place = (Moment(time), group.number);
            self.unfinished.insert(place, (name, group.state));
        }
        true
    }

    /// The next result after the end of the input.
    fn finish(&mut self) -> Output<K, G, P::Output> {
        let ((Moment(key), number), (name, mut state)) = self.unfinished.pop_first()?;
        let value = self.each.finish(&mut state)?;
        if let Some(time) = self.each.unfinished(&state, &key) {
            let place = (Moment(time), number);
            self.unfinished.insert(place, (name.clone(), state));
        }
        Some(Event::Record(key, (name, value)))
    }
}

impl<S: Unpin, K, T, F, G, P: PerGroup<K, T>> Unpin for Grouped<S, K, T, F, G, P> {}

impl<S, K, T, F, G, P> Stream for Grouped<S, K, T, F, G, P>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(&T) -> G,
    G: Eq + Hash + Clone,
    P: PerGroup<K, T>,
{
    type Item = EventResult<K, (G, P::Output)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if this.ending.is_some() {
                if this.end_next() {
                    ready!(this.turn.poll_go_on(cx));
                    continue;
                }
                let last = this.finish();
                let last = last.or_else(|| this.signal.take().map(Event::CompleteTo));
                return Poll::Ready(last.map(Ok));
            }
            if let Some(end) = this.end.take() {
                let result = match &end {
                    Some(time) => this.pop_due(time)?,
                    None => None,
                };
                let Some(result) = result else {
                    this.ending = Some(std::mem::take(&mut this.groups).into_iter());
                    continue;
                };
                this.end = Some(end);
                if result.is_some() {
                    return Poll::Ready(result.map(Ok));
                }
                ready!(this.turn.poll_go_on(cx));
                continue;
            }
            if let Some(item) = this.next.take() {
                let (Event::Record(time, _) | Event::CompleteTo(time)) = &item;
                if matches!(item, Event::Record(..)) {
                    // What was due up to the time of the signal has gone on before.
                    if let Some(signal) = this.signal.take() {
                        this.next = Some(item);
                        return Poll::Ready(Some(Ok(Event::CompleteTo(signal))));
                    }
                }
                let result = match this.pop_due(time) {
                    Ok(Some(result)) => {
                        this.next = Some(item);
                        Ok(result)
                    }
                    Ok(None) => match item {
                        Event::Record(key, value) => this.add(key, value),
                        Event::CompleteTo(key) => {
                            keep_later(&mut this.signal, key);
                            let can_go = this.filling == 0;
                            let signal = this.signal.take_if(|_| can_go);
                            Ok(signal.map(Event::CompleteTo))
                        }
                    },
                    Err(error) => Err(error),
                };
                if let Some(result) = result.transpose() {
                    return Poll::Ready(Some(result));
                }
                ready!(this.turn.poll_go_on(cx));
                continue;
            }
            match ready!(this.source.poll_next_unpin(cx)) {
                Some(Ok(event)) => this.next = Some(event),
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => this.end = Some(this.source.last_time(None).cloned()),
            }
        }
    }
}

impl<S, K, T, F, G, P> Source for Grouped<S, K, T, F, G, P>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    F: FnMut(&T) -> G,
    G: Eq + Hash + Clone,
    P: PerGroup<K, T>,
{
    type Key = K;
    type Record = (G, P::Output);

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.place);
        steps.add(self.each.step());
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}
