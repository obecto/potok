use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::hash::Hash;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;

use crate::chunks::{keep_later, push_last};
use crate::combine::Latest;
use crate::error::{BoxError, Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::Fused;
use crate::select::{after, from_the_first_other, not_among_the_last};
use crate::turn::Turn;
use crate::watch::{Source, Steps};

/// One point in a [`graph`](crate::Pipeline::graph): the input, or the result of a step.
///
/// A handle can be used as often as needed. It is `Copy`, whatever the type of the records is.
///
/// The records themselves must be `Clone + Send + 'static`. Each use of a handle gets its own
/// record: the last one gets the original and the others get a clone, so handing on the record of a
/// handle that is used once makes no copy. A step that remembers records makes copies of its own,
/// and says so in its description. For records that are large, or cannot be cloned, put
/// `.map(Arc::new)` before the graph.
///
/// A handle belongs to the closure that received it and cannot leave it:
///
/// ```compile_fail
/// # use potok::prelude::*;
/// let mut kept = None;
/// let numbers = futures::stream::iter([1, 2, 3]).pipeline();
/// let same = numbers.graph(|n| {
///     kept = Some(n);
///     n
/// });
/// ```
///
/// `K` is the type of the key and `T` the one of the records. A function that takes a handle can leave
/// the key open with `K: Key`, and then works for every stream, also for one without keys. All
/// handles of a graph have the same `K`.
///
/// The last parameter is [`CanFail`] for the result of [`try_map`](Self::try_map), and can be left
/// out otherwise.
pub struct Handle<'g, K, T, M = ()> {
    graph: &'g Builder<K>,
    slot: usize,
    /// The nearest `flatten` before this point.
    items_of: Option<usize>,
    _graph: PhantomData<Brand<'g>>,
    _value: PhantomData<fn() -> (T, M)>,
}

/// Marks a [`Handle`] whose step can fail, so it has [`on_error`](Handle::on_error).
///
/// Apart from that it is a handle like the others. To pass it to a function that takes a
/// `Handle<K, T>`, write the function for any `Handle<K, T, M>`.
pub enum CanFail {}

/// `Cell` makes the lifetime invariant, so handles of two graphs cannot be mixed.
type Brand<'g> = Cell<&'g ()>;

impl<K, T, M> Clone for Handle<'_, K, T, M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K, T, M> Copy for Handle<'_, K, T, M> {}

impl<'g, K: Key, T: Clone + Send + 'static, M> Handle<'g, K, T, M> {
    /// Changes each record.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([20, 25]).pipeline();
    /// let fahrenheit = celsius.graph(|c| c.map(|c| c * 9 / 5 + 32));
    /// assert_eq!(fahrenheit.try_collect::<Vec<_>>().await?, [68, 77]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn map<U>(self, mut f: impl FnMut(T) -> U + Send + 'static) -> Handle<'g, K, U>
    where
        U: Send + 'static,
    {
        self.step(Step::here("map"), move |value| Ok(value.map(&mut f)))
    }

    /// Changes each record with a function that can fail. The first error ends the stream, unless
    /// [`on_error`](Handle::on_error) handles it.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let lines = futures::stream::iter(["20", "broken"]).pipeline();
    /// let mut celsius = lines.graph(|line| line.try_map(|line| line.parse::<i32>()));
    /// assert_eq!(celsius.try_next().await?, Some(20));
    /// let error = celsius.try_next().await.unwrap_err();
    /// assert_eq!(error.step().operator, "try_map");
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn try_map<U, E>(
        self,
        mut f: impl FnMut(T) -> Result<U, E> + Send + 'static,
    ) -> Handle<'g, K, U, CanFail>
    where
        U: Send + 'static,
        E: Into<BoxError>,
    {
        self.step(Step::here("try_map"), move |value| {
            value.map(&mut f).transpose().map_err(Into::into)
        })
        .marked()
    }

    /// Keeps the records that match.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([19, 26, 22]).pipeline();
    /// let warm = celsius.graph(|c| c.filter(|c| *c > 25));
    /// assert_eq!(warm.try_collect::<Vec<_>>().await?, [26]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn filter(self, mut f: impl FnMut(&T) -> bool + Send + 'static) -> Handle<'g, K, T> {
        self.step(Step::here("filter"), move |value| Ok(value.filter(&mut f)))
    }

    /// Changes each record, and leaves out those for which the function returns `None`.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let lines = futures::stream::iter(["19", "no signal", "26"]).pipeline();
    /// let celsius = lines.graph(|line| line.filter_map(|line| line.parse::<i32>().ok()));
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [19, 26]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn filter_map<U>(
        self,
        mut f: impl FnMut(T) -> Option<U> + Send + 'static,
    ) -> Handle<'g, K, U>
    where
        U: Send + 'static,
    {
        self.step(Step::here("filter_map"), move |value| {
            Ok(value.and_then(&mut f))
        })
    }

    /// Leaves out the first `count` records, like [`Pipeline::skip`](crate::Pipeline::skip).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let levels = futures::stream::iter([3, 1, 5]).pipeline();
    /// // The first records only warm up the running value.
    /// let highest = levels.graph(|level| {
    ///     level.accumulate(0, |highest, level| *highest = level.max(*highest)).skip(2)
    /// });
    /// assert_eq!(highest.try_collect::<Vec<_>>().await?, [5]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn skip(self, count: usize) -> Handle<'g, K, T> {
        let mut keep = after(count);
        self.step(
            Step::here("skip"),
            move |value| Ok(value.filter(|_| keep())),
        )
    }

    /// Leaves out the records before the first one that does not match, like
    /// [`Pipeline::skip_while`](crate::Pipeline::skip_while).
    #[track_caller]
    pub fn skip_while(self, f: impl FnMut(&T) -> bool + Send + 'static) -> Handle<'g, K, T> {
        let mut keep = from_the_first_other(f);
        self.step(Step::here("skip_while"), move |value| {
            Ok(value.filter(&mut keep))
        })
    }

    /// Leaves out a record that is equal to one of the last `count` different ones, like
    /// [`Pipeline::unique`](crate::Pipeline::unique).
    ///
    /// # Panics
    ///
    /// If the count is 0.
    #[track_caller]
    pub fn unique(self, count: usize) -> Handle<'g, K, T>
    where
        T: Eq + Hash,
    {
        let mut is_new = not_among_the_last(count);
        self.step(Step::here("unique"), move |value| {
            Ok(value.filter(&mut is_new))
        })
    }

    /// Keeps a state, updates it with each record and sends the new value.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let levels = futures::stream::iter([3, 1, 5, 4]).pipeline();
    /// let below_the_highest = levels.graph(|level| {
    ///     let highest = level.accumulate(0, |highest, level| *highest = level.max(*highest));
    ///     highest.combine_latest(level).map(|(highest, level)| highest - level)
    /// });
    /// assert_eq!(below_the_highest.try_collect::<Vec<_>>().await?, [0, 2, 0, 1]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn accumulate<A>(
        self,
        mut state: A,
        mut f: impl FnMut(&mut A, T) + Send + 'static,
    ) -> Handle<'g, K, A>
    where
        A: Clone + Send + 'static,
    {
        self.step(Step::here("accumulate"), move |value| {
            Ok(value.map(|value| {
                f(&mut state, value);
                state.clone()
            }))
        })
    }

    /// Puts every `size` records into a list. The last one can be shorter.
    ///
    /// For the other branches the records that only fill a chunk are left out, as with
    /// [`filter`](Self::filter). When the input ends, the unfinished chunks of all branches go
    /// through the graph together. Their results have the key of the last record that the graph
    /// received.
    ///
    /// A [`CompleteTo`](crate::Event::CompleteTo) that comes while any chunk is filling waits for the
    /// next record that the graph receives or for the end of the input.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([20, 24, 22, 25, 21]).pipeline();
    /// let summary = readings.graph(|r| {
    ///     let average = r.chunks(2).map(|c| c.iter().sum::<i32>() / c.len() as i32);
    ///     let count = r.accumulate(0, |count, _| *count += 1);
    ///     average.with_latest_from(count)
    /// });
    /// assert_eq!(summary.try_collect::<Vec<_>>().await?, [(22, 2), (23, 4), (21, 5)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn chunks(self, size: usize) -> Handle<'g, K, Vec<T>> {
        assert!(size > 0, "a chunk needs room for at least one record");
        let (input, items_of) = (self.slot, self.items_of);
        let mut program = self.graph.0.borrow_mut();
        let output = program.connect::<T, Vec<T>>(input);
        let mut chunk = Vec::new();
        program.add(Step::here("chunks"), move |slots| {
            if let Some(value) = slots.take::<T>(input) {
                slots.filling += usize::from(chunk.is_empty());
                chunk.push(value);
            }
            let last = slots.finish == Some(items_of) && !chunk.is_empty();
            let value = (last || chunk.len() == size).then(|| std::mem::take(&mut chunk));
            slots.filling -= usize::from(value.is_some());
            slots.put(output, value);
            Ok(())
        });
        self.at(output, items_of)
    }

    /// The last `size` records, each time a new one comes. The first result comes when there are so
    /// many.
    ///
    /// The step remembers the records and makes a copy of them for each result.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let readings = futures::stream::iter([20, 23, 29, 20]).pipeline();
    /// let above_average = readings.graph(|r| {
    ///     let average = r.sliding(2).map(|last| last.iter().sum::<i32>() / 2);
    ///     r.combine_latest(average).map(|(now, average)| now - average)
    /// });
    /// assert_eq!(above_average.try_collect::<Vec<_>>().await?, [2, 3, -4]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn sliding(self, size: usize) -> Handle<'g, K, Vec<T>> {
        assert!(size > 0, "`sliding` needs at least one record");
        let mut last = Vec::new();
        self.step(Step::here("sliding"), move |value| {
            Ok(value.and_then(|value| push_last(&mut last, size, value)))
        })
    }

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
    /// let totals = rain.graph(|r| {
    ///     let place = r.group_by(|r| r.0, 100).accumulate(0, |total, r| *total += r.1);
    ///     let all = r.accumulate(0, |total, r| *total += r.1);
    ///     place.combine_latest(all).map(|((place, total), all)| (place, total, all))
    /// });
    /// let totals: Vec<_> = totals.try_collect().await?;
    /// assert_eq!(totals, [("north", 2, 2), ("south", 1, 3), ("north", 5, 6)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// The groups in a graph do not end. For groups that end, or for chunks and windows of groups,
    /// use [`Pipeline::group_by`](crate::Pipeline::group_by) before the graph.
    ///
    /// # Errors
    ///
    /// One more group ends the stream with an error of the kind
    /// [`CapacityReached`](ErrorKind::CapacityReached).
    ///
    /// # Panics
    ///
    /// If the capacity is 0.
    #[track_caller]
    pub fn group_by<G>(
        self,
        mut group: impl FnMut(&T) -> G + Send + 'static,
        capacity: usize,
    ) -> GroupHandle<'g, K, G, T>
    where
        G: Eq + Hash + Clone + Send + 'static,
    {
        assert!(capacity > 0, "`group_by` needs room for at least one group");
        let place = Step::here("group_by");
        let mut numbers = HashMap::new();
        let records = self.step(place, move |value| {
            let Some(value) = value else { return Ok(None) };
            let name = group(&value);
            let count = numbers.len();
            let number = match numbers.get(&name) {
                Some(number) => *number,
                None if count == capacity => {
                    return Err(Error::new(ErrorKind::CapacityReached, place).into());
                }
                None => {
                    numbers.insert(name.clone(), count);
                    count
                }
            };
            Ok(Some((name, number, value)))
        });
        GroupHandle { records }
    }

    /// Turns records that hold several items into separate records.
    ///
    /// Each item goes through all the following steps before the next one starts.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let packets = futures::stream::iter([vec![1, 2], vec![], vec![3]]).pipeline();
    /// let numbers = packets.graph(|packet| packet.flatten().map(|n| n * 10));
    /// assert_eq!(numbers.try_collect::<Vec<_>>().await?, [10, 20, 30]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn flatten(self) -> Handle<'g, K, T::Item>
    where
        T: IntoIterator<Item: Send + 'static, IntoIter: Send + 'static>,
    {
        let input = self.slot;
        let mut program = self.graph.0.borrow_mut();
        let node = program.nodes.len();
        let output = program.connect::<T, T::Item>(input);
        let mut items: Option<T::IntoIter> = None;
        program.add(Step::here("flatten"), move |slots| {
            if let Some(value) = slots.take::<T>(input) {
                items = Some(value.into_iter());
            } else if slots.resume != Some(node) {
                slots.put::<T::Item>(output, None);
                return Ok(());
            }
            let item = items.as_mut().and_then(Iterator::next);
            // The next item is not asked for before this one has gone through the graph.
            if item.is_some() {
                slots.unfinished.push(node);
            } else {
                items = None;
            }
            slots.put(output, item);
            Ok(())
        });
        program.flattens.push(node);
        self.at(output, Some(node))
    }

    /// The latest value of both branches, each time one of them has a new one.
    ///
    /// Branches that come from the same record meet again after both have handled it, so the result
    /// never combines the new value of one with the old value of the other.
    ///
    /// If one branch leaves the record out, for example with `filter`, its latest value is the one
    /// from an earlier record. The step remembers both values and makes a copy of them for each
    /// result.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let levels = futures::stream::iter([1, 8, 3, 9]).pipeline();
    /// let with_last_high = levels.graph(|level| {
    ///     let high = level.filter(|level| *level > 5);
    ///     level.combine_latest(high)
    /// });
    /// // There is no high level yet at the first record. The last one changes both branches, and there
    /// // is no `(9, 8)` in between.
    /// assert_eq!(with_last_high.try_collect::<Vec<_>>().await?, [(8, 8), (3, 8), (9, 9)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// When exactly one of the branches went through [`flatten`](Self::flatten), or both went
    /// through a different one, while the graph is built. One branch then has several records where
    /// the other has a single one, and there is no "same record" at which they could meet.
    #[track_caller]
    pub fn combine_latest<U, N>(self, other: Handle<'g, K, U, N>) -> Handle<'g, K, (T, U)>
    where
        U: Clone + Send + 'static,
    {
        let mut latest = Latest::new();
        self.join("combine_latest", other, move |left, right| {
            latest.update(left, right)
        })
    }

    /// Each record of this branch with the latest value of the other one.
    ///
    /// Both branches handle a record before they meet, so a value that the other branch has for
    /// the same record is already the latest one. If it leaves the record out, the value is the one
    /// from an earlier record. The step remembers it and makes a copy for each result.
    ///
    /// A new value of the other branch alone gives no result. Records that come before its first
    /// value are skipped.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let levels = futures::stream::iter([1, 8, 3, 9]).pipeline();
    /// let high = levels.graph(|level| {
    ///     let count = level.accumulate(0, |count, _| *count += 1);
    ///     level.filter(|level| *level > 5).with_latest_from(count)
    /// });
    /// assert_eq!(high.try_collect::<Vec<_>>().await?, [(8, 2), (9, 4)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// When the branches went through different [`flatten`](Self::flatten) steps, as in
    /// [`combine_latest`](Self::combine_latest).
    #[track_caller]
    pub fn with_latest_from<U, N>(self, other: Handle<'g, K, U, N>) -> Handle<'g, K, (T, U)>
    where
        U: Clone + Send + 'static,
    {
        let mut latest = None;
        self.join("with_latest_from", other, move |main, other| {
            if other.is_some() {
                latest = other;
            }
            let main = main?;
            latest.clone().map(|latest| (main, latest))
        })
    }

    /// The common form of the steps where two branches meet.
    #[track_caller]
    fn join<U, N, V>(
        self,
        operator: &'static str,
        other: Handle<'g, K, U, N>,
        mut f: impl FnMut(Option<T>, Option<U>) -> Option<V> + Send + 'static,
    ) -> Handle<'g, K, V>
    where
        U: Clone + Send + 'static,
        V: Send + 'static,
    {
        assert!(
            self.items_of == other.items_of,
            "`{operator}` joins branches that went through different `flatten` steps; \
             flatten before the branches split or after they meet"
        );
        let (left, right) = (self.slot, other.slot);
        let mut program = self.graph.0.borrow_mut();
        program.slots.add_use::<U>(right);
        let output = program.connect::<T, V>(left);
        program.add(Step::here(operator), move |slots| {
            let value = f(slots.take::<T>(left), slots.take::<U>(right));
            slots.put(output, value);
            Ok(())
        });
        self.at(output, self.items_of)
    }

    fn step<U: Send + 'static>(
        self,
        step: Step,
        mut f: impl FnMut(Option<T>) -> Result<Option<U>, BoxError> + Send + 'static,
    ) -> Handle<'g, K, U> {
        let input = self.slot;
        let mut program = self.graph.0.borrow_mut();
        let output = program.connect::<T, U>(input);
        program.add(step, move |slots| {
            let value = f(slots.take::<T>(input))?;
            slots.put(output, value);
            Ok(())
        });
        self.at(output, self.items_of)
    }

    fn at<U>(self, slot: usize, items_of: Option<usize>) -> Handle<'g, K, U> {
        Handle {
            graph: self.graph,
            slot,
            items_of,
            _graph: PhantomData,
            _value: PhantomData,
        }
    }
}

/// The records of each group in a graph, from [`Handle::group_by`]. The next step is still to be
/// said.
///
/// Unlike a [`Handle`], it can be used only once, and that step takes it. For two steps, call
/// `group_by` twice, or use the result of the first step again.
#[must_use = "the next step says what to do with each group"]
pub struct GroupHandle<'g, K, G, T> {
    /// Each record with its group and the number of the group, counted from 0 in the order in which
    /// they appeared.
    records: Handle<'g, K, (G, usize, T)>,
}

impl<'g, K, G, T> GroupHandle<'g, K, G, T>
where
    K: Key,
    G: Clone + Send + 'static,
    T: Clone + Send + 'static,
{
    /// Like [`Handle::accumulate`], with a state for each group. Every group begins with a copy of
    /// `start`.
    #[track_caller]
    pub fn accumulate<A>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T) + Send + 'static,
    ) -> Handle<'g, K, (G, A)>
    where
        A: Clone + Send + 'static,
    {
        self.each(Step::here("accumulate"), start, move |state, value| {
            f(state, value);
            Some(state.clone())
        })
    }

    /// Like [`Handle::sliding`], with the last records of each group.
    ///
    /// # Panics
    ///
    /// If the size is 0.
    #[track_caller]
    pub fn sliding(self, size: usize) -> Handle<'g, K, (G, Vec<T>)> {
        assert!(size > 0, "`sliding` needs at least one record");
        self.each(Step::here("sliding"), Vec::new(), move |last, value| {
            push_last(last, size, value)
        })
    }

    fn each<A, U>(
        self,
        step: Step,
        start: A,
        mut f: impl FnMut(&mut A, T) -> Option<U> + Send + 'static,
    ) -> Handle<'g, K, (G, U)>
    where
        A: Clone + Send + 'static,
        U: Send + 'static,
    {
        // By the number of the group.
        let mut states = Vec::new();
        self.records.step(step, move |record| {
            let Some((name, number, value)) = record else {
                return Ok(None);
            };
            if number == states.len() {
                states.push(start.clone());
            }
            Ok(f(&mut states[number], value).map(|value| (name, value)))
        })
    }
}

impl<'g, K: Key, T> Handle<'g, K, T, CanFail> {
    /// Decides what happens when the function of this [`try_map`](Self::try_map) fails.
    ///
    /// `g` gets the error, with the key of the record, and returns the value to go on with,
    /// `Ok(None)` to skip the record, or the error that ends the stream. It is the same as
    /// [`Pipeline::on_error`](crate::Pipeline::on_error).
    ///
    /// For the other branches a skipped record is one that this branch leaves out, as with
    /// [`filter`](Self::filter).
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let lines = futures::stream::iter(["20", "broken", "22"]).pipeline();
    /// let celsius = lines.graph(|line| {
    ///     let number = line.accumulate(0, |number, _| *number += 1);
    ///     let celsius = line.try_map(|line| line.parse::<i32>()).on_error(|_| Ok(None));
    ///     celsius.with_latest_from(number)
    /// });
    /// assert_eq!(celsius.try_collect::<Vec<_>>().await?, [(20, 1), (22, 3)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// The error belongs to the step, so this holds for every use of its result, also for one that
    /// was made from a copy of the handle before.
    ///
    /// # Panics
    ///
    /// When the step already has an `on_error`, while the graph is built.
    #[track_caller]
    pub fn on_error(
        self,
        mut g: impl FnMut(Error) -> Result<Option<T>, BoxError> + Send + 'static,
    ) -> Handle<'g, K, T>
    where
        T: Send + 'static,
    {
        let output = self.slot;
        let mut program = self.graph.0.borrow_mut();
        let node = program.node_of(output);
        assert!(
            node.on_error.is_none(),
            "{} already has an `on_error`",
            node.step
        );
        let step = node.step;
        node.on_error = Some(Box::new(move |error, slots| {
            let value = g(error).map_err(|error| Error::step_failed(step, error))?;
            slots.put(output, value);
            Ok(())
        }));
        self.marked()
    }
}

impl<'g, K, T, M> Handle<'g, K, T, M> {
    fn marked<N>(self) -> Handle<'g, K, T, N> {
        Handle {
            graph: self.graph,
            slot: self.slot,
            items_of: self.items_of,
            _graph: PhantomData,
            _value: PhantomData,
        }
    }
}

struct Builder<K>(RefCell<Program<K>>);

/// A step of a graph. It reads its slots and fills exactly one.
struct Node<K> {
    step: Step,
    run: Run<K>,
    /// Fills the slot in place of `run` when that fails.
    on_error: Option<OnError<K>>,
}

type Run<K> = Box<dyn FnMut(&mut Slots<K>) -> Result<(), BoxError> + Send>;
type OnError<K> = Box<dyn FnMut(Error, &mut Slots<K>) -> Result<(), Error> + Send>;

/// The steps of a graph in the order in which they were added.
///
/// A step can only use handles that already exist, so this order always runs a step after
/// everything it depends on.
struct Program<K> {
    nodes: Vec<Node<K>>,
    slots: Slots<K>,
    /// The `flatten` steps.
    flattens: Vec<usize>,
    /// How many passes there were after the end of the input.
    finished: usize,
}

impl<K: Key> Program<K> {
    /// Adds a slot for the result of a step that reads `input`.
    fn connect<T: Send + 'static, U: Send + 'static>(&mut self, input: usize) -> usize {
        self.slots.add_use::<T>(input);
        self.slots.add::<U>()
    }

    fn add(
        &mut self,
        step: Step,
        run: impl FnMut(&mut Slots<K>) -> Result<(), BoxError> + Send + 'static,
    ) {
        self.nodes.push(Node {
            step,
            run: Box::new(run),
            on_error: None,
        });
    }

    /// The step that fills a slot. The first slot is the input, and each step has added one.
    fn node_of(&mut self, slot: usize) -> &mut Node<K> {
        &mut self.nodes[slot - 1]
    }

    /// Runs every step once, for the record in the first slot or, without one, for the next item of an
    /// unfinished `flatten`.
    fn run<U: Send + 'static>(&mut self, output: usize) -> Result<Option<U>, Error> {
        for node in &mut self.nodes {
            if let Err(cause) = (node.run)(&mut self.slots) {
                match &mut node.on_error {
                    Some(handle) => {
                        let error = Error::caused_by(node.step, cause).at_key(self.slots.key());
                        handle(error, &mut self.slots)
                            // An error that `handle` made itself has no key yet.
                            .map_err(|error| error.at_key(self.slots.key()))?;
                    }
                    None => {
                        return Err(Error::step_failed(node.step, cause).at_key(self.slots.key()));
                    }
                }
            }
        }
        // Every other reader has had its turn, so this one gets the original without a clone.
        Ok(self.slots.slot::<U>(output).value.take())
    }

    /// After the end of the input: prepares the next pass in which unfinished chunks go on. Returns
    /// whether there is one.
    ///
    /// The first pass is for the chunks of records, and each one after it for the chunks of the items
    /// of one `flatten`. By then the chunks before that step have gone through it.
    fn finish(&mut self) -> bool {
        if self.slots.filling == 0 {
            return false;
        }
        let mut passes = std::iter::once(None).chain(self.flattens.iter().copied().map(Some));
        self.slots.finish = passes.nth(self.finished);
        self.finished += 1;
        self.slots.finish.is_some()
    }

    /// Continues the innermost `flatten` that still has items. Returns whether there is one.
    fn resume(&mut self) -> bool {
        self.slots.resume = self.slots.unfinished.pop();
        self.slots.resume.is_some()
    }
}

/// The values that the steps of a graph pass to each other while one record goes through it.
struct Slots<K> {
    values: Vec<Box<dyn Any + Send>>,
    /// The key of the record that is going through the graph.
    key: Option<K>,
    /// The `flatten` whose next item goes through the graph now.
    resume: Option<usize>,
    /// The `flatten` steps that may still have items, the innermost last.
    unfinished: Vec<usize>,
    /// How many `chunks` steps have an unfinished chunk.
    filling: usize,
    /// Set after the end of the input: the unfinished chunks go on whose records are the items of this
    /// `flatten`, or `Some(None)` for those that are not after one. They get no more records then.
    finish: Option<Option<usize>>,
}

struct Slot<T> {
    value: Option<T>,
    /// How many steps read the value, and how many of them have not done so yet.
    uses: usize,
    left: usize,
}

impl<K: Key> Slots<K> {
    fn key(&self) -> &K {
        self.key.as_ref().expect("a record set the key")
    }

    fn add<T: Send + 'static>(&mut self) -> usize {
        self.values.push(Box::new(Slot::<T> {
            value: None,
            uses: 0,
            left: 0,
        }));
        self.values.len() - 1
    }

    fn slot<T: 'static>(&mut self, index: usize) -> &mut Slot<T> {
        self.values[index]
            .downcast_mut()
            .expect("a handle has the type of its slot")
    }

    fn add_use<T: 'static>(&mut self, index: usize) {
        self.slot::<T>(index).uses += 1;
    }

    fn put<T: 'static>(&mut self, index: usize, value: Option<T>) {
        let slot = self.slot(index);
        slot.value = value;
        slot.left = slot.uses;
    }

    /// The value for one reader: the original for the last one, a clone for the others.
    fn take<T: Clone + 'static>(&mut self, index: usize) -> Option<T> {
        let slot = self.slot::<T>(index);
        slot.left -= 1;
        if slot.left == 0 {
            slot.value.take()
        } else {
            slot.value.clone()
        }
    }
}

pub(crate) struct Graph<S, K, T, U> {
    source: Fused<S>,
    program: Program<K>,
    output: usize,
    /// The latest signal that came while a chunk was filling. It goes on before the next record,
    /// which is later, so its results are later too. At the end of the input it goes on last, and
    /// after an error not at all.
    signal: Option<K>,
    /// Whether the next record is in the first slot already, because a signal went on before it.
    has_record: bool,
    ended: bool,
    turn: Turn,
    _marker: PhantomData<fn(T) -> U>,
}

impl<S, K, T, U> Graph<S, K, T, U>
where
    K: Key,
    T: Clone + Send + 'static,
    U: Send + 'static,
{
    pub(crate) fn new<M>(
        source: Fused<S>,
        build: impl for<'g> FnOnce(Handle<'g, K, T>) -> Handle<'g, K, U, M>,
    ) -> Self {
        let mut slots = Slots {
            values: Vec::new(),
            key: None,
            resume: None,
            unfinished: Vec::new(),
            filling: 0,
            finish: None,
        };
        let input = slots.add::<T>();
        let builder = Builder(RefCell::new(Program {
            nodes: Vec::new(),
            slots,
            flattens: Vec::new(),
            finished: 0,
        }));
        let input = Handle {
            graph: &builder,
            slot: input,
            items_of: None,
            _graph: PhantomData,
            _value: PhantomData,
        };
        let output = build(input).slot;
        let mut program = builder.0.into_inner();
        program.slots.add_use::<U>(output);
        Self {
            source,
            program,
            output,
            signal: None,
            has_record: false,
            ended: false,
            turn: Turn::default(),
            _marker: PhantomData,
        }
    }
}

impl<S: Unpin, K, T, U> Unpin for Graph<S, K, T, U> {}

impl<S, K, T, U> Stream for Graph<S, K, T, U>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    T: Clone + Send + 'static,
    U: Send + 'static,
{
    type Item = EventResult<K, U>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if std::mem::take(&mut this.has_record) {
                // It only had to wait for the signal.
            } else if this.program.resume() {
                this.program.slots.put::<T>(0, None);
            } else if this.ended {
                if !this.program.finish() {
                    let signal = this.signal.take().map(Event::CompleteTo);
                    return Poll::Ready(signal.map(Ok));
                }
                this.program.slots.put::<T>(0, None);
            } else {
                match ready!(Pin::new(&mut this.source).poll_next(cx)) {
                    Some(Ok(Event::Record(key, value))) => {
                        this.program.slots.put(0, Some(value));
                        this.program.slots.key = Some(key);
                        if let Some(signal) = this.signal.take() {
                            this.has_record = true;
                            return Poll::Ready(Some(Ok(Event::CompleteTo(signal))));
                        }
                    }
                    Some(Ok(Event::CompleteTo(key))) => {
                        if this.program.slots.filling == 0 {
                            return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                        }
                        keep_later(&mut this.signal, key);
                        ready!(this.turn.poll_go_on(cx));
                        continue;
                    }
                    Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                    None => {
                        this.ended = true;
                        continue;
                    }
                }
            }
            match this.program.run::<U>(this.output) {
                Ok(Some(value)) => {
                    let key = this.program.slots.key().clone();
                    return Poll::Ready(Some(Ok(Event::Record(key, value))));
                }
                Ok(None) => ready!(this.turn.poll_go_on(cx)),
                Err(error) => return Poll::Ready(Some(Err(error))),
            }
        }
    }
}

impl<S, K, T, U> Source for Graph<S, K, T, U>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    T: Clone + Send + 'static,
    U: Send + 'static,
{
    type Key = K;
    type Record = U;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        for node in &self.program.nodes {
            steps.add(node.step);
        }
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}
