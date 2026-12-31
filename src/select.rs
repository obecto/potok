//! Keeping some of the records.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::chunks::keep_later;
use crate::error::Step;
use crate::event::{Event, EventResult, Key};
use crate::pipeline::{Fused, Noted, Pipeline};
use crate::watch::{Source, Steps};

impl<S, K, T> Pipeline<S>
where
    S: Source<Key = K, Record = T>,
    K: Key,
{
    /// Ends the stream after the first `count` records.
    ///
    /// It ends together with the last of them: the input is dropped then and not asked for another
    /// one. With 0 the input is not read at all.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([19, 26, 22, 28]).pipeline();
    /// assert_eq!(celsius.take(2).try_collect::<Vec<_>>().await?, [19, 26]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn take(self, count: usize) -> Pipeline<impl Source<Key = K, Record = T>> {
        let mut source = self.into_fused();
        if count == 0 {
            source.close_at(None);
        }
        let mut left = count;
        let keep = move |_: &T| {
            left -= 1;
            if left == 0 { Keep::Last } else { Keep::Yes }
        };
        Pipeline::new(Take::new(source, keep, Step::here("take")))
    }

    /// Ends the stream at the first record that does not match. That record is left out.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([19, 22, 26, 21]).pipeline();
    /// let before_the_heat = celsius.take_while(|c| *c < 25);
    /// assert_eq!(before_the_heat.try_collect::<Vec<_>>().await?, [19, 22]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn take_while(
        self,
        mut f: impl FnMut(&T) -> bool,
    ) -> Pipeline<impl Source<Key = K, Record = T>> {
        let keep = move |value: &T| if f(value) { Keep::Yes } else { Keep::No };
        Pipeline::new(Take::new(self.into_fused(), keep, Step::here("take_while")))
    }

    /// Ends the stream when another one sends its first record.
    ///
    /// If both have a record ready, the other stream goes first. A
    /// [`CompleteTo`](Event::CompleteTo) of the other stream does not count, and neither does its
    /// end: this stream then goes on to its own end. An error of the other stream ends this one.
    ///
    /// It responds to the order of arrival, so the result can differ between runs.
    ///
    /// It copies the key of each record and keeps the last copy, so a key that is costly to copy makes
    /// this step slower.
    ///
    /// ```
    /// use futures::{StreamExt, TryStreamExt, channel::mpsc};
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let (stop, stopped) = mpsc::unbounded();
    /// let celsius = futures::stream::iter([19, 26]).chain(futures::stream::pending());
    /// let mut celsius = celsius.pipeline().take_until(stopped.pipeline());
    /// assert_eq!(celsius.try_next().await?, Some(19));
    /// assert_eq!(celsius.try_next().await?, Some(26));
    ///
    /// stop.unbounded_send("the door is open").unwrap();
    /// assert_eq!(celsius.try_next().await?, None);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn take_until<R, K2>(self, other: Pipeline<R>) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        R: Source<Key = K2>,
    {
        Pipeline::new(TakeUntil {
            source: Noted::new(self.into_fused()),
            other,
            last: None,
            step: Step::here("take_until"),
        })
    }

    /// Leaves out the first `count` records.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([19, 26, 22, 28]).pipeline();
    /// assert_eq!(celsius.skip(2).try_collect::<Vec<_>>().await?, [22, 28]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn skip(self, count: usize) -> Pipeline<impl Source<Key = K, Record = T>> {
        let mut keep = after(count);
        self.each(Step::here("skip"), move |_, value| {
            Ok(keep().then_some(value))
        })
    }

    /// Leaves out the records before the first one that does not match.
    ///
    /// From that one on, every record goes on, and the function is not called any more.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([19, 22, 26, 21]).pipeline();
    /// let since_the_heat = celsius.skip_while(|c| *c < 25);
    /// assert_eq!(since_the_heat.try_collect::<Vec<_>>().await?, [26, 21]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn skip_while(
        self,
        f: impl FnMut(&T) -> bool,
    ) -> Pipeline<impl Source<Key = K, Record = T>> {
        let mut keep = from_the_first_other(f);
        self.each(Step::here("skip_while"), move |_, value| {
            Ok(keep(&value).then_some(value))
        })
    }

    /// Leaves out a record that is equal to the previous one.
    ///
    /// It compares only the records, not their keys, and the first one always goes on. A
    /// [`Window`](crate::Window) is a record with its start and end, so take its value with
    /// `map(|w| w.value)` first if only the value matters.
    ///
    /// It keeps a copy of the last record that went on.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let celsius = futures::stream::iter([20.5, 20.5, 21.0, 21.0, 20.5]).pipeline();
    /// assert_eq!(celsius.changes().try_collect::<Vec<_>>().await?, [20.5, 21.0, 20.5]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    #[track_caller]
    pub fn changes(self) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        T: PartialEq + Clone,
    {
        let mut last = None;
        self.each(Step::here("changes"), move |_, value| {
            Ok(keep_change(&mut last, value))
        })
    }

    /// Leaves out a record that is equal to one of the last `count` different records of the input.
    ///
    /// The records that are left out count too. So one that comes often stays known, and one that comes
    /// again after `count` others does not.
    ///
    /// It keeps two copies of each of the last `count` different records.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let seen = futures::stream::iter(["Ada", "Bo", "Ada", "Cy", "Ada", "Bo"]).pipeline();
    /// // Bo comes again after two others.
    /// assert_eq!(seen.unique(2).try_collect::<Vec<_>>().await?, ["Ada", "Bo", "Cy", "Bo"]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the count is 0.
    #[track_caller]
    pub fn unique(self, count: usize) -> Pipeline<impl Source<Key = K, Record = T>>
    where
        T: Eq + Hash + Clone,
    {
        let mut is_new = not_among_the_last(count);
        self.each(Step::here("unique"), move |_, value| {
            Ok(is_new(&value).then_some(value))
        })
    }
}

/// Whether more than `count` records have come, each time one comes.
pub(crate) fn after(count: usize) -> impl FnMut() -> bool {
    let mut left = count;
    move || {
        let keep = left == 0;
        left = left.saturating_sub(1);
        keep
    }
}

/// Whether there has been a record that does not match, with this one.
pub(crate) fn from_the_first_other<T>(mut f: impl FnMut(&T) -> bool) -> impl FnMut(&T) -> bool {
    let mut found = false;
    move |value| {
        found = found || !f(value);
        found
    }
}

/// Gives the record on if it differs from the last one, and remembers it then.
pub(crate) fn keep_change<T: PartialEq + Clone>(last: &mut Option<T>, value: T) -> Option<T> {
    if last.as_ref() == Some(&value) {
        return None;
    }
    *last = Some(value.clone());
    Some(value)
}

/// Whether a record is not among the last `count` different ones.
#[track_caller]
pub(crate) fn not_among_the_last<T: Eq + Hash + Clone>(count: usize) -> impl FnMut(&T) -> bool {
    assert!(count > 0, "`unique` needs room for at least one record");
    // When each of them came last, and the same the other way round.
    let mut times = HashMap::new();
    let mut last = BTreeMap::new();
    let mut now = 0_u64;
    move |value| {
        now += 1;
        if let Some(time) = times.get_mut(value) {
            let known = last.remove(time).expect("each time has a record");
            last.insert(now, known);
            *time = now;
            return false;
        }
        if times.len() == count {
            let (_, oldest) = last.pop_first().expect("there is room for one record");
            times.remove(&oldest);
        }
        times.insert(value.clone(), now);
        last.insert(now, value.clone());
        true
    }
}

enum Keep {
    Yes,
    /// Keeps this record and ends the stream.
    Last,
    /// Ends the stream before this record.
    No,
}

struct Take<S, F> {
    source: Fused<S>,
    keep: F,
    step: Step,
}

impl<S, F> Take<S, F> {
    fn new(source: Fused<S>, keep: F, step: Step) -> Self {
        Self { source, keep, step }
    }
}

impl<S: Unpin, F> Unpin for Take<S, F> {}

impl<S, F, K, T> Stream for Take<S, F>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(&T) -> Keep,
    K: Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = ready!(self.source.poll_next_unpin(cx));
        if let Some(Ok(Event::Record(key, value))) = &item {
            match (self.keep)(value) {
                Keep::Yes => {}
                Keep::Last => {
                    self.source.close_at(Some(key));
                }
                Keep::No => {
                    self.source.close_at(Some(key));
                    return Poll::Ready(None);
                }
            }
        }
        Poll::Ready(item)
    }
}

impl<S, F, K, T> Source for Take<S, F>
where
    S: Source<Key = K, Record = T>,
    F: FnMut(&T) -> Keep,
    K: Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}

struct TakeUntil<S, R, K> {
    source: Noted<S, K>,
    /// The stream that can end this one.
    other: Pipeline<R>,
    /// The latest time so far.
    last: Option<K>,
    step: Step,
}

impl<S: Unpin, R: Unpin, K> Unpin for TakeUntil<S, R, K> {}

impl<S, R, K, K2, T> Stream for TakeUntil<S, R, K>
where
    S: Source<Key = K, Record = T>,
    R: Source<Key = K2>,
    K: Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        match this.other.poll_record(cx) {
            Poll::Ready(Some(Ok(_))) => {
                this.source.close_at(this.last.as_ref());
                return Poll::Ready(None);
            }
            Poll::Ready(Some(Err(error))) => {
                // Its key is a time of the other stream, not one of the result.
                return Poll::Ready(Some(Err(error.without_place())));
            }
            // The other stream may also have ended. Then this one goes on to its own end.
            Poll::Ready(None) | Poll::Pending => {}
        }
        let item = ready!(this.source.poll_next_unpin(cx));
        if let Some(Ok(Event::Record(key, _) | Event::CompleteTo(key))) = &item {
            keep_later(&mut this.last, key.clone());
        }
        Poll::Ready(item)
    }
}

impl<S, R, K, K2, T> Source for TakeUntil<S, R, K>
where
    S: Source<Key = K, Record = T>,
    R: Source<Key = K2>,
    K: Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        self.source.list(steps);
        self.other.list(steps);
        steps.add(self.step);
    }

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        self.source.last_time(limit)
    }
}
