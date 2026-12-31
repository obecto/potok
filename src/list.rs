//! `merge` and `union` over a list of inputs.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::error::Step;
use crate::event::{Event, EventResult, Key, Unkeyed};
use crate::last_time::LastTime;
use crate::merge::Merge;
use crate::pipeline::{Fused, Pipeline};
use crate::watch::{Source, Steps};

/// The records of all inputs in the order of their keys. For equal keys, the input that is listed
/// first goes first.
///
/// The result is the same as with [`a.merge(b).merge(c)`](Pipeline::merge), which describes the
/// rules. An empty list gives a stream that ends at once.
///
/// An error has the position of its input in the list, see
/// [`Error::input_index`](crate::Error::input_index). Inputs that are built differently become one
/// type with [`boxed`](Pipeline::boxed).
///
/// ```
/// use futures::TryStreamExt;
/// use potok::prelude::*;
///
/// # futures::executor::block_on(async {
/// let rooms = [vec![1, 5], vec![2, 4], vec![3]];
/// let rooms = rooms.map(|times| futures::stream::iter(times).keyed(|time| *time));
/// assert_eq!(merge(rooms).try_collect::<Vec<_>>().await?, [1, 2, 3, 4, 5]);
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
#[track_caller]
pub fn merge<S, K, T>(inputs: impl IntoIterator<Item = Pipeline<S>>) -> Pipeline<MergeList<S, K, T>>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    let step = Step::here("merge");
    let inputs = inputs.into_iter().enumerate();
    let mut nodes: Vec<_> = inputs
        .map(|(index, input)| Node::Input(index, input.into_fused()))
        .collect();
    // Neighbors are merged until one is left. Each record then passes few merges, also in a long
    // list, and neighbors keep the order of the list.
    while nodes.len() > 1 {
        let mut rest = nodes.into_iter();
        nodes = Vec::with_capacity(rest.len().div_ceil(2));
        while let Some(left) = rest.next() {
            nodes.push(match rest.next() {
                Some(right) => {
                    let merge = Merge::new(Fused::new(left), Fused::new(right), step);
                    Node::Merge(Box::new(merge))
                }
                None => left,
            });
        }
    }
    Pipeline::new(MergeList {
        root: nodes.pop(),
        step,
    })
}

/// The stream of [`merge`].
pub struct MergeList<S, K, T> {
    root: Option<Node<S, K, T>>,
    step: Step,
}

enum Node<S, K, T> {
    Input(usize, Fused<S>),
    Merge(Box<Merge<Self, Self, K, T>>),
}

impl<S, K, T> Unpin for MergeList<S, K, T> {}
impl<S, K, T> Unpin for Node<S, K, T> {}

impl<S, K, T> Stream for MergeList<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.root {
            Some(node) => node.poll_next_unpin(cx),
            None => Poll::Ready(None),
        }
    }
}

impl<S, K, T> Stream for Node<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut *self {
            Self::Input(index, input) => {
                let item = ready!(input.poll_next_unpin(cx));
                Poll::Ready(item.map(|item| item.map_err(|error| error.at_input(*index))))
            }
            Self::Merge(merge) => merge.poll_next_unpin(cx),
        }
    }
}

impl<S, K, T> Source for MergeList<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        if let Some(node) = &self.root {
            node.list(steps);
        }
        steps.add(self.step);
    }

    fn last_time(&self) -> LastTime<K> {
        let root = self.root.as_ref();
        root.map_or_else(LastTime::none, Source::last_time)
    }
}

impl<S, K, T> Source for Node<S, K, T>
where
    S: Source<Key = K, Record = T>,
    K: Ord + Key,
{
    type Key = K;
    type Record = T;

    /// Without the merges in between, because a list is one step.
    fn list(&self, steps: &mut Steps) {
        match self {
            Self::Input(_, input) => input.list(steps),
            Self::Merge(merge) => merge.list_inputs(steps),
        }
    }

    fn last_time(&self) -> LastTime<K> {
        match self {
            Self::Input(_, input) => input.last_time(),
            Self::Merge(merge) => merge.last_time(),
        }
    }
}

/// The records of all inputs in the order in which they arrive.
///
/// Inputs that have a record ready take turns, so none can stop the others. The order can differ
/// between runs, so the result has no keys. It can also differ from the order of
/// [`a.union(b).union(c)`](Pipeline::union). Use [`merge`] for a result that can be repeated. An
/// empty list gives a stream that ends at once.
///
/// An error has the position of its input in the list, see
/// [`Error::input_index`](crate::Error::input_index). Inputs that are built differently become one
/// type with [`boxed`](Pipeline::boxed).
///
/// An input can be moved in memory after each turn. If its steps keep much state inside themselves,
/// such as a large array, `boxed` can make this cheaper, because then only a pointer moves.
///
/// ```
/// use futures::TryStreamExt;
/// use potok::prelude::*;
///
/// # futures::executor::block_on(async {
/// let doors = futures::stream::iter(["door", "door"]).pipeline().boxed();
/// let steps = futures::stream::iter([3]).pipeline().map(|_| "steps").boxed();
/// let mut sounds: Vec<_> = union([doors, steps]).try_collect().await?;
/// sounds.sort();
/// assert_eq!(sounds, ["door", "door", "steps"]);
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
#[track_caller]
pub fn union<S, K, T>(inputs: impl IntoIterator<Item = Pipeline<S>>) -> Pipeline<UnionList<S>>
where
    S: Source<Key = K, Record = T>,
{
    Pipeline::new(UnionList {
        inputs: inputs.into_iter().enumerate().collect(),
        step: Step::here("union"),
    })
}

/// The stream of [`union`].
pub struct UnionList<S> {
    /// The inputs that have not ended, with their positions in the list. The front one is next.
    inputs: VecDeque<(usize, Pipeline<S>)>,
    step: Step,
}

impl<S, K, T> Stream for UnionList<S>
where
    S: Source<Key = K, Record = T>,
{
    type Item = EventResult<Unkeyed, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let inputs = &mut self.inputs;
        // Each input is asked once, so that each one that has nothing ready can wake the reader.
        for _ in 0..inputs.len() {
            let Some((index, input)) = inputs.front_mut() else {
                break;
            };
            let item = match input.poll_record(cx) {
                Poll::Ready(Some(Ok(value))) => Some(Ok(Event::Record(Unkeyed, value))),
                Poll::Ready(Some(Err(error))) => Some(Err(error.at_input(*index))),
                Poll::Ready(None) => {
                    inputs.pop_front();
                    continue;
                }
                Poll::Pending => None,
            };
            inputs.rotate_left(1);
            if item.is_some() {
                return Poll::Ready(item);
            }
        }
        if inputs.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl<S: Source> Source for UnionList<S> {
    type Key = Unkeyed;
    type Record = S::Record;

    fn list(&self, steps: &mut Steps) {
        let mut inputs: Vec<_> = self.inputs.iter().collect();
        inputs.sort_by_key(|(index, _)| *index);
        for (_, input) in inputs {
            input.list(steps);
        }
        steps.add(self.step);
    }
}
