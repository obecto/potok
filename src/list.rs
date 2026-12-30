//! `merge` and `union` over a list of inputs.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::event::{Event, EventResult, Key, Unkeyed};
use crate::merge::Merge;
use crate::pipeline::{Fused, Pipeline};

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
pub fn merge<S, K, T>(inputs: impl IntoIterator<Item = Pipeline<S>>) -> Pipeline<MergeList<S, K, T>>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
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
                    let merge = Merge::new(Fused::new(left), Fused::new(right));
                    Node::Merge(Box::new(merge))
                }
                None => left,
            });
        }
    }
    Pipeline::new(MergeList(nodes.pop()))
}

/// The stream of [`merge`].
pub struct MergeList<S, K, T>(Option<Node<S, K, T>>);

enum Node<S, K, T> {
    Input(usize, Fused<S>),
    Merge(Box<Merge<Self, Self, K, T>>),
}

impl<S, K, T> Unpin for MergeList<S, K, T> {}
impl<S, K, T> Unpin for Node<S, K, T> {}

impl<S, K, T> Stream for MergeList<S, K, T>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
    K: Ord + Key,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.0 {
            Some(node) => node.poll_next_unpin(cx),
            None => Poll::Ready(None),
        }
    }
}

impl<S, K, T> Stream for Node<S, K, T>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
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

/// The records of all inputs in the order in which they arrive.
///
/// Inputs that have a record ready take turns, so none can stop the others. The order can differ
/// between runs, so the result has no keys. Use [`merge`] for a result that can be repeated. An
/// empty list gives a stream that ends at once.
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
/// let doors = futures::stream::iter(["door", "door"]).pipeline().boxed();
/// let steps = futures::stream::iter([3]).pipeline().map(|_| "steps").boxed();
/// let mut sounds: Vec<_> = union([doors, steps]).try_collect().await?;
/// sounds.sort();
/// assert_eq!(sounds, ["door", "door", "steps"]);
/// # Ok::<(), potok::Error>(())
/// # }).unwrap();
/// ```
pub fn union<S, K, T>(inputs: impl IntoIterator<Item = Pipeline<S>>) -> Pipeline<UnionList<S>>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
{
    Pipeline::new(UnionList {
        inputs: inputs.into_iter().enumerate().collect(),
        next: 0,
    })
}

/// The stream of [`union`].
pub struct UnionList<S> {
    /// The inputs that have not ended, with their positions in the list.
    inputs: Vec<(usize, Pipeline<S>)>,
    /// Which of them is asked first.
    next: usize,
}

impl<S, K, T> Stream for UnionList<S>
where
    S: Stream<Item = EventResult<K, T>> + Unpin,
{
    type Item = EventResult<Unkeyed, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let mut waiting = 0;
        while waiting < this.inputs.len() {
            if this.next >= this.inputs.len() {
                this.next = 0;
            }
            let (index, input) = &mut this.inputs[this.next];
            let item = match input.poll_record(cx) {
                Poll::Ready(Some(Ok(value))) => Ok(Event::Record(Unkeyed, value)),
                Poll::Ready(Some(Err(error))) => Err(error.at_input(*index)),
                Poll::Ready(None) => {
                    drop(this.inputs.remove(this.next));
                    continue;
                }
                Poll::Pending => {
                    this.next += 1;
                    waiting += 1;
                    continue;
                }
            };
            this.next += 1;
            return Poll::Ready(Some(item));
        }
        if this.inputs.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}
