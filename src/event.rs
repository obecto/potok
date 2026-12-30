use std::fmt::Debug;

use crate::Error;

/// What travels through a keyed stream: records, and signals that a time is complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<K, T> {
    /// A record and its key, which is its time.
    Record(K, T),
    /// No more records with a key up to and including this one will come.
    CompleteTo(K),
}

/// An event, or the error that ended the stream.
pub type EventResult<K, T> = Result<Event<K, T>, Error>;

/// Stands in the place of the key in a stream without one.
///
/// It has no order, so operators that work by time do not accept such a stream. Name the time of
/// the records with [`keyed`](crate::Pipeline::keyed) first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unkeyed;

/// The key of a stream: anything that can be ordered, copied, printed and shared between threads,
/// or [`Unkeyed`].
///
/// This is implemented for every suitable type. There is no need to implement it by hand.
///
/// [`Watch::steps`](crate::Watch::steps) clones the last key of each buffer while the buffer is
/// locked. So the `Clone` of a key must not use the pipeline or its watcher, because it would wait
/// for ever, and it should be cheap, because the buffer waits for it.
pub trait Key: Clone + Send + Sync + 'static {
    /// The key as text for an error message, or `None` for a stream without keys.
    fn describe(&self) -> Option<String>;
}

impl<K: Ord + Clone + Debug + Send + Sync + 'static> Key for K {
    fn describe(&self) -> Option<String> {
        Some(format!("{self:?}"))
    }
}

impl Key for Unkeyed {
    fn describe(&self) -> Option<String> {
        None
    }
}
