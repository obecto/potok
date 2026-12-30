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
/// It is implemented for every suitable type and cannot be implemented by hand.
///
/// [`Watch::steps`](crate::Watch::steps) clones the last key of each buffer while the buffer is
/// locked. So the `Clone` of a key must not use the pipeline or its watcher, because it would wait
/// for ever, and it should be cheap, because the buffer waits for it.
pub trait Key: sealed::Sealed + Clone + Send + Sync + 'static {
    /// The key as text for an error message, or `None` for a stream without keys.
    #[doc(hidden)]
    fn describe(&self) -> Option<String>;

    /// Whether this key is later than the other one. It never is in a stream without keys.
    #[doc(hidden)]
    fn is_later(&self, other: &Self) -> bool;
}

/// Keeps programs from implementing [`Key`], so that it can get new methods.
///
/// This type has all that `Key` asks for in public, and both methods. Only the seal is missing:
///
/// ```compile_fail
/// #[derive(Clone, Debug)]
/// struct Unordered;
///
/// impl potok::Key for Unordered {
///     fn describe(&self) -> Option<String> {
///         None
///     }
///
///     fn is_later(&self, _: &Self) -> bool {
///         false
///     }
/// }
/// ```
mod sealed {
    pub trait Sealed {}
}

impl<K: Ord + Clone + Debug + Send + Sync + 'static> sealed::Sealed for K {}

impl sealed::Sealed for Unkeyed {}

impl<K: Ord + Clone + Debug + Send + Sync + 'static> Key for K {
    fn describe(&self) -> Option<String> {
        Some(format!("{self:?}"))
    }

    fn is_later(&self, other: &Self) -> bool {
        self > other
    }
}

impl Key for Unkeyed {
    fn describe(&self) -> Option<String> {
        None
    }

    fn is_later(&self, _: &Self) -> bool {
        false
    }
}
