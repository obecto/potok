//! How far an input came before it ended.

use std::sync::{Arc, OnceLock};

use crate::event::Key;

/// The last time that the input of a step came to, with a record or a signal, even if a step in
/// between left that one out.
///
/// It is known once the input has ended, at the latest when what is left of it goes on, and does not
/// change after that. A step asks for it when it is built. It can look at it later from another task
/// too, and also when its input is gone.
#[derive(Clone)]
pub struct LastTime<K>(Arc<dyn Fn() -> Option<Option<K>> + Send + Sync>);

/// Where a step writes this down, as `None` if there was no record and no signal.
pub(crate) type Note<K> = Arc<OnceLock<Option<K>>>;

impl<K: Key> LastTime<K> {
    /// For a step whose keys, if it has any, are not the times of its input.
    pub(crate) fn unknown() -> Self {
        Self(Arc::new(|| None))
    }

    /// For an input that has ended already.
    pub(crate) fn none() -> Self {
        Self(Arc::new(|| Some(None)))
    }

    pub(crate) fn noted(note: &Note<K>) -> Self {
        let note = note.clone();
        Self(Arc::new(move || note.get().cloned()))
    }

    /// For a step with two inputs, once both have ended.
    pub(crate) fn of_both(
        self,
        other: Self,
        choose: impl Fn(Option<K>, Option<K>) -> Option<K> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(move || Some(choose(self.get()?, other.get()?))))
    }

    /// `None` while the input goes on, and `Some(None)` if it had no record and no signal.
    pub(crate) fn get(&self) -> Option<Option<K>> {
        (self.0)()
    }

    /// Whether the input has ended and never came to this time.
    pub(crate) fn is_before(&self, time: &K) -> bool {
        let last = self.get();
        last.is_some_and(|last| last.is_none_or(|last| time.is_later(&last)))
    }
}

/// The last time of a step that can end before its input does.
pub(crate) struct EarlyEnd<K> {
    input: LastTime<K>,
    note: Note<K>,
}

impl<K: Key> EarlyEnd<K> {
    pub(crate) fn new(input: LastTime<K>) -> Self {
        Self {
            input,
            note: Note::default(),
        }
    }

    /// The step ends now, and this is the last key that it has read itself. A buffer before it may have
    /// read further, but that depends on the speed.
    pub(crate) fn end_at(&self, last: Option<K>) {
        // The end of an unfinished window is a key that the input never came to.
        let last = last.and_then(|key| match self.input.get() {
            Some(end) if self.input.is_before(&key) => end,
            _ => Some(key),
        });
        let _ = self.note.set(last);
    }

    pub(crate) fn last_time(&self) -> LastTime<K> {
        let (input, note) = (self.input.clone(), self.note.clone());
        LastTime(Arc::new(move || {
            note.get().cloned().or_else(|| input.get())
        }))
    }
}
