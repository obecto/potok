use std::any::Any;
use std::error::Error as StdError;
use std::fmt;
use std::panic::Location;

use crate::event::Key;

/// Any error that a step of a program can return.
pub type BoxError = Box<dyn StdError + Send + Sync>;

/// The error that ended a stream.
///
/// It says which step failed and, for a keyed stream, at which record.
pub struct Error(Box<Inner>);

struct Inner {
    kind: ErrorKind,
    step: Step,
    input: Option<String>,
    input_index: Option<usize>,
    key: Option<String>,
    /// The key of the record that failed, for `merge`. It can differ from the text above, which
    /// stays the same when the error goes through another pipeline.
    at: Option<Box<dyn Any + Send + Sync>>,
    previous: Option<String>,
    source: Option<BoxError>,
}

/// What went wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The function of a step returned an error. It is the [`source`](StdError::source).
    StepFailed,
    /// A record has a key below the one before it.
    BackInTime,
    /// A record has a key that was already declared complete with `CompleteTo`.
    AlreadyComplete,
    /// A record came later than [`sort_by_time`](crate::Pipeline::sort_by_time) or
    /// [`sort_events`](crate::Pipeline::sort_events) allows.
    TooLate,
    /// A step has to hold more records than its capacity. Waiting would never free any room.
    CapacityReached,
    /// A record or a signal had to wait longer for room than its
    /// [`live_buffer`](crate::Pipeline::live_buffer_on) allows. It does not come out, and neither does
    /// anything after it.
    WaitedTooLong,
    /// The type of the key has no room for the [`window`](crate::Pipeline::window) or
    /// [`session`](crate::Pipeline::session) of a record, or is too coarse for its length or for the
    /// distance of [`idle`](crate::Groups::idle).
    TimeOutOfRange,
    /// A task that potok started stopped before its input ended: a function in it panicked, or
    /// the runtime was shut down.
    TaskStopped,
}

/// A step of a pipeline: the operator and the place in the program that added it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Step {
    /// The name of the operator.
    pub operator: &'static str,
    /// Where the operator was called.
    pub location: &'static Location<'static>,
}

impl Step {
    #[track_caller]
    pub(crate) fn here(operator: &'static str) -> Self {
        let location = Location::caller();
        Self { operator, location }
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}` at {}", self.operator, self.location)
    }
}

impl Error {
    pub(crate) fn new(kind: ErrorKind, step: Step) -> Self {
        Self(Box::new(Inner {
            kind,
            step,
            input: None,
            input_index: None,
            key: None,
            at: None,
            previous: None,
            source: None,
        }))
    }

    /// An error of this step, whatever the cause is.
    pub(crate) fn caused_by(step: Step, source: BoxError) -> Self {
        let mut error = Self::new(ErrorKind::StepFailed, step);
        error.0.source = Some(source);
        error
    }

    /// An error that already comes from potok stays as it is, so it still names the first step.
    pub(crate) fn step_failed(step: Step, source: BoxError) -> Self {
        match source.downcast::<Self>() {
            Ok(error) => *error,
            Err(source) => Self::caused_by(step, source),
        }
    }

    pub(crate) fn out_of_order(kind: ErrorKind, step: Step, previous: Option<String>) -> Self {
        let mut error = Self::new(kind, step);
        error.0.previous = previous;
        error
    }

    pub(crate) fn task_stopped(step: Step) -> Self {
        Self::new(ErrorKind::TaskStopped, step)
    }

    /// Says which record failed. The text stays as it is if the error already has one.
    pub(crate) fn at_key(mut self, key: &impl Key) -> Self {
        self.0.key = self.0.key.or_else(|| key.describe());
        self.0.at = Some(Box::new(key.clone()));
        self
    }

    /// The key of the record that failed, if it is known and belongs to a stream with such keys.
    pub(crate) fn at<K: Key>(&self) -> Option<&K> {
        self.0.at.as_deref()?.downcast_ref()
    }

    /// For an error that moves to a stream with other keys: its own key means nothing there.
    pub(crate) fn without_place(mut self) -> Self {
        self.0.at = None;
        self
    }

    /// Sets the name of the input unless one closer to the source is already there.
    pub(crate) fn name_input(mut self, name: &str) -> Self {
        self.0.input.get_or_insert_with(|| name.to_owned());
        self
    }

    /// Sets the position in a list of inputs. A list further from the source takes the place of one
    /// closer to it, because it is the one that the reader knows.
    pub(crate) fn at_input(mut self, index: usize) -> Self {
        self.0.input_index = Some(index);
        self
    }

    /// What went wrong.
    pub fn kind(&self) -> ErrorKind {
        self.0.kind
    }

    /// The step that failed.
    pub fn step(&self) -> Step {
        self.0.step
    }

    /// The name of the stream the error comes from, if [`named`](crate::Pipeline::named) gave it
    /// one.
    pub fn input(&self) -> Option<&str> {
        self.0.input.as_deref()
    }

    /// The position of the input the error comes from, counted from 0, if the input was in a list
    /// for [`merge`](crate::merge()) or [`union`](crate::union()).
    ///
    /// For a list in a list it is the position in the outer one. [`input`](Self::input) is the
    /// name closest to the source, so together they show both ends of the way.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::prelude::*;
    ///
    /// # futures::executor::block_on(async {
    /// let rooms = [vec![1, 5], vec![2, 4, 3]];
    /// let rooms = rooms.map(|times| futures::stream::iter(times).keyed(|time| *time));
    /// let error = merge(rooms).try_collect::<Vec<_>>().await.unwrap_err();
    /// assert_eq!(error.input_index(), Some(1));
    /// # });
    /// ```
    pub fn input_index(&self) -> Option<usize> {
        self.0.input_index
    }

    /// The key of the record that failed, in its `Debug` form.
    pub fn key(&self) -> Option<&str> {
        self.0.key.as_deref()
    }

    /// For a record that came too late, the key it should not have been behind.
    pub fn previous_key(&self) -> Option<&str> {
        self.0.previous.as_deref()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Inner {
            kind,
            step,
            input,
            input_index,
            key,
            previous,
            ..
        } = &*self.0;
        match (input_index, input) {
            (Some(index), Some(input)) => write!(f, "input {index} ({input:?}): ")?,
            (Some(index), None) => write!(f, "input {index}: ")?,
            (None, Some(input)) => write!(f, "input {input:?}: ")?,
            (None, None) => {}
        }
        let key = key.as_deref().unwrap_or("?");
        let previous = previous.as_deref().unwrap_or("?");
        match kind {
            // The cause itself is the source of this error, so it is not repeated here.
            ErrorKind::StepFailed => {
                write!(f, "{step} failed")?;
                if self.key().is_some() {
                    write!(f, " for the record with key {key}")?;
                }
                Ok(())
            }
            ErrorKind::BackInTime => {
                write!(
                    f,
                    "{step}: a record with key {key} came after one with key {previous}"
                )
            }
            ErrorKind::AlreadyComplete => {
                write!(
                    f,
                    "{step}: a record with key {key} came after CompleteTo({previous})"
                )
            }
            ErrorKind::TooLate => {
                write!(
                    f,
                    "{step}: a record with key {key} came too late, after one with key {previous}"
                )
            }
            ErrorKind::CapacityReached => {
                write!(
                    f,
                    "{step}: the capacity is reached and there is no room for the record with key {key}"
                )
            }
            ErrorKind::WaitedTooLong => {
                write!(f, "{step}: ")?;
                match self.key() {
                    Some(key) => write!(f, "the item with key {key}")?,
                    None => write!(f, "an item")?,
                }
                write!(f, " waited too long for room")
            }
            ErrorKind::TimeOutOfRange => {
                write!(
                    f,
                    "{step}: the period of the record with key {key} does not fit in the type of the key"
                )
            }
            ErrorKind::TaskStopped => {
                write!(f, "{step}: its task stopped before the input ended")
            }
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Inner {
            kind,
            step,
            input,
            input_index,
            key,
            at: _,
            previous,
            source,
        } = &*self.0;
        f.debug_struct("Error")
            .field("kind", kind)
            .field("step", step)
            .field("input", input)
            .field("input_index", input_index)
            .field("key", key)
            .field("previous", previous)
            .field("source", source)
            .finish()
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source.as_deref().map(|e| e as _)
    }
}
