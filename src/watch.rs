//! What a program can see of a pipeline while it runs, and how the steps are found.

use std::sync::Arc;
use std::time::Duration;

use futures_core::Stream;

use crate::error::Step;
use crate::event::{EventResult, Key};
use crate::last_time::LastTime;

/// The stream inside a [`Pipeline`](crate::Pipeline).
///
/// Every operator of potok makes one. A program needs the name to write the type of a pipeline, for
/// example in a function that returns one. It cannot implement the trait, because
/// [`pipeline`](crate::IntoPipeline::pipeline) and [`from_events`](crate::from_events) accept any
/// [`futures::Stream`](Stream).
///
/// ```
/// use potok::{Source, prelude::*};
///
/// fn fahrenheit<K: potok::Key>(
///     celsius: Pipeline<impl Source<Key = K, Record = f64>>,
/// ) -> Pipeline<impl Source<Key = K, Record = f64>> {
///     celsius.map(|c| c * 1.8 + 32.0)
/// }
/// # let _ = fahrenheit(futures::stream::iter([20.0]).pipeline());
/// ```
pub trait Source:
    Stream<Item = EventResult<<Self as Source>::Key, <Self as Source>::Record>> + Unpin
{
    /// The type of the keys, or [`Unkeyed`](crate::Unkeyed).
    type Key: Key;
    /// The type of the records.
    type Record;

    /// Adds the steps up to this one, from the inputs to the output.
    #[doc(hidden)]
    fn list(&self, steps: &mut Steps);

    /// How far the input came before it ended. A step passes on what its input says, unless its keys
    /// are others.
    #[doc(hidden)]
    fn last_time(&self) -> LastTime<Self::Key> {
        LastTime::unknown()
    }
}

/// The steps found so far. Its name is not public, so only potok can implement [`Source`].
#[derive(Clone, Default)]
pub struct Steps(Vec<Entry>);

#[derive(Clone)]
struct Entry {
    step: Step,
    meter: Option<Arc<dyn Meter>>,
}

/// The part of a buffer that a watcher can reach from another task.
pub(crate) trait Meter: Send + Sync {
    /// Somebody watches from now on.
    fn watch(&self);
    fn state(&self) -> BufferState;
}

impl Steps {
    pub(crate) fn add(&mut self, step: Step) {
        self.0.push(Entry { step, meter: None });
    }

    pub(crate) fn add_buffer(&mut self, step: Step, meter: Arc<dyn Meter>) {
        let meter = Some(meter);
        self.0.push(Entry { step, meter });
    }

    pub(crate) fn add_all(&mut self, steps: &Self) {
        self.0.extend_from_slice(&steps.0);
    }
}

/// Shows how far a pipeline is and where it is held up. It comes from
/// [`Pipeline::watch`](crate::Pipeline::watch).
///
/// It can be cloned and used from any task or thread, also after the pipeline has ended. Until it is
/// dropped it keeps the last key of each buffer, with everything that the key holds, but not the
/// records that wait there.
#[derive(Clone)]
pub struct Watch(Arc<Steps>);

impl Watch {
    pub(crate) fn new(source: &impl Source) -> Self {
        let mut steps = Steps::default();
        source.list(&mut steps);
        let meters = steps.0.iter().filter_map(|entry| entry.meter.as_ref());
        meters.for_each(|meter| meter.watch());
        Self(Arc::new(steps))
    }

    /// The steps from the inputs to the output, as they are now.
    ///
    /// The steps of an input come before the step that combines it with others, in the order in
    /// which the inputs were given. The steps of a [`graph`](crate::Pipeline::graph) come in the
    /// order in which they were added. `named` and `boxed` do nothing with the records, so they are
    /// not listed.
    ///
    /// The pipeline goes on in the meantime. Each buffer is looked at for itself, so the numbers of
    /// two buffers can be from slightly different moments.
    pub fn steps(&self) -> Vec<WatchedStep> {
        let look = |entry: &Entry| WatchedStep {
            step: entry.step,
            buffer: entry.meter.as_ref().map(|meter| meter.state()),
        };
        self.0.0.iter().map(look).collect()
    }
}

/// A step of a pipeline that is watched.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WatchedStep {
    /// The operator and its place in the program.
    pub step: Step,
    /// How full the buffer is, if the step is one.
    pub buffer: Option<BufferState>,
}

/// The state of a buffer at one moment.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct BufferState {
    /// How many items have room.
    pub capacity: usize,
    /// How many items wait. Signals and the end of the input take a place like a record.
    pub filled: usize,
    /// For how long the steps before the buffer have been waiting for room, or `None` if there is
    /// room.
    ///
    /// They wait before they read the next record, so potok does not know whether there is one. A
    /// wait that began before the first call of [`watch`](crate::Pipeline::watch) counts from that
    /// call. The value can be slightly too short, but never too long.
    pub blocked: Option<Duration>,
    /// The key of the last record that the steps after the buffer have finished with, in its `Debug`
    /// form. `None` if there is no such record yet, or if the stream has no keys.
    pub last_key: Option<String>,
}
