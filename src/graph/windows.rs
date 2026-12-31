//! Windows and sessions in a graph.

use crate::error::{Error, ErrorKind, Step};
use crate::event::Key;
use crate::graph::Handle;
use crate::group::PerGroup;
use crate::time::Time;
use crate::window::{CopyOf, Shape, Summary, Window, is_zero, push_up_to};

impl<'g, K: Time, T: Clone + Send + 'static, M> Handle<'g, K, T, M> {
    /// Groups the records by equal periods of time, like
    /// [`Pipeline::window`](crate::Pipeline::window).
    ///
    /// When a window ends, only that window is new in the graph. The other branches have no new record
    /// then, as with [`filter`](Self::filter). Windows that end at the same time come together, so
    /// [`combine_latest`](Self::combine_latest) gives one result for them.
    ///
    /// The windows are the same as those of a pipeline with the same steps, also beside other branches,
    /// with three exceptions. The last chunk before a window can have a later key, as
    /// [`chunks`](Self::chunks) says. After a [`concat`](crate::Pipeline::concat), a window can be
    /// marked as not complete although a pipeline has it as complete, and an empty one can be missing.
    /// This happens if an earlier input of the `concat` ended in the middle of a window or session. If
    /// the input fails, a graph can give more or fewer results before the error than a pipeline.
    /// Section 4 of the specification says more, under "Inside a graph".
    ///
    /// A [`flatten`](Self::flatten) before the window no longer matters when branches meet after it.
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use potok::{Time, prelude::*};
    ///
    /// fn total<K: Time>(rain: Handle<'_, K, u32>, length: K::Distance) -> Handle<'_, K, u32> {
    ///     rain.window(length).accumulate(0, |sum, mm| *sum += mm).map(|w| w.value)
    /// }
    ///
    /// # futures::executor::block_on(async {
    /// // The second and the millimetres.
    /// let rain = [(10_u64, 1), (70, 2), (130, 4), (290, 8), (300, 16)];
    /// let rain = futures::stream::iter(rain).keyed(|r| r.0).map(|r| r.1);
    /// let totals = rain.graph(|r| total(r, 60).combine_latest(total(r, 300)));
    /// // The first five minutes end together with the last minute in them.
    /// assert_eq!(totals.try_collect::<Vec<_>>().await?, [(8, 15), (16, 15), (16, 16)]);
    /// # Ok::<(), potok::Error>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Panics
    ///
    /// If the length is zero.
    #[track_caller]
    pub fn window(self, length: K::Distance) -> WindowHandle<'g, K, T> {
        assert!(!is_zero::<K>(&length), "a window needs a length");
        WindowHandle {
            records: self.marked(),
            step: length.clone(),
            length,
            copy: None,
            with_empty: false,
            place: Step::here("window"),
        }
    }

    /// Groups the records by activity, like [`Pipeline::session`](crate::Pipeline::session).
    ///
    /// Sessions come out in the same way as the windows of [`window`](Self::window), with the same
    /// exceptions.
    ///
    /// # Panics
    ///
    /// If the gap is zero.
    #[track_caller]
    pub fn session(self, gap: K::Distance) -> SessionHandle<'g, K, T> {
        assert!(!is_zero::<K>(&gap), "a session needs a gap");
        SessionHandle {
            records: self.marked(),
            gap,
            place: Step::here("session"),
        }
    }
}

/// Equal periods of time in a graph, from [`Handle::window`].
#[must_use = "`records` or `accumulate` says what to keep of each window"]
pub struct WindowHandle<'g, K: Time, T> {
    records: Handle<'g, K, T>,
    length: K::Distance,
    step: K::Distance,
    copy: Option<CopyOf<T>>,
    with_empty: bool,
    place: Step,
}

impl<'g, K: Time, T: Clone + Send + 'static> WindowHandle<'g, K, T> {
    /// Starts a new window after each `step`, like [`Windows::every`](crate::Windows::every).
    ///
    /// # Panics
    ///
    /// If the step is zero or longer than the window.
    #[track_caller]
    pub fn every(self, step: K::Distance) -> Self {
        assert!(!is_zero::<K>(&step), "overlapping windows need a step");
        assert!(
            step <= self.length,
            "with a step longer than the window, records between two windows would disappear"
        );
        Self {
            step,
            copy: Some(T::clone),
            ..self
        }
    }

    /// Also gives the periods without records, like
    /// [`Windows::with_empty`](crate::Windows::with_empty). After a `concat`, some can be missing, as
    /// [`window`](Handle::window) says.
    pub fn with_empty(self) -> Self {
        Self {
            with_empty: true,
            ..self
        }
    }

    /// Keeps the records of each window, like [`Windows::records`](crate::Windows::records).
    ///
    /// # Panics
    ///
    /// If the capacity is zero.
    #[track_caller]
    pub fn records(self, capacity: usize) -> Handle<'g, K, Window<K, Vec<T>>> {
        self.keep(Vec::new(), push_up_to(capacity))
    }

    /// Keeps a running value of each window, like
    /// [`Windows::accumulate`](crate::Windows::accumulate).
    pub fn accumulate<A: Clone + Send + 'static>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T) + Send + 'static,
    ) -> Handle<'g, K, Window<K, A>> {
        self.keep(start, move |state, value| {
            f(state, value);
            Ok(())
        })
    }

    fn keep<A: Clone + Send + 'static>(
        self,
        start: A,
        add: impl FnMut(&mut A, T) -> Result<(), ErrorKind> + Send + 'static,
    ) -> Handle<'g, K, Window<K, A>> {
        let shape = Shape::Periods {
            length: self.length,
            step: self.step,
            with_empty: self.with_empty,
        };
        summarize(
            self.records,
            Summary {
                shape,
                empty: move || start.clone(),
                copy: self.copy,
                add,
                step: self.place,
            },
        )
    }
}

/// Periods of activity in a graph, from [`Handle::session`].
#[must_use = "`records` or `accumulate` says what to keep of each session"]
pub struct SessionHandle<'g, K: Time, T> {
    records: Handle<'g, K, T>,
    gap: K::Distance,
    place: Step,
}

impl<'g, K: Time, T: Clone + Send + 'static> SessionHandle<'g, K, T> {
    /// Keeps the records of each session, like [`Sessions::records`](crate::Sessions::records).
    ///
    /// # Panics
    ///
    /// If the capacity is zero.
    #[track_caller]
    pub fn records(self, capacity: usize) -> Handle<'g, K, Window<K, Vec<T>>> {
        self.keep(Vec::new(), push_up_to(capacity))
    }

    /// Keeps a running value of each session, like
    /// [`Sessions::accumulate`](crate::Sessions::accumulate).
    pub fn accumulate<A: Clone + Send + 'static>(
        self,
        start: A,
        mut f: impl FnMut(&mut A, T) + Send + 'static,
    ) -> Handle<'g, K, Window<K, A>> {
        self.keep(start, move |state, value| {
            f(state, value);
            Ok(())
        })
    }

    fn keep<A: Clone + Send + 'static>(
        self,
        start: A,
        add: impl FnMut(&mut A, T) -> Result<(), ErrorKind> + Send + 'static,
    ) -> Handle<'g, K, Window<K, A>> {
        summarize(
            self.records,
            Summary {
                shape: Shape::Session { gap: self.gap },
                empty: move || start.clone(),
                copy: None,
                add,
                step: self.place,
            },
        )
    }
}

/// Adds the step. Its [`Keeper`](super::Keeper) says when it needs a pass without a record.
fn summarize<'g, K, T, A, P>(
    records: Handle<'g, K, T>,
    mut windows: P,
) -> Handle<'g, K, Window<K, A>>
where
    K: Key,
    T: Clone + Send + 'static,
    A: Send + 'static,
    P: PerGroup<K, T, State: Send, Output = Window<K, A>> + Send + 'static,
{
    let input = records.slot;
    let mut program = records.graph.0.borrow_mut();
    let output = program.connect::<T, Window<K, A>>(input);
    let place = program.add_keeper(input, output);
    let mut state = windows.start();
    let step = windows.step();
    program.add(step, move |slots| {
        let time = slots.now().clone();
        let failed = |kind| Error::new(kind, step);
        let end = slots.keepers[place].end.take();
        let mut value = None;
        if end.is_some_and(|end| !end.is_later(&time)) {
            let came_to = |end: &K| slots.came_to(end);
            let next = slots.next_time.as_ref().unwrap_or(&time);
            let ended = windows.end(&mut state, &time, next, came_to, None);
            value = ended.map_err(failed)?.0;
        }
        if let Some(record) = slots.take::<T>(input) {
            windows.add(&mut state, &time, record).map_err(failed)?;
        }
        slots.keepers[place].end = windows.due(&state, None);
        slots.keepers[place].has_records = windows.unfinished(&state, &time).is_some();
        slots.put(output, value);
        Ok(())
    });
    // A window has records of many passes, so it does not belong to one item of a `flatten`.
    records.at(output, None)
}
