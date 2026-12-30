use std::any::Any;
use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::Stream;

use crate::combine::Latest;
use crate::error::{BoxError, Error, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::Fused;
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
pub struct Handle<'g, T> {
    graph: &'g Builder,
    slot: usize,
    /// The nearest `flatten` before this point.
    items_of: Option<usize>,
    _graph: PhantomData<Brand<'g>>,
    _value: PhantomData<fn() -> T>,
}

/// `Cell` makes the lifetime invariant, so handles of two graphs cannot be mixed.
type Brand<'g> = Cell<&'g ()>;

impl<T> Clone for Handle<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Handle<'_, T> {}

impl<'g, T: Clone + Send + 'static> Handle<'g, T> {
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
    pub fn map<U>(self, mut f: impl FnMut(T) -> U + Send + 'static) -> Handle<'g, U>
    where
        U: Send + 'static,
    {
        self.step(Step::here("map"), move |value| Ok(value.map(&mut f)))
    }

    /// Changes each record with a function that can fail. The first error ends the stream.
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
    ) -> Handle<'g, U>
    where
        U: Send + 'static,
        E: Into<BoxError>,
    {
        let step = Step::here("try_map");
        self.step(step, move |value| {
            let result = value.map(&mut f).transpose();
            result.map_err(|error| Error::step_failed(step, error.into()))
        })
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
    pub fn filter(self, mut f: impl FnMut(&T) -> bool + Send + 'static) -> Handle<'g, T> {
        self.step(Step::here("filter"), move |value| Ok(value.filter(&mut f)))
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
    ) -> Handle<'g, A>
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
    pub fn flatten(self) -> Handle<'g, T::Item>
    where
        T: IntoIterator<Item: Send + 'static, IntoIter: Send + 'static>,
    {
        let input = self.slot;
        let mut program = self.graph.0.borrow_mut();
        let node = program.nodes.len();
        program.steps.push(Step::here("flatten"));
        let output = program.connect::<T, T::Item>(input);
        let mut items: Option<T::IntoIter> = None;
        program.nodes.push(Box::new(move |slots| {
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
        }));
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
    pub fn combine_latest<U>(self, other: Handle<'g, U>) -> Handle<'g, (T, U)>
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
    pub fn with_latest_from<U>(self, other: Handle<'g, U>) -> Handle<'g, (T, U)>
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
    fn join<U, V>(
        self,
        operator: &'static str,
        other: Handle<'g, U>,
        mut f: impl FnMut(Option<T>, Option<U>) -> Option<V> + Send + 'static,
    ) -> Handle<'g, V>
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
        program.steps.push(Step::here(operator));
        program.slots.add_use::<U>(right);
        let output = program.connect::<T, V>(left);
        program.nodes.push(Box::new(move |slots| {
            let value = f(slots.take::<T>(left), slots.take::<U>(right));
            slots.put(output, value);
            Ok(())
        }));
        self.at(output, self.items_of)
    }

    fn step<U: Send + 'static>(
        self,
        step: Step,
        mut f: impl FnMut(Option<T>) -> Result<Option<U>, Error> + Send + 'static,
    ) -> Handle<'g, U> {
        let input = self.slot;
        let mut program = self.graph.0.borrow_mut();
        program.steps.push(step);
        let output = program.connect::<T, U>(input);
        program.nodes.push(Box::new(move |slots| {
            let value = f(slots.take::<T>(input))?;
            slots.put(output, value);
            Ok(())
        }));
        self.at(output, self.items_of)
    }

    fn at<U>(self, slot: usize, items_of: Option<usize>) -> Handle<'g, U> {
        Handle {
            graph: self.graph,
            slot,
            items_of,
            _graph: PhantomData,
            _value: PhantomData,
        }
    }
}

struct Builder(RefCell<Program>);

type Node = Box<dyn FnMut(&mut Slots) -> Result<(), Error> + Send>;

/// The steps of a graph in the order in which they were added.
///
/// A step can only use handles that already exist, so this order always runs a step after
/// everything it depends on.
struct Program {
    nodes: Vec<Node>,
    /// The same steps for a watcher.
    steps: Vec<Step>,
    slots: Slots,
}

impl Program {
    /// Adds a slot for the result of a step that reads `input`.
    fn connect<T: Send + 'static, U: Send + 'static>(&mut self, input: usize) -> usize {
        self.slots.add_use::<T>(input);
        self.slots.add::<U>()
    }

    /// Runs every step once, for a record or for the next item of an unfinished `flatten`.
    fn run<T, U>(&mut self, record: Option<T>, output: usize) -> Result<Option<U>, Error>
    where
        T: Send + 'static,
        U: Send + 'static,
    {
        self.slots.put(0, record);
        for node in &mut self.nodes {
            node(&mut self.slots)?;
        }
        // Every other reader has had its turn, so this one gets the original without a clone.
        Ok(self.slots.slot::<U>(output).value.take())
    }

    /// Continues the innermost `flatten` that still has items. Returns whether there is one.
    fn resume(&mut self) -> bool {
        self.slots.resume = self.slots.unfinished.pop();
        self.slots.resume.is_some()
    }
}

/// The values that the steps of a graph pass to each other while one record goes through it.
#[derive(Default)]
struct Slots {
    values: Vec<Box<dyn Any + Send>>,
    /// The `flatten` whose next item goes through the graph now.
    resume: Option<usize>,
    /// The `flatten` steps that may still have items, the innermost last.
    unfinished: Vec<usize>,
}

struct Slot<T> {
    value: Option<T>,
    /// How many steps read the value, and how many of them have not done so yet.
    uses: usize,
    left: usize,
}

impl Slots {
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
    program: Program,
    output: usize,
    /// The key of the record that is going through the graph.
    key: Option<K>,
    turn: Turn,
    _marker: PhantomData<fn(T) -> U>,
}

impl<S, K, T, U> Graph<S, K, T, U>
where
    T: Clone + Send + 'static,
    U: Send + 'static,
{
    pub(crate) fn new(
        source: Fused<S>,
        build: impl for<'g> FnOnce(Handle<'g, T>) -> Handle<'g, U>,
    ) -> Self {
        let mut slots = Slots::default();
        let input = slots.add::<T>();
        let builder = Builder(RefCell::new(Program {
            nodes: Vec::new(),
            steps: Vec::new(),
            slots,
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
            key: None,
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
            let record = if this.program.resume() {
                None
            } else {
                match ready!(Pin::new(&mut this.source).poll_next(cx)) {
                    Some(Ok(Event::Record(key, value))) => {
                        this.key = Some(key);
                        Some(value)
                    }
                    Some(Ok(Event::CompleteTo(key))) => {
                        return Poll::Ready(Some(Ok(Event::CompleteTo(key))));
                    }
                    Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                    None => return Poll::Ready(None),
                }
            };
            let result = this.program.run::<T, U>(record, this.output);
            let key = this.key.as_ref().expect("a record set the key");
            match result {
                Ok(Some(value)) => {
                    return Poll::Ready(Some(Ok(Event::Record(key.clone(), value))));
                }
                Ok(None) => ready!(this.turn.poll_go_on(cx)),
                Err(error) => return Poll::Ready(Some(Err(error.at_key(key)))),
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
        self.program.steps.iter().for_each(|step| steps.add(*step));
    }
}
