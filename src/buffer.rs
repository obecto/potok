//! A bounded queue between two tasks.
//!
//! Whoever wakes the other side gives way to the runtime once. The result does not depend on it. It
//! only helps the two sides to run in parallel on the multi-threaded runtime of Tokio, which
//! usually keeps a woken task on the thread that woke it until the task that runs there gives way.
//! A step that computes without waiting would then hold back the other side. Other runtimes may
//! continue either side first.

use std::collections::VecDeque;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker, ready};
use std::time::Instant;

use futures_core::Stream;
use futures_util::StreamExt;
use futures_util::future::{AbortHandle, abortable, poll_fn};

use crate::error::{Error, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::Fused;
use crate::runtime::Runtime;
use crate::turn::Turn;
use crate::watch::{BufferState, Meter, Source, Steps};

/// An item of the source. `None` is its end.
type Message<K, T> = Option<EventResult<K, T>>;

/// What the two sides and the watchers have in common.
struct Shared<K, T, R> {
    queue: Mutex<Queue<K, T>>,
    capacity: usize,
    runtime: R,
}

struct Queue<K, T> {
    messages: VecDeque<Message<K, T>>,
    /// Set while the reader waits for a message.
    reader: Option<Waker>,
    /// Set while the writer waits for room, with the time when it began to wait.
    writer: Option<(Waker, Instant)>,
    reader_is_gone: bool,
    writer_is_gone: bool,
    /// The key of the last record that the reader has finished with.
    processed: Option<K>,
}

impl<K, T, R> Shared<K, T, R> {
    /// The only code of the program that runs under the lock is the `clone` of a key for a watcher.
    /// It changes nothing, so the queue is intact even after a panic there.
    fn lock(&self) -> MutexGuard<'_, Queue<K, T>> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<K, T, R> Meter for Shared<K, T, R>
where
    K: Key,
    T: Send,
    R: Runtime,
{
    fn state(&self) -> BufferState {
        let queue = self.lock();
        let filled = queue.messages.len();
        let since = queue.writer.as_ref().map(|(_, since)| *since);
        let key = queue.processed.clone();
        drop(queue);
        BufferState {
            capacity: self.capacity,
            filled,
            blocked: since.map(|since| self.runtime.now().saturating_duration_since(since)),
            last_key: key.and_then(|key| key.describe()),
        }
    }
}

pub(crate) struct Buffer<S, K, T, R> {
    state: State<S, K, T, R>,
    shared: Arc<Shared<K, T, R>>,
    step: Step,
    /// The steps up to this one. They are listed at the start, because the source moves to a task.
    steps: Steps,
}

enum State<S, K, T, R> {
    /// Nothing runs before the first read.
    Idle(Option<Fused<S>>),
    Running(Reader<K, T, R>),
}

impl<S, K, T, R> Buffer<S, K, T, R>
where
    S: Source<Key = K, Record = T>,
    K: Key,
    T: Send + 'static,
    R: Runtime,
{
    pub(crate) fn new(source: Fused<S>, capacity: usize, runtime: R, step: Step) -> Self {
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                messages: VecDeque::new(),
                reader: None,
                writer: None,
                reader_is_gone: false,
                writer_is_gone: false,
                processed: None,
            }),
            capacity,
            runtime,
        });
        let mut steps = Steps::default();
        source.list(&mut steps);
        steps.add_buffer(step, shared.clone());
        Self {
            state: State::Idle(Some(source)),
            shared,
            step,
            steps,
        }
    }
}

impl<S, K, T, R> Unpin for Buffer<S, K, T, R> {}

impl<S, K, T, R> Stream for Buffer<S, K, T, R>
where
    S: Source<Key = K, Record = T> + Send + 'static,
    K: Key,
    T: Send + 'static,
    R: Runtime,
{
    type Item = EventResult<K, T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let State::Idle(source) = &mut self.state {
            let source = source.take().expect("a buffer starts once");
            self.state = State::Running(start(source, self.shared.clone()));
        }
        let State::Running(reader) = &mut self.state else {
            unreachable!("it was just started")
        };
        match ready!(reader.poll_receive(cx)) {
            Some(message) => Poll::Ready(message),
            None => Poll::Ready(Some(Err(Error::task_stopped(self.step)))),
        }
    }
}

impl<S, K, T, R> Source for Buffer<S, K, T, R>
where
    S: Source<Key = K, Record = T> + Send + 'static,
    K: Key,
    T: Send + 'static,
    R: Runtime,
{
    type Key = K;
    type Record = T;

    fn list(&self, steps: &mut Steps) {
        steps.add_all(&self.steps);
    }
}

fn start<S, K, T, R>(source: Fused<S>, shared: Arc<Shared<K, T, R>>) -> Reader<K, T, R>
where
    S: Source<Key = K, Record = T> + Send + 'static,
    K: Key,
    T: Send + 'static,
    R: Runtime,
{
    let (task, handle) = abortable(fill(source, Writer(shared.clone())));
    shared.runtime.spawn(Box::pin(async {
        // The only possible error says that the reader is gone.
        let _ = task.await;
    }));
    Reader {
        shared,
        next: None,
        unfinished: None,
        task: handle,
    }
}

/// Moves the items of the source into the buffer.
async fn fill<S, K, T, R>(mut source: Fused<S>, writer: Writer<K, T, R>)
where
    S: Source<Key = K, Record = T>,
    R: Runtime,
{
    let mut turn = Turn::default();
    loop {
        poll_fn(|cx| turn.poll_go_on(cx)).await;
        // Room comes first: a record that is read earlier would wait outside the buffer.
        if !writer.has_room() {
            let since = writer.0.runtime.now();
            poll_fn(|cx| writer.poll_room(since, cx)).await;
        }
        let message = source.next().await;
        let last = !matches!(message, Some(Ok(_)));
        let reader_was_waiting = writer.send(message);
        if last {
            return;
        }
        if reader_was_waiting {
            turn.end();
        }
    }
}

struct Writer<K, T, R>(Arc<Shared<K, T, R>>);

impl<K, T, R> Writer<K, T, R> {
    fn has_room(&self) -> bool {
        self.0.lock().messages.len() < self.0.capacity
    }

    /// `since` is the time when the writer found no room.
    fn poll_room(&self, since: Instant, cx: &mut Context<'_>) -> Poll<()> {
        let mut queue = self.0.lock();
        if queue.messages.len() < self.0.capacity {
            return Poll::Ready(());
        }
        queue.writer = Some((cx.waker().clone(), since));
        Poll::Pending
    }

    /// Returns whether the reader was waiting for this.
    fn send(&self, message: Message<K, T>) -> bool {
        let mut queue = self.0.lock();
        if queue.reader_is_gone {
            // The message is dropped, but not under the lock.
            drop(queue);
            return false;
        }
        queue.messages.push_back(message);
        let reader = queue.reader.take();
        drop(queue);
        reader.map(Waker::wake).is_some()
    }
}

impl<K, T, R> Drop for Writer<K, T, R> {
    fn drop(&mut self) {
        let mut queue = self.0.lock();
        queue.writer_is_gone = true;
        let reader = queue.reader.take();
        drop(queue);
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

struct Reader<K, T, R> {
    shared: Arc<Shared<K, T, R>>,
    /// A message that was taken out just before giving way. If the read is cancelled at that point,
    /// the message waits here for the next one, in addition to those in the queue.
    next: Option<Message<K, T>>,
    /// The key of the record that went out last. When the next one is asked for, the steps after the
    /// buffer have finished with it.
    unfinished: Option<K>,
    task: AbortHandle,
}

impl<K: Key, T, R> Reader<K, T, R> {
    /// The next message, or `None` if the writer is gone without having sent the end.
    fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<Option<Message<K, T>>> {
        let message = match self.next.take() {
            Some(message) => Some(message),
            None => ready!(self.poll_queue(cx)),
        };
        if let Some(Some(Ok(Event::Record(key, _)))) = &message {
            self.unfinished = Some(key.clone());
        }
        Poll::Ready(message)
    }

    fn poll_queue(&mut self, cx: &mut Context<'_>) -> Poll<Option<Message<K, T>>> {
        // Declared before the guard, so the key that it replaces is not dropped under the lock.
        let mut processed = self.unfinished.take();
        let mut queue = self.shared.lock();
        if processed.is_some() {
            mem::swap(&mut queue.processed, &mut processed);
        }
        let Some(message) = queue.messages.pop_front() else {
            if queue.writer_is_gone {
                return Poll::Ready(None);
            }
            queue.reader = Some(cx.waker().clone());
            return Poll::Pending;
        };
        let writer = queue.writer.take();
        drop(queue);
        let Some((writer, _)) = writer else {
            return Poll::Ready(Some(message));
        };
        self.next = Some(message);
        writer.wake();
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Stops the task, also when it waits for a quiet source. A watcher can keep the queue for longer, so
/// the records are dropped here.
impl<K, T, R> Drop for Reader<K, T, R> {
    fn drop(&mut self) {
        self.task.abort();
        let mut queue = self.shared.lock();
        queue.reader_is_gone = true;
        let left = (mem::take(&mut queue.messages), queue.writer.take());
        drop(queue);
        drop(left);
    }
}
