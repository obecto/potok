//! A bounded queue between two tasks.
//!
//! Whoever wakes the other side gives way to the runtime once. The result does not depend on it. It
//! only helps the two sides to run in parallel on the multi-threaded runtime of Tokio, which
//! usually keeps a woken task on the thread that woke it until the task that runs there gives way.
//! A step that computes without waiting would then hold back the other side. Other runtimes may
//! continue either side first.

use std::collections::VecDeque;
use std::mem;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll, Waker, ready};
use std::time::{Duration, Instant};

use futures_core::Stream;
use futures_util::StreamExt;
use futures_util::future::{AbortHandle, Either, abortable, poll_fn, select};

use crate::error::{Error, ErrorKind, Step};
use crate::event::{Event, EventResult, Key};
use crate::pipeline::Fused;
use crate::runtime::Runtime;
use crate::turn::{Turn, give_way};
use crate::watch::{BufferState, Meter, Source, Steps, WatchedError, at_most, behind};

/// What the writer sends to the reader.
enum Message<K, T> {
    /// An item whose input came at least as far as its key.
    Item(EventResult<K, T>),
    /// An error, or an item with a key that its input never came to, and the
    /// [last time](Source::last_time) that it did come to.
    Beyond(Box<(EventResult<K, T>, Option<K>)>),
    /// The end, with the last time of the input.
    End(Option<K>),
}

/// What the two sides and the watchers have in common.
struct Shared<K, T, R> {
    queue: Mutex<Queue<K, T>>,
    capacity: usize,
    runtime: R,
    /// The time of the first call of `watch`, read after `Queue::measured` was set.
    watched: OnceLock<Instant>,
}

struct Queue<K, T> {
    messages: VecDeque<Message<K, T>>,
    /// Set while the reader waits for a message.
    reader: Option<Waker>,
    /// Set while the writer waits for room.
    writer: Option<Waker>,
    /// Set by the first call of `watch`. Before that the clock is not read: a buffer can be full at
    /// every record, and then this costs a noticeable part of its time.
    measured: bool,
    /// When this wait began. `None` if that was before `measured` was set, and so before `watched`.
    since: Option<Instant>,
    reader_is_gone: bool,
    writer_is_gone: bool,
    /// The key of the last record that the reader has finished with.
    processed: Option<K>,
    /// Set together with the last message if that is the error of an item that waited too long. The
    /// message is there in addition to those that have room.
    error: Option<WatchedError>,
}

impl<K, T, R> Shared<K, T, R> {
    /// The only code from outside potok that runs under the lock is the `clone` of a key for a
    /// watcher. The documentation of `Key` says what it must not do. It changes nothing, so the queue
    /// is intact even after a panic there. Records, keys and wakers are dropped after the lock,
    /// because their code may look at the pipeline.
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
    fn watch(&self) {
        self.watched.get_or_init(|| {
            // A wait that begins after this line has its own start. Without it, one that begins
            // while the clock is read would get the earlier time.
            self.lock().measured = true;
            self.runtime.now()
        });
    }

    fn state(&self) -> BufferState {
        // The wait that is found afterwards still goes on at this time, or has not begun yet. So it
        // can be shown as slightly too short, but never as too long.
        let now = self.runtime.now();
        let queue = self.lock();
        let error = queue.error.clone();
        let filled = queue.messages.len();
        let filled = filled.saturating_sub(usize::from(error.is_some()));
        let waits = queue.writer.is_some();
        let since = queue.since.or(self.watched.get().copied());
        let key = queue.processed.clone();
        drop(queue);
        let since = since.filter(|_| waits);
        BufferState {
            capacity: self.capacity,
            filled,
            blocked: since.map(|since| now.saturating_duration_since(since)),
            last_key: key.and_then(|key| key.describe()),
            error,
        }
    }
}

pub(crate) struct Buffer<S, K, T, R> {
    state: State<S, K, T, R>,
    shared: Arc<Shared<K, T, R>>,
    step: Step,
    /// The steps up to this one. They are listed at the start, because the source moves to a task.
    steps: Steps,
    /// How far the input had come with the last message. `None` if that was as far as the key of the
    /// record in it, which the reader has.
    last_time: Option<Option<K>>,
}

enum State<S, K, T, R> {
    /// Nothing runs before the first read. A live buffer never is in this state.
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
    /// A buffer that starts with its first read.
    pub(crate) fn new(source: Fused<S>, capacity: usize, runtime: R, step: Step) -> Self {
        let (shared, steps) = Self::prepare(&source, capacity, runtime, step);
        Self {
            last_time: None,
            state: State::Idle(Some(source)),
            shared,
            step,
            steps,
        }
    }

    /// A buffer that starts now, for an input that does not wait. An item that finds no room within
    /// `max_wait` ends it with an error.
    pub(crate) fn live(
        source: Fused<S>,
        capacity: usize,
        max_wait: Duration,
        runtime: R,
        step: Step,
    ) -> Self
    where
        S: Send + 'static,
    {
        let (shared, steps) = Self::prepare(&source, capacity, runtime, step);
        let writer = Writer::new(shared.clone());
        let task = collect(source, writer, max_wait, step);
        Self {
            // Nothing has come out yet.
            last_time: Some(None),
            state: State::Running(start(shared.clone(), task, true)),
            shared,
            step,
            steps,
        }
    }

    fn prepare(
        source: &Fused<S>,
        capacity: usize,
        runtime: R,
        step: Step,
    ) -> (Arc<Shared<K, T, R>>, Steps) {
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                messages: VecDeque::new(),
                reader: None,
                writer: None,
                measured: false,
                since: None,
                reader_is_gone: false,
                writer_is_gone: false,
                processed: None,
                error: None,
            }),
            capacity,
            runtime,
            watched: OnceLock::new(),
        });
        let mut steps = Steps::default();
        source.list(&mut steps);
        steps.add_buffer(step, shared.clone());
        (shared, steps)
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
            let task = fill(source, Writer::new(self.shared.clone()));
            self.state = State::Running(start(self.shared.clone(), task, false));
        }
        let State::Running(reader) = &mut self.state else {
            unreachable!("it was just started")
        };
        let (item, last_time) = match ready!(reader.poll_receive(cx)) {
            Some(Message::Item(Ok(Event::CompleteTo(key)))) => {
                // A later step can fail with a window that ends now.
                let last = Some(key.clone());
                (Some(Ok(Event::CompleteTo(key))), Some(last))
            }
            Some(Message::Item(item)) => (Some(item), None),
            Some(Message::Beyond(message)) => (Some(message.0), Some(message.1)),
            Some(Message::End(last)) => (None, Some(last)),
            None => (Some(Err(Error::task_stopped(self.step))), None),
        };
        self.last_time = last_time;
        Poll::Ready(item)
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

    fn last_time<'a>(&'a self, limit: Option<&'a K>) -> Option<&'a K> {
        match (&self.last_time, &self.state) {
            (Some(last), _) => last.as_ref().map(|last| at_most(last, limit)),
            // Without a limit, a later step has failed with the last record.
            (None, State::Running(reader)) => limit.or(reader.unfinished.as_ref()),
            (None, State::Idle(_)) => None,
        }
    }
}

/// Starts the task that fills the queue.
fn start<K, T, R: Runtime>(
    shared: Arc<Shared<K, T, R>>,
    task: impl Future<Output = ()> + Send + 'static,
    is_live: bool,
) -> Reader<K, T, R> {
    let (task, handle) = abortable(task);
    shared.runtime.spawn(Box::pin(async {
        // The only possible error says that the reader is gone.
        let _ = task.await;
    }));
    Reader {
        shared,
        next: None,
        is_live,
        has_made_room: false,
        unfinished: None,
        spare: None,
        task: handle,
    }
}

/// Moves the items of the source into the buffer.
async fn fill<S, K, T, R>(mut source: Fused<S>, mut writer: Writer<K, T, R>)
where
    S: Source<Key = K, Record = T>,
    K: Key,
    R: Runtime,
{
    let mut turn = Turn::default();
    loop {
        poll_fn(|cx| turn.poll_go_on(cx)).await;
        // Room comes first: a record that is read earlier would wait outside the buffer.
        // Without a reader none may be read at all, because a source can have side effects.
        if !poll_fn(|cx| writer.poll_room(cx)).await {
            return;
        }
        let item = source.next().await;
        let last = !matches!(item, Some(Ok(_)));
        let reader_was_waiting = writer.send(message(&source, item), None);
        if last {
            return;
        }
        if reader_was_waiting {
            turn.end();
        }
    }
}

/// Does the same for a live input. It reads each item before there is room for it, because only then
/// it knows that something waits behind the full buffer.
async fn collect<S, K, T, R>(
    mut source: Fused<S>,
    mut writer: Writer<K, T, R>,
    max_wait: Duration,
    step: Step,
) where
    S: Source<Key = K, Record = T>,
    K: Key,
    R: Runtime,
{
    let shared = writer.shared.clone();
    let mut turn = Turn::default();
    loop {
        poll_fn(|cx| turn.poll_go_on(cx)).await;
        let item = source.next().await;
        let key = match &item {
            Some(Ok(Event::Record(key, _) | Event::CompleteTo(key))) => Some(key.clone()),
            Some(Err(_)) | None => None,
        };
        let message = message(&source, item);
        let Some(key) = key else {
            // Nothing comes behind the end or an error, so it waits for as long as it has to.
            if poll_fn(|cx| writer.poll_room(cx)).await {
                writer.send(message, None);
            }
            return;
        };
        let room = if max_wait.is_zero() {
            // The first look decides, so nothing waits here.
            writer.room()
        } else {
            let room = poll_fn(|cx| writer.poll_room(cx));
            // This is polled only while there is no room.
            let time = pin!(async { shared.runtime.sleep(max_wait).await });
            match select(room, time).await {
                Either::Left((reader_is_there, _)) => Some(reader_is_there),
                // The reader can have made room after the last look and before the time was up.
                Either::Right(_) => writer.room(),
            }
        };
        match room {
            Some(true) => {
                if writer.send(message, None) {
                    turn.end();
                }
            }
            Some(false) => return,
            None => {
                let error = Error::new(ErrorKind::WaitedTooLong, step).at_key(&key);
                let watched = WatchedError {
                    kind: error.kind(),
                    key: error.key().map(str::to_owned),
                };
                // The input came as far as the item, although that does not go out.
                let last = source.last_time(Some(&key)).cloned();
                let message = Message::Beyond(Box::new((Err(error), last)));
                writer.send(message, Some(watched));
                return;
            }
        }
    }
}

/// The message for an item that the source has just given.
fn message<S: Source>(
    source: &S,
    item: Option<EventResult<S::Key, S::Record>>,
) -> Message<S::Key, S::Record> {
    let Some(item) = item else {
        return Message::End(source.last_time(None).cloned());
    };
    let behind = match &item {
        Ok(Event::Record(key, _) | Event::CompleteTo(key)) => behind(source, key).map(Some),
        Err(_) => Some(source.last_time(None).cloned()),
    };
    match behind {
        None => Message::Item(item),
        Some(last) => Message::Beyond(Box::new((item, last))),
    }
}

/// Puts a waker for this poll into `spare`, unless it is there already.
///
/// Each side does this before it takes the lock. To wait, it swaps its spare with the waker in the
/// queue, so no waker is cloned or dropped under the lock, and one lock is enough.
fn prepare(spare: &mut Option<Waker>, cx: &Context<'_>) {
    if !matches!(spare, Some(waker) if waker.will_wake(cx.waker())) {
        *spare = Some(cx.waker().clone());
    }
}

struct Writer<K, T, R> {
    shared: Arc<Shared<K, T, R>>,
    spare: Option<Waker>,
}

impl<K, T, R: Runtime> Writer<K, T, R> {
    fn new(shared: Arc<Shared<K, T, R>>) -> Self {
        Self {
            shared,
            spare: None,
        }
    }

    /// Waits for room. Returns `false` if the reader is gone, so nobody will take another record.
    fn poll_room(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        prepare(&mut self.spare, cx);
        let mut queue = self.shared.lock();
        if !self.is_full(&queue) {
            return Poll::Ready(!queue.reader_is_gone);
        }
        // A task that is only polled again goes on with the same wait.
        if queue.writer.is_none() && queue.measured {
            // The clock is not read under the lock, so the reader can make room in the meantime.
            drop(queue);
            let now = self.shared.runtime.now();
            queue = self.shared.lock();
            if !self.is_full(&queue) {
                return Poll::Ready(!queue.reader_is_gone);
            }
            queue.since = Some(now);
        }
        mem::swap(&mut queue.writer, &mut self.spare);
        Poll::Pending
    }

    /// Whether the reader is still there, or `None` if there is no room.
    fn room(&self) -> Option<bool> {
        let queue = self.shared.lock();
        (!self.is_full(&queue)).then_some(!queue.reader_is_gone)
    }

    /// The queue of a reader that is gone is empty and stays so.
    fn is_full(&self, queue: &Queue<K, T>) -> bool {
        queue.messages.len() >= self.shared.capacity
    }

    /// Returns whether the reader was waiting for this. If the message is the error of an item that
    /// waited too long, the watchers get it at once.
    fn send(&self, message: Message<K, T>, error: Option<WatchedError>) -> bool {
        let mut queue = self.shared.lock();
        if queue.reader_is_gone {
            // The message is dropped, but not under the lock.
            drop(queue);
            return false;
        }
        queue.messages.push_back(message);
        queue.error = error;
        let reader = queue.reader.take();
        drop(queue);
        reader.map(Waker::wake).is_some()
    }
}

impl<K, T, R> Drop for Writer<K, T, R> {
    fn drop(&mut self) {
        let mut queue = self.shared.lock();
        queue.writer_is_gone = true;
        // A task that the runtime has dropped does not wait any more.
        let waiting = queue.writer.take();
        let reader = queue.reader.take();
        drop(queue);
        drop(waiting);
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

struct Reader<K, T, R> {
    shared: Arc<Shared<K, T, R>>,
    /// A message that was taken out just before giving way. If the read is cancelled at that point,
    /// the message waits here for the next one, in addition to those in the queue. A live buffer has
    /// none here.
    next: Option<Message<K, T>>,
    /// The reader of a live buffer gives a message out at once and gives way at the next read. So a
    /// cancelled read never holds one more than the buffer has room for.
    is_live: bool,
    /// Set if the reader of a live buffer has woken the writer and has not given way since.
    has_made_room: bool,
    /// The key of the record that went out last. When the next one is asked for, the steps after the
    /// buffer have finished with it.
    unfinished: Option<K>,
    spare: Option<Waker>,
    task: AbortHandle,
}

impl<K: Key, T, R> Reader<K, T, R> {
    /// The next message, or `None` if the writer is gone without having sent the end.
    fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<Option<Message<K, T>>> {
        let message = match self.next.take() {
            Some(message) => Some(message),
            None => ready!(self.poll_queue(cx)),
        };
        let item = match &message {
            Some(Message::Item(item)) => Some(item),
            Some(Message::Beyond(message)) => Some(&message.0),
            Some(Message::End(_)) | None => None,
        };
        if let Some(Ok(Event::Record(key, _))) = item {
            self.unfinished = Some(key.clone());
        }
        Poll::Ready(message)
    }

    fn poll_queue(&mut self, cx: &mut Context<'_>) -> Poll<Option<Message<K, T>>> {
        prepare(&mut self.spare, cx);
        // Declared before the guard, so the key that it replaces is not dropped under the lock.
        let mut processed = self.unfinished.take();
        let mut queue = self.shared.lock();
        if processed.is_some() {
            mem::swap(&mut queue.processed, &mut processed);
        }
        if mem::take(&mut self.has_made_room) {
            drop(queue);
            return give_way(cx);
        }
        let Some(message) = queue.messages.pop_front() else {
            if queue.writer_is_gone {
                return Poll::Ready(None);
            }
            mem::swap(&mut queue.reader, &mut self.spare);
            return Poll::Pending;
        };
        let writer = queue.writer.take();
        drop(queue);
        let Some(writer) = writer else {
            return Poll::Ready(Some(message));
        };
        if self.is_live {
            self.has_made_room = true;
            writer.wake();
            return Poll::Ready(Some(message));
        }
        self.next = Some(message);
        writer.wake();
        give_way(cx)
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
