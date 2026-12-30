//! A bounded queue between two tasks.
//!
//! Whoever wakes the other side gives way to the runtime once. Without this, the two sides can end
//! up taking turns instead of running in parallel: Tokio, for one, keeps a woken task on the thread
//! that woke it until the task that runs there gives way. A step that computes without waiting
//! would then hold back the other side until the buffer is full or empty.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker, ready};

use futures_core::Stream;
use futures_util::StreamExt;
use futures_util::future::{AbortHandle, abortable, poll_fn};

use crate::error::{Error, Step};
use crate::pipeline::Fused;
use crate::runtime::Runtime;

/// An item of the source. `None` is its end.
type Message<E> = Option<Result<E, Error>>;

struct Queue<E> {
    messages: VecDeque<Message<E>>,
    capacity: usize,
    /// Set while the reader waits for a message.
    reader: Option<Waker>,
    /// Set while the writer waits for room.
    writer: Option<Waker>,
    writer_is_gone: bool,
}

type Shared<E> = Arc<Mutex<Queue<E>>>;

/// No code of the program runs under the lock, so a panic cannot leave the queue half changed.
fn lock<E>(queue: &Shared<E>) -> MutexGuard<'_, Queue<E>> {
    queue
        .lock()
        .expect("nothing panics while it holds the lock")
}

pub(crate) struct Buffer<S, E, R> {
    state: State<S, E, R>,
    step: Step,
}

enum State<S, E, R> {
    /// Nothing runs before the first read.
    Idle(Option<(Fused<S>, usize, R)>),
    Running(Reader<E>),
}

impl<S, E, R> Buffer<S, E, R> {
    pub(crate) fn new(source: Fused<S>, capacity: usize, runtime: R, step: Step) -> Self {
        Self {
            state: State::Idle(Some((source, capacity, runtime))),
            step,
        }
    }
}

impl<S, E, R> Unpin for Buffer<S, E, R> {}

impl<S, E, R> Stream for Buffer<S, E, R>
where
    S: Stream<Item = Result<E, Error>> + Unpin + Send + 'static,
    E: Send + 'static,
    R: Runtime,
{
    type Item = Result<E, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let State::Idle(parts) = &mut self.state {
            let (source, capacity, runtime) = parts.take().expect("a buffer starts once");
            self.state = State::Running(start(source, capacity, &runtime));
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

fn start<S, E>(source: Fused<S>, capacity: usize, runtime: &impl Runtime) -> Reader<E>
where
    S: Stream<Item = Result<E, Error>> + Unpin + Send + 'static,
    E: Send + 'static,
{
    let queue = Arc::new(Mutex::new(Queue {
        messages: VecDeque::new(),
        capacity,
        reader: None,
        writer: None,
        writer_is_gone: false,
    }));
    let (task, handle) = abortable(fill(source, Writer(queue.clone())));
    runtime.spawn(Box::pin(async {
        // The only possible error says that the reader is gone.
        let _ = task.await;
    }));
    Reader {
        queue,
        next: None,
        task: handle,
    }
}

/// Moves the items of the source into the buffer.
async fn fill<S, E>(mut source: Fused<S>, writer: Writer<E>)
where
    S: Stream<Item = Result<E, Error>> + Unpin,
{
    loop {
        // Room comes first: a record that is read earlier would wait outside the buffer.
        poll_fn(|cx| writer.poll_room(cx)).await;
        let message = source.next().await;
        let last = !matches!(message, Some(Ok(_)));
        let reader_was_waiting = writer.send(message);
        if last {
            return;
        }
        if reader_was_waiting {
            give_way().await;
        }
    }
}

/// Returns to the runtime once and asks to be continued right away.
///
/// The task goes to the end of the line, where another thread can pick it up.
async fn give_way() {
    let mut done = false;
    poll_fn(|cx| {
        if done {
            return Poll::Ready(());
        }
        done = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

struct Writer<E>(Shared<E>);

impl<E> Writer<E> {
    fn poll_room(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut queue = lock(&self.0);
        if queue.messages.len() < queue.capacity {
            return Poll::Ready(());
        }
        queue.writer = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Returns whether the reader was waiting for this.
    fn send(&self, message: Message<E>) -> bool {
        let mut queue = lock(&self.0);
        queue.messages.push_back(message);
        let reader = queue.reader.take();
        drop(queue);
        reader.map(Waker::wake).is_some()
    }
}

impl<E> Drop for Writer<E> {
    fn drop(&mut self) {
        let mut queue = lock(&self.0);
        queue.writer_is_gone = true;
        let reader = queue.reader.take();
        drop(queue);
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

struct Reader<E> {
    queue: Shared<E>,
    /// A message that was taken out just before giving way.
    next: Option<Message<E>>,
    task: AbortHandle,
}

impl<E> Reader<E> {
    /// The next message, or `None` if the writer is gone without having sent the end.
    fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<Option<Message<E>>> {
        if let Some(message) = self.next.take() {
            return Poll::Ready(Some(message));
        }
        let mut queue = lock(&self.queue);
        let Some(message) = queue.messages.pop_front() else {
            if queue.writer_is_gone {
                return Poll::Ready(None);
            }
            queue.reader = Some(cx.waker().clone());
            return Poll::Pending;
        };
        let writer = queue.writer.take();
        drop(queue);
        let Some(writer) = writer else {
            return Poll::Ready(Some(message));
        };
        self.next = Some(message);
        writer.wake();
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Stops the task, also when it waits for a quiet source.
impl<E> Drop for Reader<E> {
    fn drop(&mut self) {
        self.task.abort();
    }
}
