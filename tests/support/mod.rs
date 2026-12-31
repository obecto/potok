//! A runtime for tests: one thread, a clock that moves only when nothing else can, and an order of
//! the tasks that depends only on the seed.
#![allow(dead_code)] // Every test file uses a part of it.

pub mod clock;
pub mod items;

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use futures::Stream;
use futures::future::BoxFuture;
use futures::task::{ArcWake, waker};
use potok::Runtime;

#[derive(Clone)]
pub struct TestRuntime(Arc<Mutex<State>>);

struct State {
    start: Instant,
    now: Duration,
    clock_reads: usize,
    random: u64,
    tasks: Vec<Task>,
    sleepers: Vec<(Duration, Waker)>,
}

struct Task {
    future: BoxFuture<'static, ()>,
    woken: Arc<Woken>,
}

struct Woken(AtomicBool);

impl Woken {
    fn new() -> Arc<Self> {
        Arc::new(Self(AtomicBool::new(true)))
    }
}

impl ArcWake for Woken {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.store(true, Ordering::SeqCst);
    }
}

impl TestRuntime {
    pub fn new(seed: u64) -> Self {
        let state = State {
            start: Instant::now(),
            now: Duration::ZERO,
            clock_reads: 0,
            random: seed,
            tasks: vec![],
            sleepers: vec![],
        };
        Self(Arc::new(Mutex::new(state)))
    }

    /// How far the clock has moved.
    pub fn elapsed(&self) -> Duration {
        self.0.lock().unwrap().now
    }

    /// How often potok has asked for the time.
    pub fn clock_reads(&self) -> usize {
        self.0.lock().unwrap().clock_reads
    }

    /// Runs `main` and all tasks. Only woken tasks are polled, so a lost wake-up shows as a stall.
    pub fn run<F: Future>(&self, main: F) -> F::Output {
        self.try_run(main)
            .expect("nothing is left that could wake the test up")
    }

    /// Like `run`, but returns `None` if nothing can continue any more.
    pub fn try_run<F: Future>(&self, main: F) -> Option<F::Output> {
        let mut main = pin!(main);
        let woken = Woken::new();
        loop {
            // The position after all tasks stands for `main`.
            let mut ready = self.woken_tasks();
            if woken.0.load(Ordering::SeqCst) {
                ready.push(usize::MAX);
            }
            match self.pick(&ready) {
                Some(usize::MAX) => {
                    woken.0.store(false, Ordering::SeqCst);
                    let waker = waker(woken.clone());
                    if let Poll::Ready(out) = main.as_mut().poll(&mut Context::from_waker(&waker)) {
                        return Some(out);
                    }
                }
                Some(index) => self.poll_task(index),
                None if self.advance() => {}
                None => return None,
            }
        }
    }

    /// Lets the tasks go on as far as they can without time passing. Returns how many are left.
    pub fn settle(&self) -> usize {
        while let Some(index) = self.pick(&self.woken_tasks()) {
            self.poll_task(index);
        }
        self.0.lock().unwrap().tasks.len()
    }

    /// Polls one task. Returns how many are left.
    pub fn step(&self) -> usize {
        if let Some(index) = self.pick(&self.woken_tasks()) {
            self.poll_task(index);
        }
        self.0.lock().unwrap().tasks.len()
    }

    fn woken_tasks(&self) -> Vec<usize> {
        let state = self.0.lock().unwrap();
        let woken = |index: &usize| state.tasks[*index].woken.0.load(Ordering::SeqCst);
        (0..state.tasks.len()).filter(woken).collect()
    }

    fn pick(&self, ready: &[usize]) -> Option<usize> {
        let mut state = self.0.lock().unwrap();
        // splitmix64
        state.random = state.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = state.random;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
        (!ready.is_empty()).then(|| ready[(x % ready.len() as u64) as usize])
    }

    fn poll_task(&self, index: usize) {
        // The task is taken out, because it may start others while it runs.
        let mut task = self.0.lock().unwrap().tasks.swap_remove(index);
        task.woken.0.store(false, Ordering::SeqCst);
        let waker = waker(task.woken.clone());
        // Like a real runtime, this one survives a task that panics.
        let poll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            task.future.as_mut().poll(&mut Context::from_waker(&waker))
        }));
        if let Ok(Poll::Pending) = poll {
            self.0.lock().unwrap().tasks.push(task);
        }
    }

    /// Moves the clock to the next sleeper. Returns whether there is one.
    fn advance(&self) -> bool {
        let mut state = self.0.lock().unwrap();
        let Some(next) = state.sleepers.iter().map(|(until, _)| *until).min() else {
            return false;
        };
        state.now = next;
        let (due, later) = state
            .sleepers
            .drain(..)
            .partition(|(until, _)| *until <= next);
        state.sleepers = later;
        drop(state);
        let due: Vec<(Duration, Waker)> = due;
        due.into_iter().for_each(|(_, waker)| waker.wake());
        true
    }
}

impl Runtime for TestRuntime {
    fn spawn(&self, future: BoxFuture<'static, ()>) {
        self.0.lock().unwrap().tasks.push(Task {
            future,
            woken: Woken::new(),
        });
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        let until = self.elapsed() + duration;
        Box::pin(Sleep {
            runtime: self.clone(),
            until,
        })
    }

    fn now(&self) -> Instant {
        let mut state = self.0.lock().unwrap();
        state.clock_reads += 1;
        state.start + state.now
    }
}

/// Keeps the only task of a pipeline, so the test itself polls or drops it, and moves the clock.
#[derive(Clone)]
pub struct OneTask {
    task: Arc<Mutex<Option<BoxFuture<'static, ()>>>>,
    clock: Arc<Mutex<Instant>>,
    reading: Arc<Mutex<Option<Reading>>>,
    before_look: Arc<Mutex<Option<Other>>>,
}

type Reading = Box<dyn FnOnce() -> Instant + Send>;
type Other = Box<dyn FnOnce() + Send>;

impl OneTask {
    pub fn new() -> Self {
        Self {
            task: Arc::default(),
            clock: Arc::new(Mutex::new(Instant::now())),
            reading: Arc::default(),
            before_look: Arc::default(),
        }
    }

    pub fn advance(&self, time: Duration) {
        *self.clock.lock().unwrap() += time;
    }

    /// Runs `reading` in place of the next reading of the clock. It stands for what other threads do
    /// before and after that moment, and returns the time that was read.
    pub fn replace_next_reading(&self, reading: impl FnOnce() -> Instant + Send + 'static) {
        *self.reading.lock().unwrap() = Some(Box::new(reading));
    }

    /// Polls the task and runs `other` just before the task or a timer in it first looks at the clock.
    /// It stands for what other threads do at that moment. Returns whether there was such a look.
    pub fn poll_with(&self, waker: &Waker, other: impl FnOnce() + Send + 'static) -> bool {
        *self.before_look.lock().unwrap() = Some(Box::new(other));
        self.poll(waker);
        self.before_look.lock().unwrap().take().is_none()
    }

    pub fn has_ended(&self) -> bool {
        self.task.lock().unwrap().is_none()
    }

    /// Polls the task, if it has not completed.
    pub fn poll(&self, waker: &Waker) {
        let Some(mut task) = self.task.lock().unwrap().take() else {
            return;
        };
        if task
            .as_mut()
            .poll(&mut Context::from_waker(waker))
            .is_pending()
        {
            *self.task.lock().unwrap() = Some(task);
        }
    }

    /// Drops the task, as a runtime does that shuts down.
    pub fn stop(&self) {
        let task = self.task.lock().unwrap().take();
        drop(task);
    }
}

impl Runtime for OneTask {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        let before = self.task.lock().unwrap().replace(task);
        assert!(before.is_none(), "the pipeline has one task");
    }

    /// Wakes nobody: the test moves the clock and polls the task itself.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        let clock = self.clock.clone();
        let until = *clock.lock().unwrap() + duration;
        let before_look = self.before_look.clone();
        Box::pin(std::future::poll_fn(move |_| {
            run(&before_look);
            match *clock.lock().unwrap() >= until {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        }))
    }

    fn now(&self) -> Instant {
        run(&self.before_look);
        let reading = self.reading.lock().unwrap().take();
        match reading {
            Some(reading) => reading(),
            None => *self.clock.lock().unwrap(),
        }
    }
}

fn run(other: &Mutex<Option<Other>>) {
    let other = other.lock().unwrap().take();
    if let Some(other) = other {
        other();
    }
}

struct Sleep {
    runtime: TestRuntime,
    until: Duration,
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.runtime.0.lock().unwrap();
        if state.now >= self.until {
            return Poll::Ready(());
        }
        state.sleepers.push((self.until, cx.waker().clone()));
        Poll::Pending
    }
}

/// Fails if `test` takes longer than ten seconds. It runs on a thread of its own, so this also works
/// for a test that never lets its runtime go on.
pub fn within_limit(test: impl FnOnce() + Send + 'static) {
    let (done, wait) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match wait.recv_timeout(Duration::from_secs(10)) {
        Err(RecvTimeoutError::Timeout) => panic!("the test does not come to an end"),
        // After a panic the channel is closed, and the panic goes on here.
        _ => thread
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
    }
}

/// Sends each item after its own delay in milliseconds.
pub fn delayed<T: Send + 'static>(
    runtime: &TestRuntime,
    items: impl IntoIterator<Item = (u64, T), IntoIter: Send + 'static>,
) -> impl Stream<Item = T> + Send + 'static {
    let runtime = runtime.clone();
    futures::stream::unfold(items.into_iter(), move |mut items| {
        let runtime = runtime.clone();
        async move {
            let (delay, item) = items.next()?;
            if delay > 0 {
                runtime.sleep(Duration::from_millis(delay)).await;
            }
            Some((item, items))
        }
    })
}
