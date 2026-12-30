//! Streams that are written as async functions.

mod support;

use std::num::ParseIntError;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::{self, Either, FutureExt};
use futures::stream::{self, FuturesUnordered, StreamExt, TryStreamExt};
use futures::task::noop_waker_ref;
use futures::{Future, Stream};
use potok::prelude::{Event, IntoPipeline, merge, stream as function};
use potok::{BoxError, ErrorKind, Out};
use support::{TestRuntime, delayed, within_limit};

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn add(&self, line: impl Into<String>) {
        self.0.lock().unwrap().push(line.into());
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

/// Writes down that it was dropped.
struct Guard(Log);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.add("dropped");
    }
}

fn poll<S: Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
    Pin::new(stream).poll_next(&mut Context::from_waker(noop_waker_ref()))
}

#[test]
fn it_runs_only_while_it_is_read() {
    let log = Log::default();
    let (inside, guard) = (log.clone(), Guard(log.clone()));
    let mut numbers = function(async move |out| {
        let _guard = guard;
        for x in 1..=2 {
            inside.add(format!("sends {x}"));
            out.send(x).await;
            inside.add(format!("sent {x}"));
        }
        Ok(())
    });
    assert!(log.take().is_empty(), "nothing runs before the first read");
    assert!(matches!(poll(&mut numbers), Poll::Ready(Some(Ok(1)))));
    // It is not "sent" yet: the reader has it, but has not asked for the next one.
    assert_eq!(log.take(), ["sends 1"]);
    assert!(matches!(poll(&mut numbers), Poll::Ready(Some(Ok(2)))));
    assert_eq!(log.take(), ["sent 1", "sends 2"]);
    assert!(matches!(poll(&mut numbers), Poll::Ready(None)));
    assert_eq!(log.take(), ["sent 2", "dropped"]);
    assert!(matches!(poll(&mut numbers), Poll::Ready(None)));
}

#[test]
fn dropping_the_stream_drops_the_function() {
    let log = Log::default();
    let guard = Guard(log.clone());
    let mut numbers = function(async move |out| {
        let _guard = guard;
        out.send(1).await;
        future::pending::<()>().await;
        Ok(())
    });
    assert!(matches!(poll(&mut numbers), Poll::Ready(Some(Ok(1)))));
    assert!(poll(&mut numbers).is_pending());
    assert!(log.take().is_empty());
    drop(numbers);
    assert_eq!(log.take(), ["dropped"]);
}

/// The function reads two inputs with delays and borrows a value from outside.
#[test]
fn it_reads_several_inputs() {
    let rt = TestRuntime::new(7);
    let limits = vec![10, 20];
    let mut left = delayed(&rt, [(1, 5), (1, 25), (1, 15)]).pipeline();
    let mut right = delayed(&rt, [(9, 1), (1, 2)]).pipeline();
    let sums = function(async |out| {
        while let Some(x) = left.try_next().await? {
            let y = right.try_next().await?.unwrap_or(0);
            for limit in &limits {
                if x > *limit {
                    out.send((x + y, *limit)).await;
                }
            }
        }
        Ok(())
    });
    let sums: Vec<_> = rt.run(sums.try_collect()).unwrap();
    assert_eq!(sums, [(27, 10), (27, 20), (15, 10)]);
}

#[test]
fn an_error_comes_after_the_records_before_it() {
    let numbers = |texts: &'static [&'static str]| {
        function(async move |out| {
            for text in texts {
                match *text {
                    "stop" => return Err("stopped".into()),
                    text => out.send(text.parse::<i32>()?).await,
                }
            }
            Ok(())
        })
    };
    let read = |texts| -> Vec<_> { TestRuntime::new(0).run(numbers(texts).collect()) };

    let mut results = read(&["1", "2", "x", "3"]);
    let error = results.pop().unwrap().unwrap_err();
    assert_eq!(
        results.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(error.kind(), ErrorKind::StepFailed);
    assert_eq!(error.step().operator, "stream");
    assert_eq!(error.step().location.file(), file!());
    let source = std::error::Error::source(&error).unwrap();
    assert!(source.is::<ParseIntError>());

    let error = read(&["stop"]).pop().unwrap().unwrap_err();
    let source = std::error::Error::source(&error).unwrap();
    assert_eq!(source.to_string(), "stopped");
}

#[test]
fn an_error_of_another_pipeline_stays_as_it_is() {
    let mut times = stream::iter([1, 90, 80]).keyed(|x| *x).named("times");
    let numbers = function(async move |out| {
        while let Some(x) = times.try_next().await? {
            out.send(Event::Record(x / 10, x)).await;
        }
        Ok(())
    });
    // In a merge, the 80 must not be taken for a time of the new keys.
    let left = potok::try_from_events(numbers);
    let right = stream::iter([0, 9, 10]).keyed(|x| *x);
    let mut results: Vec<_> = TestRuntime::new(0).run(left.merge(right).collect());
    let error = results.pop().unwrap().unwrap_err();
    assert_eq!(
        results.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
        [1, 0, 90]
    );
    assert_eq!(error.kind(), ErrorKind::BackInTime);
    assert_eq!((error.input(), error.key()), (Some("times"), Some("80")));
}

/// Polls a future once and leaves it.
async fn once(future: impl Future<Output = ()>) {
    let mut future = pin!(future);
    future::poll_fn(|cx| Poll::Ready(future.poll_unpin(cx).is_ready())).await;
}

#[test]
fn a_record_that_was_handed_over_goes_out() {
    within_limit(|| {
        // The function stops waiting and sends more, or ends.
        let numbers = function(async |out| {
            once(out.send(1)).await;
            out.send(2).await;
            once(out.send(3)).await;
            Ok(())
        });
        let all: Vec<_> = TestRuntime::new(0).run(numbers.try_collect()).unwrap();
        assert_eq!(all, [1, 2, 3]);

        let failing = function(async |out| {
            once(out.send(1)).await;
            Err("stopped".into())
        });
        let all: Vec<_> = TestRuntime::new(0).run(failing.collect());
        assert!(matches!(all[..], [Ok(1), Err(_)]));

        // While there is no room, the second one is not handed over, and takes nobody's place.
        let numbers = function(async |out| {
            once(out.send(1)).await;
            once(out.send(2)).await;
            out.send(3).await;
            Ok(())
        });
        let all: Vec<_> = TestRuntime::new(0).run(numbers.try_collect()).unwrap();
        assert_eq!(all, [1, 3]);
    });
}

/// The room is free again when the function stops waiting, but nothing asked for it since.
#[test]
fn a_record_that_found_no_room_is_dropped() {
    let numbers = function(async |out| {
        once(out.send(1)).await;
        let mut second = Box::pin(out.send(2));
        once(&mut second).await;
        // The reader takes the first record here.
        let mut waited = false;
        future::poll_fn(|cx| {
            cx.waker().wake_by_ref();
            match std::mem::replace(&mut waited, true) {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        })
        .await;
        drop(second);
        out.send(3).await;
        Ok(())
    });
    let all: Vec<_> = TestRuntime::new(0).run(numbers.try_collect()).unwrap();
    assert_eq!(all, [1, 3]);
}

#[test]
fn a_panic_reaches_the_reader() {
    let mut numbers = function(async |out| {
        out.send(1).await;
        panic!("broken sensor");
    });
    let first = poll(&mut numbers);
    let panic = catch_unwind(AssertUnwindSafe(|| poll(&mut numbers).is_ready())).unwrap_err();
    assert_eq!(panic.downcast_ref(), Some(&"broken sensor"));
    assert!(matches!(first, Poll::Ready(Some(Ok(1)))));
}

/// A function with a name, here for records that borrow.
#[test]
fn a_named_function_can_be_a_stream() {
    async fn words(out: &mut Out<'_, &str>) -> Result<(), BoxError> {
        out.send("one").await;
        send_two(out).await
    }
    async fn send_two(out: &mut Out<'_, &str>) -> Result<(), BoxError> {
        out.send("two").await;
        Ok(())
    }
    let all: Vec<_> = TestRuntime::new(0)
        .run(function(words).try_collect())
        .unwrap();
    assert_eq!(all, ["one", "two"]);
}

#[test]
fn records_can_borrow() {
    let text = String::from("one two");
    let words = function(async |out| {
        for word in text.split(' ') {
            out.send(word).await;
        }
        Ok(())
    });
    let all: Vec<_> = TestRuntime::new(0).run(words.try_collect()).unwrap();
    assert_eq!(all, ["one", "two"]);
}

/// Something else is ready first, each time after another part of the wait.
#[test]
fn a_function_can_wait_for_several_things() {
    let rt = TestRuntime::new(3);
    let clock = rt.clone();
    let mut numbers = function(async move |out| {
        for x in 0..20 {
            let sleep = sleep(&clock, x % 4);
            let send = pin!(out.send(x));
            match future::select(send, sleep).await {
                Either::Left(((), sleep)) => sleep.await,
                Either::Right(((), _)) => {}
            }
        }
        Ok(())
    });
    let all = rt.run(async {
        let mut all = Vec::new();
        while let Some(x) = numbers.try_next().await.unwrap() {
            all.push(x);
            sleep(&rt, 2).await;
        }
        all
    });
    assert_eq!(all, (0..20).collect::<Vec<_>>());
}

fn sleep(runtime: &TestRuntime, millis: u64) -> impl Future<Output = ()> + Unpin + use<> {
    potok::Runtime::sleep(runtime, Duration::from_millis(millis))
}

/// `FuturesUnordered` polls a future only after the waker that it gave to this future was woken.
#[test]
fn send_wakes_whoever_waits_for_it() {
    within_limit(|| {
        let numbers = function(async |out| {
            // The reader's own waker is the first one that waits.
            once(out.send(0)).await;
            let send_all = async {
                for x in 1..100 {
                    out.send(x).await;
                }
            };
            let mut parts = FuturesUnordered::from_iter([send_all]);
            while parts.next().await.is_some() {}
            Ok(())
        });
        let all: Vec<_> = TestRuntime::new(0).run(numbers.try_collect()).unwrap();
        assert!(all.into_iter().eq(0..100));
    });
}

/// The reader can move to another task between two records.
#[test]
fn a_stream_can_move_to_another_task() {
    let rt = TestRuntime::new(0);
    let mut numbers = function(async |out| {
        for x in 0..5 {
            out.send(x).await;
        }
        Ok(())
    });
    for x in 0..5 {
        let (next, rest) = rt.run(numbers.into_future());
        assert_eq!(next.unwrap().unwrap(), x);
        numbers = rest;
    }
}

#[test]
fn records_of_a_function_can_have_keys_and_signals() {
    let events = function(async |out| {
        out.send(Event::Record(1, 'a')).await;
        out.send(Event::CompleteTo(3)).await;
        Ok(())
    });
    let letters = potok::try_from_events(events);
    let quiet = potok::from_events(stream::iter([Event::Record(4, 'b')]));
    let all: Vec<_> = TestRuntime::new(0)
        .run(
            merge([letters.boxed(), quiet.boxed()])
                .into_events()
                .try_collect(),
        )
        .unwrap();
    use Event::{CompleteTo, Record};
    assert_eq!(all, [Record(1, 'a'), CompleteTo(3), Record(4, 'b')]);
}

/// Nothing comes out, but the inputs are always ready. A task beside it gets its turn.
#[test]
fn a_function_over_a_busy_input_gives_way() {
    within_limit(|| {
        let taken = Arc::new(AtomicUsize::new(0));
        let counter = taken.clone();
        let busy = stream::repeat_with(move || counter.fetch_add(1, Ordering::SeqCst));
        let mut busy = busy.pipeline();
        let mut nothing = function(async move |out| {
            while let Some(x) = busy.try_next().await? {
                if x == usize::MAX {
                    out.send(x).await;
                }
            }
            Ok(())
        });
        for _ in 0..3 {
            assert!(poll(&mut nothing).is_pending());
        }
        assert!(taken.load(Ordering::SeqCst) < 1000);

        let mut busy = function(async |out| {
            loop {
                out.send(()).await;
            }
        });
        let ready = (0..1000).take_while(|_| poll(&mut busy).is_ready());
        assert!(ready.count() < 1000, "the reader gives way");
    });
}
