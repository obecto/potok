//! `union` over a list, the position of an input in its errors, and `boxed`. The order of `merge`
//! over a list is tested together with the method, in `merge.rs`.

mod support;

use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::future;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use futures::task::noop_waker_ref;
use potok::prelude::{Event, IntoPipeline, Pipeline, merge, stream as function, union};
use potok::{Error, ErrorKind, EventResult};
use proptest::prelude::*;
use support::{TestRuntime, delayed, within_limit};

type Boxed<K, T> = Pipeline<BoxStream<'static, EventResult<K, T>>>;

fn times(times: &[i32]) -> Boxed<i32, i32> {
    stream::iter(times.to_vec()).keyed(|x| *x).boxed()
}

/// Reads to the end, which has to be an error.
fn error_of<K: potok::Key, T>(pipeline: Boxed<K, T>) -> Error {
    TestRuntime::new(0).run(pipeline.sink(drop)).unwrap_err()
}

#[test]
fn an_empty_list_ends_at_once() {
    let rt = TestRuntime::new(0);
    let none: Vec<_> = rt
        .run(merge(Vec::<Boxed<i32, i32>>::new()).try_collect())
        .unwrap();
    assert!(none.is_empty());
    let none: Vec<_> = rt
        .run(union(Vec::<Boxed<i32, i32>>::new()).try_collect())
        .unwrap();
    assert!(none.is_empty());
}

#[test]
fn an_error_has_the_position_of_its_input() {
    for position in 0..5 {
        let list = |bad: Boxed<i32, i32>| {
            let mut list: Vec<_> = (0..4).map(|_| times(&[1, 2, 3])).collect();
            list.insert(position, bad);
            list
        };
        // It goes back in time, or a step after it fails.
        assert_eq!(
            error_of(merge(list(times(&[2, 1]))).boxed()).input_index(),
            Some(position)
        );
        assert_eq!(
            error_of(union(list(times(&[2, 1]))).boxed()).input_index(),
            Some(position)
        );
        let failing = || times(&[2]).try_map(|_| Err::<i32, _>("bad")).boxed();
        assert_eq!(
            error_of(merge(list(failing())).boxed()).input_index(),
            Some(position)
        );
        assert_eq!(
            error_of(union(list(failing())).boxed()).input_index(),
            Some(position)
        );
    }
}

/// Some inputs have ended before the error, which must not move the others.
#[test]
fn the_position_does_not_change_when_other_inputs_end() {
    let list = || {
        [
            times(&[]),
            times(&[1]),
            times(&[1, 2, 3, 4, 0]),
            times(&[2]),
        ]
    };
    assert_eq!(error_of(merge(list()).boxed()).input_index(), Some(2));
    assert_eq!(error_of(union(list()).boxed()).input_index(), Some(2));
}

#[test]
fn an_error_shows_both_ends_of_a_nested_list() {
    let inner = || {
        [
            times(&[1]),
            times(&[1]),
            times(&[3, 2]).named("yard").boxed(),
        ]
    };
    let merged = merge([merge(inner()).named("house").boxed(), times(&[1])]);
    let error = error_of(merged.boxed());
    assert_eq!(
        (error.input_index(), error.input()),
        (Some(0), Some("yard"))
    );
    assert_eq!((error.key(), error.previous_key()), (Some("2"), Some("3")));
    assert!(
        error
            .to_string()
            .starts_with("input 0 (\"yard\"): `keyed` at "),
        "{error}"
    );

    let united = union([
        times(&[1]).keyed(|x| *x).boxed(),
        union(inner()).keyed(|x| *x).boxed(),
    ]);
    let error = error_of(united.boxed());
    assert_eq!(
        (error.input_index(), error.input()),
        (Some(1), Some("yard"))
    );

    // Also on the way through a function.
    let mut list = merge(inner());
    let copy = function(async move |out| {
        while let Some(x) = list.try_next().await? {
            out.send(x).await;
        }
        Ok(())
    });
    let error = error_of(union([copy.boxed()]).boxed());
    assert_eq!(
        (error.input_index(), error.input()),
        (Some(0), Some("yard"))
    );
}

#[test]
fn only_an_input_from_a_list_has_a_position() {
    let error = error_of(times(&[1]).merge(times(&[2, 1])).boxed());
    assert_eq!(error.input_index(), None);
    assert!(error.to_string().starts_with("`keyed` at "), "{error}");
    // A step after the list is not one of its inputs.
    let failing = merge([times(&[1])]).try_map(|_| Err::<i32, _>("bad"));
    let error = error_of(failing.boxed());
    assert_eq!(
        (error.kind(), error.input_index()),
        (ErrorKind::StepFailed, None)
    );
    let error = error_of(merge([times(&[2, 1])]).boxed());
    assert!(
        error.to_string().starts_with("input 0: `keyed` at "),
        "{error}"
    );
}

#[test]
fn inputs_that_are_always_ready_take_turns() {
    let busy = |name: char| stream::repeat(name).pipeline().boxed();
    let short = stream::iter(['b', 'b']).pipeline().boxed();
    let quiet = stream::pending().pipeline().boxed();
    let sounds = union([busy('a'), short, busy('c'), quiet]);
    let sounds = sounds.into_events().map(|event| match event.unwrap() {
        Event::Record(_, name) => name,
        Event::CompleteTo(_) => unreachable!(),
    });
    let sounds: String = TestRuntime::new(0).run(sounds.take(1000).collect());
    let (start, rest) = sounds.split_at(8);
    assert_eq!(start, "abcabcac");
    assert_eq!(rest, "ac".repeat(496));
}

/// An input that is not asked cannot wake the reader. A round can start at any input, and any of them
/// can end in it.
#[test]
fn every_input_is_asked_once_in_a_round() {
    const COUNT: usize = 5;
    for (start, ended) in (0..COUNT).flat_map(|start| (0..1 << COUNT).map(move |x| (start, x))) {
        let asked = Arc::new(Mutex::new(Vec::new()));
        // The inputs before `start` have a record, so the next round starts there.
        let inputs = (0..COUNT).map(|input| {
            let asked = asked.clone();
            let mut record = (input < start).then_some(input);
            let events = stream::poll_fn(move |_| {
                asked.lock().unwrap().push(input);
                match record.take() {
                    None if ended & (1 << input) == 0 => Poll::Pending,
                    record => Poll::Ready(record),
                }
            });
            events.pipeline()
        });
        let mut all = union(inputs);
        let mut poll = || all.poll_next_unpin(&mut Context::from_waker(noop_waker_ref()));
        for input in 0..start {
            assert!(matches!(poll(), Poll::Ready(Some(Ok(x))) if x == input));
        }
        asked.lock().unwrap().clear();
        let everything_ended = ended == (1 << COUNT) - 1;
        assert_eq!(poll().is_ready(), everything_ended);
        let round: Vec<_> = (start..COUNT).chain(0..start).collect();
        assert_eq!(*asked.lock().unwrap(), round, "{ended:05b} ended");
    }
}

#[test]
fn a_list_ends_with_its_last_input() {
    let rt = TestRuntime::new(0);
    let inputs = [(1, 'a'), (5, 'b'), (3, 'c')].map(|item| delayed(&rt, [item]).pipeline());
    let all: String = rt.run(union(inputs).try_collect()).unwrap();
    assert_eq!(all, "acb");
}

/// The list may borrow, and the result does not.
#[test]
fn the_result_does_not_borrow_the_list() {
    let rt = TestRuntime::new(0);
    let numbers = {
        let rooms = [vec![1, 4], vec![2, 3]];
        let inputs = || {
            rooms
                .iter()
                .map(|room| stream::iter(room.clone()).keyed(|x| *x))
        };
        let merged = merge(inputs()).buffer_on(1, rt.clone());
        merged
            .keyed(|x| *x)
            .merge(union(inputs()).filter(|_| false).keyed(|x| *x))
    };
    assert_eq!(
        rt.run(numbers.try_collect::<Vec<_>>()).unwrap(),
        [1, 2, 3, 4]
    );
}

#[test]
fn a_boxed_pipeline_keeps_its_keys_signals_and_errors() {
    use Event::{CompleteTo, Record};
    let events = [
        Record(1, 'a'),
        CompleteTo(4),
        Record(6, 'b'),
        Record(5, 'c'),
    ];
    let boxed = potok::from_events(stream::iter(events))
        .named("door")
        .boxed();
    let mut all: Vec<_> = TestRuntime::new(0).run(boxed.into_events().collect());
    let error = all.pop().unwrap().unwrap_err();
    assert_eq!((error.key(), error.input()), (Some("5"), Some("door")));
    let all: Vec<_> = all.into_iter().map(Result::unwrap).collect();
    assert_eq!(all, events[..3]);
}

#[test]
fn lists_give_way() {
    within_limit(|| {
        let busy = || stream::repeat(1).pipeline().filter(|_| false).boxed();
        let mut nothing = union([busy(), busy(), busy()]);
        assert!(
            TestRuntime::new(0)
                .run(future::poll_immediate(nothing.next()))
                .is_none()
        );
        let old = || potok::from_events(stream::repeat(Event::<i32, i32>::CompleteTo(1))).boxed();
        let mut nothing = merge([old(), old(), old()]);
        assert!(
            TestRuntime::new(0)
                .run(future::poll_immediate(nothing.next()))
                .is_none()
        );
    });
}

proptest! {
    /// Every record arrives once, in the order of its input and at its time.
    #[test]
    fn a_union_gives_every_record_when_it_comes(
        delays in prop::collection::vec(prop::collection::vec(0_u64..4, 0..10), 0..6),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let mut expected = Vec::new();
        let inputs: Vec<_> = delays.iter().enumerate().map(|(input, delays)| {
            let mut time = 0;
            let items: Vec<_> = delays.iter().enumerate().map(|(position, delay)| {
                time += delay;
                expected.push((time, input, position));
                (*delay, (time, input, position))
            }).collect();
            delayed(&rt, items).pipeline()
        }).collect();
        let clock = rt.clone();
        let records = union(inputs).map(move |record| {
            assert_eq!(clock.now().as_millis(), u128::from(record.0), "it did not wait");
            record
        });
        let mut all: Vec<_> = rt.run(records.try_collect()).unwrap();
        for (input, delays) in delays.iter().enumerate() {
            let positions = all.iter().filter(|record| record.1 == input).map(|record| record.2);
            prop_assert!(positions.eq(0..delays.len()));
        }
        all.sort();
        expected.sort();
        prop_assert_eq!(all, expected);
    }
}
