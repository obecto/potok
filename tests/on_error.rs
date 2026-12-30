//! What the program decides when a step fails.

use std::error::Error as _;
use std::fmt;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{BoxError, Error, ErrorKind};
use proptest::prelude::*;

/// Keeps the record that failed, as a program would do to use it in the handler.
#[derive(Debug, PartialEq)]
struct TooHot(i32);

impl fmt::Display for TooHot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} is too hot", self.0)
    }
}

impl std::error::Error for TooHot {}

fn check(celsius: i32) -> Result<i32, TooHot> {
    if celsius >= 50 {
        Err(TooHot(celsius))
    } else {
        Ok(celsius)
    }
}

/// The record that `check` refused.
fn refused(error: &Error) -> i32 {
    error.source().unwrap().downcast_ref::<TooHot>().unwrap().0
}

/// Replaces 50 to 59, skips 60 to 69, ends the stream with the same error for 70 to 79 and with
/// another one from 80 on.
fn decide(error: Error) -> Result<Option<i32>, BoxError> {
    match refused(&error) {
        celsius @ 50..60 => Ok(Some(-celsius)),
        60..70 => Ok(None),
        70..80 => Err(error.into()),
        _ => Err("fire".into()),
    }
}

/// The results before the error, and the error. Nothing may come after it.
fn read<T>(pipeline: impl futures::Stream<Item = Result<T, Error>>) -> (Vec<T>, Option<Error>) {
    let mut results: Vec<_> = block_on(pipeline.collect());
    let error = match results.pop() {
        Some(Err(error)) => Some(error),
        last => {
            results.extend(last);
            None
        }
    };
    (results.into_iter().map(Result::unwrap).collect(), error)
}

/// The same step as a pipeline and in a graph. The key of each record is its position.
fn both_forms(records: &[i32]) -> [(Vec<i32>, Option<Error>); 2] {
    let source = || {
        stream::iter(records.iter().copied().enumerate())
            .keyed(|r| r.0)
            .map(|r| r.1)
    };
    [
        read(source().try_map(check).on_error(decide)),
        read(source().graph(|c| c.try_map(check).on_error(decide))),
    ]
}

#[test]
fn the_handler_replaces_or_skips_and_the_stream_goes_on() {
    for (results, error) in both_forms(&[20, 50, 21, 60, 61, 22]) {
        assert_eq!(results, [20, -50, 21, 22]);
        assert!(error.is_none());
    }
}

#[test]
fn the_handler_can_end_the_stream_with_the_same_error() {
    for (results, error) in both_forms(&[20, 50, 70, 21]) {
        assert_eq!(results, [20, -50]);
        let error = error.unwrap();
        assert_eq!(error.kind(), ErrorKind::StepFailed);
        assert_eq!(error.step().operator, "try_map");
        assert_eq!(error.step().location.file(), file!());
        assert_eq!(error.key(), Some("2"));
        assert_eq!(refused(&error), 70);
    }
}

#[test]
fn the_handler_can_end_the_stream_with_another_error() {
    for (results, error) in both_forms(&[20, 60, 80, 21]) {
        assert_eq!(results, [20]);
        let error = error.unwrap();
        assert_eq!(error.kind(), ErrorKind::StepFailed);
        assert_eq!(error.step().operator, "try_map");
        assert_eq!(error.key(), Some("2"));
        assert_eq!(error.source().unwrap().to_string(), "fire");
    }
}

#[test]
fn the_handler_sees_the_step_the_key_and_the_cause() {
    for in_graph in [false, true] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let handler = move |error: Error| {
            let key = error.key().unwrap().to_owned();
            log.lock()
                .unwrap()
                .push((error.step().operator, key, refused(&error)));
            Ok(None)
        };
        let source = stream::iter([20, 55, 65]).keyed(|celsius| *celsius);
        let results = if in_graph {
            read(source.graph(|c| c.try_map(check).on_error(handler)))
        } else {
            read(source.try_map(check).on_error(handler))
        };
        assert_eq!(results.0, [20]);
        let expected = [55, 65].map(|celsius| ("try_map", celsius.to_string(), celsius));
        assert_eq!(*seen.lock().unwrap(), expected);
    }
}

/// An error of another pipeline, for its record with the key 90.
fn foreign() -> Error {
    let (_, error) = read(stream::iter([100, 90]).keyed(|x| *x));
    let error = error.unwrap();
    assert_eq!(error.key(), Some("90"));
    error
}

/// The same without a key.
fn foreign_without_key() -> Error {
    let source = stream::iter([90]).pipeline();
    let (_, error) = read(source.try_map(check));
    let error = error.unwrap();
    assert_eq!(error.key(), None);
    error
}

/// Three records. The second one brings along the error of another pipeline.
fn with(foreign: Error) -> Pipeline<impl potok::Source<Key = i32, Record = Shared>> {
    stream::iter([(1, Ok(1)), (2, Err(foreign)), (3, Ok(3))])
        .keyed(|r| r.0)
        .map(|r| Arc::new(Mutex::new(Some(r.1))))
}

/// A graph needs records that can be cloned, and an error cannot.
type Shared = Arc<Mutex<Option<Result<i32, Error>>>>;

fn open(record: Shared) -> Result<i32, Error> {
    record.lock().unwrap().take().unwrap()
}

/// The same step as a pipeline and in a graph.
fn foreign_in_both_forms(
    handler: fn(Error) -> Result<Option<i32>, BoxError>,
) -> [(Vec<i32>, Option<Error>); 2] {
    [
        read(with(foreign()).try_map(open).on_error(handler)),
        read(with(foreign()).graph(|r| r.try_map(open).on_error(handler))),
    ]
}

#[test]
fn an_error_of_another_pipeline_has_the_key_of_the_record_at_hand() {
    let skip = |error: Error| match error.key() {
        Some("2") => Ok(None),
        _ => Err(error.into()),
    };
    for (results, error) in foreign_in_both_forms(skip) {
        assert_eq!(results, [1, 3]);
        assert!(error.is_none());
    }

    let replace = |error: Error| Ok(Some(error.key().unwrap().parse::<i32>()? * 10));
    for (results, error) in foreign_in_both_forms(replace) {
        assert_eq!(results, [1, 20, 3]);
        assert!(error.is_none());
    }
}

#[test]
fn an_error_of_another_pipeline_is_the_cause_of_the_one_that_ends_the_stream() {
    for (results, error) in foreign_in_both_forms(|error| Err(error.into())) {
        assert_eq!(results, [1]);
        let error = error.unwrap();
        assert_eq!(error.kind(), ErrorKind::StepFailed);
        assert_eq!(error.step().operator, "try_map");
        assert_eq!(error.key(), Some("2"));
        let cause = error.source().unwrap().downcast_ref::<Error>().unwrap();
        assert_eq!(cause.kind(), ErrorKind::BackInTime);
        assert_eq!(cause.step().operator, "keyed");
        assert_eq!(cause.key(), Some("90"));
    }
}

#[test]
fn without_a_handler_an_error_of_another_pipeline_keeps_its_step_and_key() {
    let chain = |foreign| read(with(foreign).try_map(open));
    let graph = |foreign| read(with(foreign).graph(|r| r.try_map(open)));
    for (results, error) in [chain(foreign()), graph(foreign())] {
        assert_eq!(results, [1]);
        let error = error.unwrap();
        assert_eq!(error.kind(), ErrorKind::BackInTime);
        assert_eq!(error.step().operator, "keyed");
        assert_eq!(error.key(), Some("90"));
    }

    // Only a missing key is filled in, also when the handler returns such an error.
    let step = foreign_without_key().step();
    let handler = || {
        let mut other = Some(foreign_without_key());
        move |_: Error| Err(other.take().unwrap().into())
    };
    for (results, error) in [
        chain(foreign_without_key()),
        graph(foreign_without_key()),
        read(with(foreign()).try_map(open).on_error(handler())),
        read(with(foreign()).graph(|r| r.try_map(open).on_error(handler()))),
    ] {
        assert_eq!(results, [1]);
        let error = error.unwrap();
        assert_eq!(error.step(), step);
        assert_eq!(error.key(), Some("2"));
        assert_eq!(refused(&error), 90);
    }
}

#[test]
fn errors_of_other_steps_are_not_handled() {
    let ignore = |_: Error| Ok(None);
    let numbers = || stream::iter([20, 50, 21]).keyed(|celsius| *celsius);
    let fine = |celsius: i32| Ok::<_, TooHot>(celsius);

    let before = numbers().try_map(check).try_map(fine).on_error(ignore);
    let after = numbers().try_map(fine).on_error(ignore).try_map(check);
    for (results, error) in [read(before), read(after)] {
        assert_eq!(results, [20]);
        assert_eq!(refused(&error.unwrap()), 50);
    }

    let before = numbers().graph(|c| c.try_map(check).try_map(fine).on_error(ignore));
    let after = numbers().graph(|c| c.try_map(fine).on_error(ignore).try_map(check));
    let input = numbers()
        .try_map(check)
        .graph(|c| c.try_map(fine).on_error(ignore));
    for (results, error) in [read(before), read(after), read(input)] {
        assert_eq!(results, [20]);
        assert_eq!(refused(&error.unwrap()), 50);
    }
}

#[test]
fn a_skipped_record_leaves_only_its_branch() {
    let source = stream::iter([20, 60, 21, 50]).pipeline();
    let pairs = source.graph(|c| c.try_map(check).on_error(decide).combine_latest(c));
    // The value of the first branch at 60 is the one from the record before.
    assert_eq!(read(pairs).0, [(20, 20), (20, 60), (21, 21), (-50, 50)]);
}

#[test]
fn the_other_items_of_a_record_go_on() {
    let source = || stream::iter([vec![20, 60, 21], vec![65], vec![22]]).pipeline();
    let chain = source().flatten().try_map(check).on_error(decide);
    let graph = source().graph(|c| c.flatten().try_map(check).on_error(decide));
    assert_eq!(read(chain).0, [20, 21, 22]);
    assert_eq!(read(graph).0, [20, 21, 22]);
}

#[test]
fn a_graph_handles_the_error_for_every_use_of_the_result() {
    let source = stream::iter([20, 50, 60]).pipeline();
    let pairs = source.graph(|c| {
        let checked = c.try_map(check);
        let doubled = checked.map(|c| c * 2);
        checked.on_error(decide).combine_latest(doubled)
    });
    assert_eq!(read(pairs).0, [(20, 40), (-50, -100)]);
}

#[test]
#[should_panic(expected = "already has an `on_error`")]
fn a_step_in_a_graph_has_one_handler() {
    let source = stream::iter([20]).pipeline();
    let _ = source.graph(|c| {
        let checked = c.try_map(check);
        let first = checked.on_error(decide);
        first.combine_latest(checked.on_error(decide))
    });
}

#[test]
fn a_stream_that_has_ended_stays_at_its_end() {
    block_on(async {
        let mut checked = stream::iter([70, 20]).pipeline().try_map(check);
        assert!(checked.try_next().await.is_err());
        let mut handled = checked.on_error(decide);
        assert!(handled.next().await.is_none());
    });
}

#[test]
fn a_time_without_records_still_becomes_complete() {
    let door = [Event::Record(1, 60), Event::CompleteTo(5)];
    let door = potok::from_events(stream::iter(door).chain(stream::pending()));
    let door = door.try_map(check).on_error(decide);
    let room = stream::iter([(2, 20), (4, 21)]).keyed(|r| r.0).map(|r| r.1);
    let first: Vec<_> = block_on(door.merge(room).take(2).try_collect()).unwrap();
    assert_eq!(first, [20, 21]);
}

/// The value in place of a failed record has the key of that record. A skipped record leaves nothing.
#[test]
fn the_order_of_time_stays_in_a_merge() {
    let hall = [(1, 20), (3, 55), (5, 60), (7, 22)];
    let yard = [(2, 10), (4, 11), (6, 12)];
    let hall = stream::iter(hall).keyed(|r| r.0).map(|r| r.1);
    let yard = stream::iter(yard).keyed(|r| r.0).map(|r| r.1);
    let hall = hall.try_map(check).on_error(decide);
    assert_eq!(read(hall.merge(yard)).0, [20, 10, -55, 11, 12, 22]);
}

/// The record had already gone through the steps before, so their state has it.
#[test]
fn the_steps_before_have_counted_a_skipped_record() {
    let sums = stream::iter([20, 30, 15])
        .pipeline()
        .accumulate(0, |sum, x| *sum += x)
        .try_map(check)
        .on_error(|error| Ok((refused(&error) > 60).then_some(0)));
    assert_eq!(read(sums).0, [20, 0]);
}

/// Dropping the input is what stops the tasks and closes the connections behind it.
#[test]
fn an_error_that_ends_the_stream_drops_the_input() {
    let input = Arc::new(());
    let held = input.clone();
    let source = stream::iter([20, 70, 21]).map(move |x| (x, held.clone()).0);
    let mut checked = source.pipeline().try_map(check).on_error(decide);
    block_on(async {
        assert_eq!(checked.try_next().await.unwrap(), Some(20));
        assert_eq!(Arc::strong_count(&input), 2);
        assert_eq!(refused(&checked.try_next().await.unwrap_err()), 70);
        assert_eq!(Arc::strong_count(&input), 1);
    });
}

/// The steps for a watcher, with the lines where they were called.
fn steps(pipeline: &Pipeline<impl potok::Source>) -> Vec<(&'static str, u32)> {
    let steps = pipeline.watch().steps().into_iter();
    steps
        .map(|step| (step.step.operator, step.step.location.line()))
        .collect()
}

#[test]
fn a_watcher_sees_the_step_once() {
    let checked = || stream::iter([20]).pipeline().try_map(check);
    let line = line!() - 1;
    let expected = [("pipeline", line), ("try_map", line)];
    assert_eq!(steps(&checked()), expected);
    assert_eq!(steps(&checked().on_error(decide)), expected);

    let source = stream::iter([20]).pipeline();
    let graph = source.graph(|c| c.try_map(check).on_error(decide));
    let expected = [("pipeline", line!() - 2), ("try_map", line!() - 1)];
    assert_eq!(steps(&graph), expected);
}

proptest! {
    #[test]
    fn any_records_give_what_a_loop_gives(records in prop::collection::vec(0..90, 0..20)) {
        let mut expected = Vec::new();
        let mut failed = None;
        for (key, celsius) in records.iter().enumerate() {
            match celsius {
                0..50 => expected.push(*celsius),
                50..60 => expected.push(-celsius),
                60..70 => {}
                _ => {
                    failed = Some(key.to_string());
                    break;
                }
            }
        }
        for (results, error) in both_forms(&records) {
            prop_assert_eq!(&results, &expected);
            let key = error.as_ref().and_then(Error::key);
            prop_assert_eq!(key, failed.as_deref());
        }
    }
}
