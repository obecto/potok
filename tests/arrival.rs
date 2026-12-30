//! `union`, `combine_latest` and `with_latest_from`, which respond to the order of arrival.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Error, EventResult};
use proptest::prelude::*;
use support::{TestRuntime, delayed, within_limit};

#[test]
fn union_follows_the_arrival() {
    let rt = TestRuntime::new(0);
    let left = delayed(&rt, [(10, 'a'), (20, 'b')]).pipeline();
    let right = delayed(&rt, [(20, 'x'), (5, 'y'), (100, 'z')]).pipeline();
    let all: Vec<_> = rt.run(left.union(right).try_collect()).unwrap();
    assert_eq!(all, ['a', 'x', 'y', 'b', 'z']);
}

#[test]
fn a_busy_input_does_not_block_the_other_one() {
    within_limit(|| {
        let busy = || stream::repeat('b').pipeline();
        let other = || stream::iter(['x']).pipeline();
        let rt = TestRuntime::new(0);
        let first: Vec<_> = rt.run(busy().union(other()).take(4).try_collect()).unwrap();
        assert!(first.contains(&'x'), "{first:?}");
        let first: Vec<_> = rt
            .run(busy().combine_latest(other()).take(1).try_collect())
            .unwrap();
        assert_eq!(first, [('b', 'x')]);
    });
}

#[test]
fn combine_latest_pairs_each_new_value_with_the_latest_of_the_other() {
    let rt = TestRuntime::new(0);
    let left = delayed(&rt, [(10, 1), (20, 2), (20, 3)]).pipeline();
    let right = delayed(&rt, [(15, 'x'), (20, 'y'), (30, 'z')]).pipeline();
    let pairs: Vec<_> = rt.run(left.combine_latest(right).try_collect()).unwrap();
    assert_eq!(pairs, [(1, 'x'), (2, 'x'), (2, 'y'), (3, 'y'), (3, 'z')]);
}

#[test]
fn with_latest_from_gives_a_result_for_each_record_of_the_main_input() {
    /// The main records do not have to be `Clone`.
    #[derive(Debug, PartialEq)]
    struct Main(i32);

    let rt = TestRuntime::new(0);
    let main = delayed(
        &rt,
        [(10, Main(1)), (20, Main(2)), (20, Main(3)), (1, Main(4))],
    );
    let other = delayed(&rt, [(15, 'x'), (20, 'y'), (30, 'z')]).pipeline();
    let pairs = main.pipeline().with_latest_from(other);
    let pairs: Vec<_> = rt.run(pairs.try_collect()).unwrap();
    // The first record comes before the first value, and the last value after the last record.
    let expected = [(Main(2), 'x'), (Main(3), 'y'), (Main(4), 'y')];
    assert_eq!(pairs, expected);
}

/// The example of section 4 of the specification.
#[test]
fn both_forms_together_cover_every_choice() {
    let rt = TestRuntime::new(0);
    let a = delayed(&rt, [(10, 'a'), (30, 'A')]).pipeline();
    let b = delayed(&rt, [(20, 'b'), (30, 'B')]).pipeline();
    let c = delayed(&rt, [(5, 1), (10, 2), (10, 3), (10, 4), (10, 5)]).pipeline();
    let all = a.combine_latest(b).with_latest_from(c);
    let all: Vec<_> = rt.run(all.try_collect()).unwrap();
    assert_eq!(all, [(('a', 'b'), 2), (('A', 'b'), 4), (('A', 'B'), 5)]);
}

#[test]
fn with_latest_from_keeps_the_keys_and_signals_of_the_main_input() {
    use Event::{CompleteTo, Record};
    let rt = TestRuntime::new(0);
    let main = || potok::from_events(stream::iter([CompleteTo(1), Record(2, 7), CompleteTo(2)]));
    let read = |events| rt.run(TryStreamExt::try_collect::<Vec<_>>(events)).unwrap();

    let other = stream::iter([9]).pipeline();
    let events = main().with_latest_from(other).into_events();
    let expected = [CompleteTo(1), Record(2, (7, 9)), CompleteTo(2)];
    assert_eq!(read(events), expected);

    // The signals do not wait for the first value of the other input, and its own go no further.
    let other = [(10, CompleteTo('x')), (10, Record('y', 9))];
    let other = potok::from_events(delayed(&rt, other));
    let events = main().with_latest_from(other).into_events();
    assert_eq!(
        rt.run(events.try_collect::<Vec<_>>()).unwrap(),
        [CompleteTo(1), CompleteTo(2)]
    );
}

struct Counted(Arc<AtomicUsize>);

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::SeqCst);
        Self(self.0.clone())
    }
}

/// Reads a pipeline and returns how many copies it made of the records of this source.
fn copies<S: futures::Stream<Item = EventResult<potok::Unkeyed, T>> + Unpin, T>(
    build: impl FnOnce(futures::stream::BoxStream<'static, Counted>) -> Pipeline<S>,
) -> usize {
    let copies = Arc::new(AtomicUsize::new(0));
    let one = Counted(copies.clone());
    let source = stream::iter([one]).boxed();
    TestRuntime::new(0).run(build(source).sink(drop)).unwrap();
    copies.load(Ordering::SeqCst)
}

#[test]
fn only_a_result_makes_a_copy() {
    let none = || stream::iter([1]).pipeline().filter(|_| false);
    let two = || stream::iter([1, 2]).pipeline();
    assert_eq!(copies(|one| one.pipeline().combine_latest(none())), 0);
    assert_eq!(copies(|one| none().combine_latest(one.pipeline())), 0);
    assert_eq!(copies(|one| none().with_latest_from(one.pipeline())), 0);
    assert_eq!(copies(|one| one.pipeline().combine_latest(two())), 2);
    assert_eq!(copies(|one| two().with_latest_from(one.pipeline())), 2);
    // The record of the main input is not needed again.
    assert_eq!(copies(|one| one.pipeline().with_latest_from(two())), 0);
}

/// An endless input must not keep a stream open that cannot give another result.
#[test]
fn a_combination_ends_when_no_result_is_possible() {
    within_limit(|| {
        let rt = TestRuntime::new(0);
        let quiet = || stream::iter([7]).chain(stream::pending()).pipeline();
        let finite = || stream::iter([1, 2]).pipeline();
        let empty = || stream::empty::<i32>().pipeline();

        let pairs = finite().with_latest_from(quiet());
        assert!(rt.try_run(pairs.try_collect::<Vec<_>>()).is_some());
        let pairs = quiet().with_latest_from(empty());
        assert!(rt.try_run(pairs.try_collect::<Vec<_>>()).is_some());
        // An input that always has something ready must not hide the end of the other one.
        let endless = || stream::repeat(7).pipeline();
        let pairs = finite().with_latest_from(endless());
        assert!(rt.try_run(pairs.try_collect::<Vec<_>>()).is_some());
        let pairs = endless().combine_latest(empty());
        assert!(rt.try_run(pairs.try_collect::<Vec<_>>()).is_some());
        let pairs = empty().combine_latest(quiet());
        assert_eq!(
            rt.try_run(pairs.try_collect::<Vec<_>>()).unwrap().unwrap(),
            []
        );
        let pairs = finite().combine_latest(quiet());
        assert!(
            rt.try_run(pairs.try_collect::<Vec<_>>()).is_none(),
            "the quiet input may go on"
        );
    });
}

#[test]
fn an_error_of_either_input_ends_both() {
    let rt = TestRuntime::new(0);
    let failing = || {
        let items = delayed(&rt, [(10, Ok(1)), (10, Err("connection lost"))]);
        items.pipeline().try_map(|item| item).named("door")
    };
    let quiet = || delayed(&rt, [(5, 7)]).chain(stream::pending()).pipeline();

    let results: Vec<_> = rt.run(quiet().union(failing()).collect());
    assert_eq!(results.iter().flatten().collect::<Vec<_>>(), [&7, &1]);
    assert_eq!(results[2].as_ref().unwrap_err().input(), Some("door"));

    let results: Vec<_> = rt.run(quiet().combine_latest(failing()).collect());
    assert_eq!(results.iter().flatten().collect::<Vec<_>>(), [&(7, 1)]);
    assert_eq!(results[1].as_ref().unwrap_err().input(), Some("door"));

    let read = |results: Vec<Result<(i32, i32), Error>>| {
        let (last, before) = results.split_last().unwrap();
        assert_eq!(last.as_ref().unwrap_err().input(), Some("door"));
        before
            .iter()
            .map(|x| *x.as_ref().unwrap())
            .collect::<Vec<_>>()
    };
    let pairs = quiet().with_latest_from(failing());
    assert_eq!(read(rt.run(pairs.collect())), []);
    let pairs = failing().with_latest_from(quiet());
    assert_eq!(read(rt.run(pairs.collect())), [(1, 7)]);
}

proptest! {
    #[test]
    fn union_loses_nothing_and_keeps_the_order_of_each_input(
        left in prop::collection::vec(0_u64..10, 0..30),
        right in prop::collection::vec(0_u64..10, 0..30),
        seed: u64,
    ) {
        let rt = TestRuntime::new(seed);
        let number = |delays: &[u64], name: char| {
            delays.iter().enumerate().map(|(i, d)| (*d, (name, i))).collect::<Vec<_>>()
        };
        let (left, right) = (number(&left, 'l'), number(&right, 'r'));
        let union = delayed(&rt, left.clone()).pipeline().union(delayed(&rt, right.clone()).pipeline());
        let all: Vec<_> = rt.run(union.try_collect()).unwrap();
        for (input, name) in [(left, 'l'), (right, 'r')] {
            let seen: Vec<_> = all.iter().filter(|(n, _)| *n == name).copied().collect();
            let sent: Vec<_> = input.into_iter().map(|(_, record)| record).collect();
            prop_assert_eq!(seen, sent);
        }
    }
}
