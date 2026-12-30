//! `union` and `combine_latest`, which respond to the order of arrival.

mod support;

use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use proptest::prelude::*;
use support::{TestRuntime, delayed};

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
    let busy = || stream::repeat('b').pipeline();
    let other = || stream::iter(['x']).pipeline();
    let rt = TestRuntime::new(0);
    let first: Vec<_> = rt.run(busy().union(other()).take(4).try_collect()).unwrap();
    assert!(first.contains(&'x'), "{first:?}");
    let first: Vec<_> = rt
        .run(busy().combine_latest(other()).take(1).try_collect())
        .unwrap();
    assert_eq!(first, [('b', 'x')]);
}

#[test]
fn combine_latest_pairs_each_new_value_with_the_latest_of_the_other() {
    let rt = TestRuntime::new(0);
    let read = |emit_on| {
        let left = delayed(&rt, [(10, 1), (20, 2), (20, 3)]).pipeline();
        let right = delayed(&rt, [(15, 'x'), (20, 'y'), (30, 'z')]).pipeline();
        let pairs = left.combine_latest_on(right, emit_on);
        rt.run(pairs.try_collect::<Vec<_>>()).unwrap()
    };
    assert_eq!(
        read(EmitOn::Any),
        [(1, 'x'), (2, 'x'), (2, 'y'), (3, 'y'), (3, 'z')]
    );
    assert_eq!(read(EmitOn::Left), [(2, 'x'), (3, 'y')]);
    assert_eq!(read(EmitOn::Right), [(1, 'x'), (2, 'y'), (3, 'z')]);
}

/// An endless input must not keep a stream open that cannot give another result.
#[test]
fn combine_latest_ends_when_no_result_is_possible() {
    let rt = TestRuntime::new(0);
    let quiet = || stream::iter([7]).chain(stream::pending()).pipeline();
    let finite = || stream::iter([1, 2]).pipeline();
    let empty = || stream::empty::<i32>().pipeline();

    let pairs = finite().combine_latest_on(quiet(), EmitOn::Left);
    assert!(rt.try_run(pairs.try_collect::<Vec<_>>()).is_some());
    // An input that always has something ready must not hide the end of the other one.
    let endless = stream::repeat(7).pipeline();
    let pairs = finite().combine_latest_on(endless, EmitOn::Left);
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
