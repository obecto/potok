//! Branches that split and meet again.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use proptest::collection::vec;
use proptest::prelude::*;

fn collect<T>(
    pipeline: impl futures::Stream<Item = Result<T, potok::Error>>,
) -> Result<Vec<T>, potok::Error> {
    block_on(pipeline.try_collect())
}

/// Neither `Copy` nor cheap to clone.
#[derive(Clone, Debug, PartialEq)]
struct Reading {
    room: String,
    min: f64,
    max: f64,
}

fn reading(room: &str, min: f64, max: f64) -> Reading {
    Reading {
        room: room.to_owned(),
        min,
        max,
    }
}

/// The second example of section 2 of the specification.
#[test]
fn the_graph_of_the_specification() {
    let readings = stream::iter([reading("hall", 18.0, 21.0), reading("yard", 5.0, 15.0)]);
    let readings = readings.pipeline();

    let range = readings.graph(|r| {
        let low = r.map(|x| x.min);
        let high = r.map(|x| x.max);
        low.combine_latest(high).map(|(low, high)| high - low)
    });

    assert_eq!(collect(range).unwrap(), [3.0, 10.0]);
}

/// A part that several graphs can use.
fn above(value: Handle<'_, f64>, limit: f64) -> Handle<'_, usize> {
    value.accumulate(0, move |count, x| *count += usize::from(x > limit))
}

#[test]
fn a_graph_with_parts_state_and_captured_values() {
    let limits = (20.0, 10.0);
    let names = ["hall".to_owned(), "yard".to_owned()];
    let readings = [reading("hall", 18.0, 21.0), reading("yard", 12.0, 15.0)];
    let summary = stream::iter(readings).pipeline().graph(|r| {
        let room = r.map(|x| x.room).filter(move |room| names.contains(room));
        let hot = above(r.map(|x| x.max), limits.0);
        let mild = above(r.map(|x| x.min), limits.1);
        room.combine_latest(hot.combine_latest(mild))
    });
    let expected = [("hall".to_owned(), (1, 1)), ("yard".to_owned(), (1, 2))];
    assert_eq!(collect(summary).unwrap(), expected);
}

#[test]
fn the_graph_can_move_to_another_thread() {
    let numbers = stream::iter([1, 2])
        .pipeline()
        .graph(|n| n.map(|x| x + 1).combine_latest(n));
    let handle = std::thread::spawn(move || collect(numbers).unwrap());
    assert_eq!(handle.join().unwrap(), [(2, 1), (3, 2)]);
}

struct Counted(Arc<AtomicUsize>);

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::SeqCst);
        Self(self.0.clone())
    }
}

#[test]
fn only_a_second_use_clones() {
    let clones = Arc::new(AtomicUsize::new(0));
    let source = || stream::iter([Counted(clones.clone())]).pipeline();

    collect(source().graph(|r| r.filter(|_| true).map(|x| x).map(|_| ()))).unwrap();
    assert_eq!(clones.load(Ordering::SeqCst), 0, "a line moves its records");

    collect(source().graph(|r| r.map(|_| 1).combine_latest(r.map(|_| 2)))).unwrap();
    assert_eq!(
        clones.load(Ordering::SeqCst),
        1,
        "the second use needs one clone"
    );
}

#[test]
fn a_type_that_cannot_be_cloned_goes_in_an_arc() {
    struct Image(Vec<u8>);
    let sizes = stream::iter([Image(vec![1, 9])])
        .pipeline()
        .map(Arc::new)
        .graph(|image| {
            let size = image.map(|i| i.0.len());
            let brightest = image.map(|i| i.0.iter().copied().max());
            size.combine_latest(brightest)
        });
    assert_eq!(collect(sizes).unwrap(), [(2, Some(9))]);
}

#[test]
fn a_failing_step_in_a_branch_ends_the_stream() {
    let parsed = stream::iter([(1, "20"), (2, "21"), (3, "x"), (4, "22")])
        .keyed(|r| r.0)
        .graph(|r| {
            let value = r.try_map(|(_, text)| text.parse::<i32>());
            value.combine_latest(r.map(|(time, _)| time))
        });
    let results: Vec<_> = block_on(parsed.collect());
    let (error, before) = results.split_last().unwrap();
    let before: Vec<_> = before.iter().map(|r| *r.as_ref().unwrap()).collect();
    assert_eq!(before, [(20, 1), (21, 2)]);
    let error = error.as_ref().unwrap_err();
    assert_eq!((error.step().operator, error.key()), ("try_map", Some("3")));
    assert_eq!(error.step().location.file(), file!());
}

#[test]
fn earlier_items_of_the_same_record_arrive_before_an_error() {
    let results = stream::iter([vec!["1", "2", "x", "4"]])
        .pipeline()
        .graph(|r| r.flatten().try_map(|text| text.parse::<i32>()));
    let results: Vec<_> = block_on(results.collect());
    assert_eq!(results.len(), 3);
    assert_eq!(results.iter().flatten().collect::<Vec<_>>(), [&1, &2]);
    assert!(results[2].is_err());
}

#[test]
fn a_branch_that_leaves_a_record_out_keeps_its_earlier_value() {
    let pairs = stream::iter([1, 2, 3]).pipeline().graph(|n| {
        let odd = n.filter(|x| x % 2 == 1);
        odd.combine_latest(n)
    });
    assert_eq!(collect(pairs).unwrap(), [(1, 1), (1, 2), (3, 3)]);
}

#[test]
fn only_the_chosen_branch_leads_to_a_result() {
    let numbers = || stream::iter([1, 2, 3]).pipeline();
    let odd = |emit_on| {
        collect(numbers().graph(|n| n.filter(|x| x % 2 == 1).combine_latest_on(n, emit_on)))
            .unwrap()
    };
    assert_eq!(odd(EmitOn::Left), [(1, 1), (3, 3)]);
    assert_eq!(odd(EmitOn::Right), [(1, 1), (1, 2), (3, 3)]);
}

#[test]
#[should_panic(expected = "went through different `flatten` steps")]
fn branches_with_a_different_number_of_records_cannot_meet() {
    let source = stream::iter([vec![1, 2]]).pipeline();
    let _ = source.graph(|r| r.flatten().combine_latest(r.map(|x| x.len())));
}

/// A step of a random graph. The numbers choose earlier handles, so every shape can come up.
#[derive(Clone, Debug)]
enum Node {
    Add(usize, i64),
    Keep(usize, i64),
    Sum(usize),
    Join(usize, usize),
}

fn node() -> impl Strategy<Value = Node> {
    prop_oneof![
        (any::<usize>(), -9_i64..9).prop_map(|(at, by)| Node::Add(at, by)),
        (any::<usize>(), 1_i64..4).prop_map(|(at, by)| Node::Keep(at, by)),
        any::<usize>().prop_map(Node::Sum),
        (any::<usize>(), any::<usize>()).prop_map(|(a, b)| Node::Join(a, b)),
    ]
}

/// Each value carries the position of the newest record it depends on.
type Value = (i64, usize);

fn build<'g>(input: Handle<'g, Value>, nodes: &[Node]) -> Handle<'g, Value> {
    let mut handles = vec![input];
    for node in nodes {
        let at = |index: &usize| handles[index % handles.len()];
        let next = match node {
            Node::Add(from, by) => {
                let by = *by;
                at(from).map(move |(x, record)| (x + by, record))
            }
            Node::Keep(from, by) => {
                let by = *by;
                at(from).filter(move |(x, _)| x % by == 0)
            }
            Node::Sum(from) => at(from).accumulate((0_i64, 0), |sum, (x, record)| {
                *sum = (sum.0.wrapping_add(x) % 1000, record);
            }),
            Node::Join(a, b) => at(a)
                .combine_latest(at(b))
                .map(|((a, i), (b, j))| ((a * 7 + b) % 1000, i.max(j))),
        };
        handles.push(next);
    }
    handles[handles.len() - 1]
}

/// The same graph written as a plain loop over full tables of "new" and "latest" values.
fn expected(input: &[i64], nodes: &[Node]) -> Vec<Value> {
    let mut latest: Vec<Option<Value>> = vec![None; nodes.len() + 1];
    let mut sums = vec![0_i64; nodes.len() + 1];
    let mut out = Vec::new();
    for (record, x) in input.iter().enumerate() {
        let mut new: Vec<Option<Value>> = vec![Some((*x, record))];
        latest[0] = new[0];
        for (index, node) in nodes.iter().enumerate() {
            let count = index + 1;
            let value = match node {
                Node::Add(from, by) => new[from % count].map(|(x, r)| (x + by, r)),
                Node::Keep(from, by) => new[from % count].filter(|(x, _)| x % by == 0),
                Node::Sum(from) => new[from % count].map(|(x, r)| {
                    sums[count] = sums[count].wrapping_add(x) % 1000;
                    (sums[count], r)
                }),
                Node::Join(a, b) => {
                    let (a, b) = (a % count, b % count);
                    match (latest[a], latest[b]) {
                        (Some((x, i)), Some((y, j))) if new[a].is_some() || new[b].is_some() => {
                            Some(((x * 7 + y) % 1000, i.max(j)))
                        }
                        _ => None,
                    }
                }
            };
            new.push(value);
            latest[count] = value.or(latest[count]);
        }
        out.extend(new[nodes.len()]);
    }
    out
}

proptest! {
    #[test]
    fn random_graphs_never_mix_values(
        input in vec(-20_i64..20, 0..12),
        nodes in vec(node(), 1..10),
    ) {
        let records: Vec<Value> = input.iter().copied().zip(0..).collect();
        let result = stream::iter(records).pipeline().graph(|n| build(n, &nodes));
        prop_assert_eq!(collect(result).unwrap(), expected(&input, &nodes));
    }

    /// Branches after one or two `flatten` steps see each item as a record of its own.
    #[test]
    fn flatten_in_a_graph_equals_flatten_before_it(
        input in vec(vec(vec(-9_i64..9, 0..5), 0..5), 0..8),
    ) {
        fn branches(x: Handle<'_, i64>) -> Handle<'_, (i64, i64)> {
            x.filter(|x| x % 2 == 0).combine_latest(x.accumulate(0, |n, _| *n += 1))
        }
        let inside = stream::iter(input.clone())
            .pipeline()
            .graph(|r| branches(r.flatten().flatten()));
        let before = stream::iter(input).pipeline().flatten().flatten().graph(branches);
        prop_assert_eq!(collect(inside).unwrap(), collect(before).unwrap());
    }
}
