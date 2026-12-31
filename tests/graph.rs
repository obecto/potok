//! Branches that split and meet again.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use futures::stream::{self, StreamExt, TryStreamExt};
use potok::prelude::*;
use potok::{Key, Unkeyed};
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

/// The example of section 2 for a part that is needed more than once, with and without a time.
#[test]
fn the_function_of_the_specification() {
    #[derive(Clone)]
    struct Levels {
        indoors: u32,
        outdoors: u32,
    }
    fn highest<K: Key>(level: Handle<'_, K, u32>) -> Handle<'_, K, u32> {
        level.accumulate(0, |top, level| *top = level.max(*top))
    }
    fn both<K: Key>(r: Handle<'_, K, Levels>) -> Handle<'_, K, (u32, u32)> {
        let indoors = highest(r.map(|x| x.indoors));
        let outdoors = highest(r.map(|x| x.outdoors));
        indoors.combine_latest(outdoors)
    }
    let readings = || {
        let levels = [(3, 8), (5, 6), (4, 9)];
        stream::iter(levels.map(|(indoors, outdoors)| Levels { indoors, outdoors }))
    };
    let expected = [(3, 8), (5, 8), (5, 9)];
    assert_eq!(
        collect(readings().pipeline().graph(both)).unwrap(),
        expected
    );
    let mut minute = 0;
    let keyed = readings().keyed(move |_| {
        minute += 1;
        minute
    });
    assert_eq!(collect(keyed.graph(both)).unwrap(), expected);
}

/// A part that several graphs can use.
fn above<K: Key>(value: Handle<'_, K, f64>, limit: f64) -> Handle<'_, K, usize> {
    value.accumulate(0, move |count, x| *count += usize::from(x > limit))
}

#[test]
fn a_part_can_leave_the_key_open_or_name_it() {
    fn of_days(value: Handle<'_, u32, f64>) -> Handle<'_, u32, usize> {
        above(value, 20.0)
    }
    fn without_keys(value: Handle<'_, Unkeyed, f64>) -> Handle<'_, Unkeyed, usize> {
        above(value, 20.0)
    }
    let days = || stream::iter([(1_u32, 19.0), (3, 26.0), (4, 21.0)]);

    let keyed = days().keyed(|r| r.0).map(|r| r.1).graph(of_days);
    let events: Vec<_> = block_on(keyed.into_events().try_collect()).unwrap();
    let expected = [(1, 0), (3, 1), (4, 2)].map(|(day, count)| Event::Record(day, count));
    assert_eq!(events, expected);

    let unkeyed = days().pipeline().map(|r| r.1).graph(without_keys);
    assert_eq!(collect(unkeyed).unwrap(), [0, 1, 2]);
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

    // A step that remembers a record copies it only for a result.
    fn none<K: Key>(r: Handle<'_, K, Counted>) -> Handle<'_, K, i32> {
        r.map(|_| 1).filter(|_| false)
    }
    collect(source().graph(|r| r.map(|r| r).combine_latest(none(r)))).unwrap();
    assert_eq!(clones.swap(0, Ordering::SeqCst), 1, "the second use");
    collect(source().graph(|r| none(r).with_latest_from(r.map(|r| r)))).unwrap();
    assert_eq!(clones.swap(0, Ordering::SeqCst), 1, "the second use");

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

/// The items without a value go through `skip_while` too, and the other branch still has them.
#[test]
fn selected_items_of_a_flatten_meet_the_others_again() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let records = stream::iter([vec![1, 2, 3], vec![4, 6], vec![], vec![5, 9, 1]]);
    let pairs = records.pipeline().graph(|r| {
        let item = r.flatten();
        let tens = item.filter_map(|x| (x % 3 != 0).then_some(x * 10));
        let since_40 = tens.skip_while(move |x| {
            seen.lock().unwrap().push(*x);
            *x < 40
        });
        since_40.combine_latest(item)
    });
    let expected = [(40, 4), (40, 6), (50, 5), (50, 9), (10, 1)];
    assert_eq!(collect(pairs).unwrap(), expected);
    assert_eq!(*calls.lock().unwrap(), [10, 20, 40]);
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
fn only_the_main_branch_of_with_latest_from_leads_to_a_result() {
    let numbers = || stream::iter([1, 2, 3, 4]).pipeline();
    let pairs = numbers().graph(|n| n.filter(|x| x % 2 == 0).with_latest_from(n));
    assert_eq!(collect(pairs).unwrap(), [(2, 2), (4, 4)]);
    // The first record comes before the first value of the other branch.
    let pairs = numbers().graph(|n| n.with_latest_from(n.filter(|x| x % 2 == 0)));
    assert_eq!(collect(pairs).unwrap(), [(2, 2), (3, 2), (4, 4)]);
}

#[test]
#[should_panic(expected = "`with_latest_from` joins branches that went through different")]
fn a_main_branch_with_a_different_number_of_records_cannot_meet() {
    let source = stream::iter([vec![1, 2]]).pipeline();
    let _ = source.graph(|r| r.flatten().with_latest_from(r.map(|x| x.len())));
}

/// Writes down what happens in which order: every answer of an iterator and every item that
/// reaches the next step.
fn log_of_flatten(
    records: &[Vec<Option<i32>>],
    in_graph: bool,
) -> Vec<(&'static str, Option<i32>)> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let answers = log.clone();
    let records = stream::iter(records.to_vec()).map(move |answer| {
        let mut answer = answer.into_iter();
        let log = answers.clone();
        // It can go on after it said that it has ended. After its last answer it has.
        std::iter::from_fn(move || {
            let item = answer.next().flatten();
            log.lock().unwrap().push(("asked", item));
            item
        })
    });
    let seen = log.clone();
    let step = move |x: i32| {
        seen.lock().unwrap().push(("next step", Some(x)));
        x
    };
    let items = if in_graph {
        // The records of a graph must be `Clone`, and these iterators are not.
        let records = records
            .pipeline()
            .map(|items| Arc::new(Mutex::new(Some(items))));
        collect(records.graph(|r| {
            r.map(|items| items.lock().unwrap().take().unwrap())
                .flatten()
                .map(step)
        }))
    } else {
        collect(records.pipeline().flatten().map(step))
    };
    let mut log = std::mem::take(&mut *log.lock().unwrap());
    log.extend(items.unwrap().into_iter().map(|x| ("result", Some(x))));
    log
}

/// Asking such an iterator again after its end gives another item.
#[test]
fn flatten_in_a_graph_stops_at_the_first_end() {
    assert_eq!(
        log_of_flatten(&[vec![None, Some(42)]], true),
        [("asked", None)]
    );
}

/// The iterator looks at a counter that a later step moves.
#[test]
fn flatten_in_a_graph_asks_for_an_item_after_the_one_before_is_done() {
    let done = Arc::new(AtomicUsize::new(0));
    let (limit, counter) = (done.clone(), done);
    let items = move || {
        let limit = limit.clone();
        (0..2).take_while(move |x| *x == limit.load(Ordering::SeqCst))
    };
    let numbers = stream::iter([()]).pipeline().graph(|r| {
        r.map(move |()| items()).flatten().map(move |x| {
            counter.fetch_add(1, Ordering::SeqCst);
            x
        })
    });
    assert_eq!(collect(numbers).unwrap(), [0, 1]);
}

#[test]
#[should_panic(expected = "`combine_latest` joins branches that went through different")]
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
    /// A sum for each remainder.
    Groups(usize, i64),
    Chunk(usize, usize),
    Last(usize, usize),
    Skip(usize, usize),
    /// Leaves out what is among the last different ones.
    New(usize, usize),
    /// Counts how often the value changes.
    Changes(usize),
    Join(usize, usize),
    Follow(usize, usize),
}

fn node() -> impl Strategy<Value = Node> {
    prop_oneof![
        (any::<usize>(), -9_i64..9).prop_map(|(at, by)| Node::Add(at, by)),
        (any::<usize>(), 1_i64..4).prop_map(|(at, by)| Node::Keep(at, by)),
        any::<usize>().prop_map(Node::Sum),
        (any::<usize>(), 1_i64..4).prop_map(|(at, by)| Node::Groups(at, by)),
        (any::<usize>(), 1_usize..5).prop_map(|(at, size)| Node::Chunk(at, size)),
        (any::<usize>(), 1_usize..5).prop_map(|(at, size)| Node::Last(at, size)),
        (any::<usize>(), 0_usize..5).prop_map(|(at, count)| Node::Skip(at, count)),
        (any::<usize>(), 1_usize..4).prop_map(|(at, count)| Node::New(at, count)),
        any::<usize>().prop_map(Node::Changes),
        (any::<usize>(), any::<usize>()).prop_map(|(a, b)| Node::Join(a, b)),
        (any::<usize>(), any::<usize>()).prop_map(|(a, b)| Node::Follow(a, b)),
    ]
}

/// Each value carries the position of the newest record it depends on.
type Value = (i64, usize);

/// Depends on the order and the number of the values.
fn mix(values: &[Value]) -> Value {
    let mixed = values.iter().fold(1, |all, (x, _)| (all * 7 + x) % 1000);
    (mixed, values[values.len() - 1].1)
}

fn build<'g, K: Key>(input: Handle<'g, K, Value>, nodes: &[Node]) -> Handle<'g, K, Value> {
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
            Node::Groups(from, by) => {
                let by = *by;
                at(from)
                    .group_by(move |(x, _)| x % by, 5)
                    .accumulate((0_i64, 0), |sum, (x, record)| {
                        *sum = (sum.0.wrapping_add(x) % 1000, record);
                    })
                    .map(|(group, (sum, record))| ((sum * 7 + group) % 1000, record))
            }
            Node::Chunk(from, size) => at(from).chunks(*size).map(|chunk| mix(&chunk)),
            Node::Last(from, size) => at(from).sliding(*size).map(|last| mix(&last)),
            Node::Skip(from, count) => at(from).skip(*count),
            // Without the position, because no two values would be equal with it.
            Node::New(from, count) => {
                let values = at(from).map(|(x, _)| x % 4).unique(*count);
                values
                    .combine_latest(at(from))
                    .map(|(x, (_, record))| (x, record))
            }
            Node::Changes(from) => {
                let values = at(from).map(|(x, _)| x % 4).changes();
                let count = values.accumulate(0, |count, _| *count += 1);
                count
                    .combine_latest(at(from))
                    .map(|(count, (_, record))| (count, record))
            }
            Node::Join(a, b) => at(a)
                .combine_latest(at(b))
                .map(|((a, i), (b, j))| ((a * 7 + b) % 1000, i.max(j))),
            Node::Follow(a, b) => at(a)
                .with_latest_from(at(b))
                .map(|((a, i), (b, j))| ((a * 7 + b) % 1000, i.max(j))),
        };
        handles.push(next);
    }
    handles[handles.len() - 1]
}

/// The same graph written as a plain loop over full tables of "new" and "latest" values. After the
/// last record it goes round once more, for the unfinished chunks. Each result has the position of the
/// record that brought it, and those of the last round have the position of the last record.
fn expected(input: &[i64], nodes: &[Node]) -> Vec<(usize, Value)> {
    let mut latest: Vec<Option<Value>> = vec![None; nodes.len() + 1];
    let mut sums = vec![0_i64; nodes.len() + 1];
    let mut lists: Vec<Vec<Value>> = vec![vec![]; nodes.len() + 1];
    let mut out = Vec::new();
    for record in 0..=input.len() {
        let mut new: Vec<Option<Value>> = vec![input.get(record).map(|x| (*x, record))];
        latest[0] = new[0].or(latest[0]);
        for (index, node) in nodes.iter().enumerate() {
            let count = index + 1;
            let value = match node {
                Node::Add(from, by) => new[from % count].map(|(x, r)| (x + by, r)),
                Node::Keep(from, by) => new[from % count].filter(|(x, _)| x % by == 0),
                Node::Sum(from) => new[from % count].map(|(x, r)| {
                    sums[count] = sums[count].wrapping_add(x) % 1000;
                    (sums[count], r)
                }),
                Node::Groups(from, by) => new[from % count].map(|(x, r)| {
                    // All values that the step has had so far.
                    lists[count].push((x, r));
                    let group = lists[count].iter().filter(|(y, _)| y % by == x % by);
                    let sum = group.fold(0_i64, |sum, (y, _)| sum.wrapping_add(*y) % 1000);
                    ((sum * 7 + x % by) % 1000, r)
                }),
                Node::Chunk(from, size) => {
                    let list = &mut lists[count];
                    list.extend(new[from % count]);
                    let due = list.len() == *size || record == input.len();
                    let chunk = if due { std::mem::take(list) } else { vec![] };
                    (!chunk.is_empty()).then(|| mix(&chunk))
                }
                Node::Last(from, size) => new[from % count].and_then(|value| {
                    lists[count].push(value);
                    let first = lists[count].len().checked_sub(*size)?;
                    Some(mix(&lists[count][first..]))
                }),
                Node::Skip(from, first) => new[from % count].filter(|_| {
                    sums[count] += 1;
                    sums[count] > *first as i64
                }),
                Node::New(from, size) => new[from % count].map(|(x, r)| {
                    // All values that the step has had so far, and the latest one it let through.
                    let mut last: Vec<i64> = Vec::new();
                    for (y, _) in lists[count].iter().rev() {
                        if !last.contains(y) && last.len() < *size {
                            last.push(*y);
                        }
                    }
                    lists[count].push((x % 4, r));
                    if !last.contains(&(x % 4)) {
                        sums[count] = x % 4;
                    }
                    (sums[count], r)
                }),
                Node::Changes(from) => new[from % count].map(|(x, r)| {
                    lists[count].push((x, r));
                    let mut values: Vec<_> = lists[count].iter().map(|(x, _)| x % 4).collect();
                    values.dedup();
                    (values.len() as i64, r)
                }),
                Node::Join(a, b) | Node::Follow(a, b) => {
                    let (a, b) = (a % count, b % count);
                    let either = matches!(node, Node::Join(..));
                    let due = new[a].is_some() || either && new[b].is_some();
                    match (latest[a], latest[b]) {
                        (Some((x, i)), Some((y, j))) if due => Some(((x * 7 + y) % 1000, i.max(j))),
                        _ => None,
                    }
                }
            };
            new.push(value);
            latest[count] = value.or(latest[count]);
        }
        let position = record.min(input.len().saturating_sub(1));
        out.extend(new[nodes.len()].map(|value| (position, value)));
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
        let expected = expected(&input, &nodes);
        let result = stream::iter(records.clone()).pipeline().graph(|n| build(n, &nodes));
        let values: Vec<Value> = expected.iter().map(|(_, value)| *value).collect();
        prop_assert_eq!(collect(result).unwrap(), values);
        let result = stream::iter(records).keyed(|x| x.1).graph(|n| build(n, &nodes));
        let with_keys: Vec<_> = expected.into_iter().map(|(k, x)| Event::Record(k, x)).collect();
        prop_assert_eq!(collect(result.into_events()).unwrap(), with_keys);
    }

    /// Not only the same items, but in the same order with the calls of the iterators.
    #[test]
    fn flatten_does_the_same_in_a_graph(
        records in vec(vec(any::<Option<i32>>(), 0..6), 0..6),
    ) {
        prop_assert_eq!(log_of_flatten(&records, true), log_of_flatten(&records, false));
    }

    /// Branches after one or two `flatten` steps see each item as a record of its own.
    #[test]
    fn flatten_in_a_graph_equals_flatten_before_it(
        input in vec(vec(vec(-9_i64..9, 0..5), 0..5), 0..8),
    ) {
        fn branches<K: Key>(x: Handle<'_, K, i64>) -> Handle<'_, K, (i64, i64)> {
            x.filter(|x| x % 2 == 0).combine_latest(x.accumulate(0, |n, _| *n += 1))
        }
        let inside = stream::iter(input.clone())
            .pipeline()
            .graph(|r| branches(r.flatten().flatten()));
        let before = stream::iter(input).pipeline().flatten().flatten().graph(branches);
        prop_assert_eq!(collect(inside).unwrap(), collect(before).unwrap());
    }
}
