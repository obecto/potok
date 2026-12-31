//! Windows in a graph, compared with the same steps in a pipeline.

mod support;

use std::time::{Duration, SystemTime};

use futures::{StreamExt, TryStreamExt, stream};
use potok::prelude::*;
use potok::{Source, Time, Window};
use proptest::prelude::*;
use support::items::{Item, Record, delays, input, read, read_with_keys, start};
use support::{TestRuntime, within_limit};

#[derive(Clone, Copy, Debug)]
enum Shape {
    Windows {
        length: u8,
        step: u8,
        with_empty: bool,
    },
    Sessions {
        gap: u8,
    },
}

fn shape() -> impl Strategy<Value = Shape> {
    let windows = (1_u8..10, 1_u8..10, any::<bool>());
    prop_oneof![
        3 => windows.prop_map(|(a, b, with_empty)| Shape::Windows {
            length: a.max(b),
            step: a.min(b),
            with_empty,
        }),
        1 => (1_u8..6).prop_map(|gap| Shape::Sessions { gap }),
    ]
}

/// The same steps for a pipeline, where each result is `boxed`, and for a handle.
macro_rules! windows {
    ($input:expr, $shape:expr $(, $boxed:ident)?) => {
        match $shape {
            Shape::Windows { length, step, with_empty } => {
                let windows = $input.window(length).every(step);
                let windows = if with_empty { windows.with_empty() } else { windows };
                windows.records(100)$(.$boxed())?
            }
            Shape::Sessions { gap } => $input.session(gap).records(100)$(.$boxed())?,
        }
    };
}

fn without_signals<T>(items: Vec<Item<T>>) -> Vec<Item<T>> {
    let is_signal = |item: &Item<T>| matches!(item, Item::Complete(_));
    items.into_iter().filter(|item| !is_signal(item)).collect()
}

/// The same records. If the input fails, a graph may have given more of them before that: it knows the
/// time of a record at once, and a pipeline only when the steps in between let it through.
fn assert_same<T: std::fmt::Debug + PartialEq>(
    inside: Vec<Item<T>>,
    outside: Vec<Item<T>>,
    steps: &str,
) {
    let mut inside = without_signals(inside);
    let mut outside = without_signals(outside);
    if let Some(Item::Failed(..)) = outside.last() {
        assert_eq!(inside.pop(), outside.pop(), "{steps}");
        inside.truncate(outside.len());
    }
    assert_eq!(inside, outside, "{steps}");
}

fn count<T>(window: Window<u8, Vec<T>>) -> usize {
    window.value.len()
}

type Windows = Window<u8, Vec<Record>>;

/// The newest window of each length, whenever one of them ends. Those with the same end are one step.
fn joined(lists: [Vec<Item<Windows>>; 3]) -> Vec<Item<Vec<Windows>>> {
    let mut lists = lists.map(|list| without_signals(list).into_iter().peekable());
    let mut newest = [None, None, None];
    let mut result = Vec::new();
    let end = |item: Option<&Item<Windows>>| match item {
        Some(Item::Record(window)) => Some(window.end),
        _ => None,
    };
    while let Some(now) = lists.iter_mut().filter_map(|list| end(list.peek())).min() {
        for (list, newest) in lists.iter_mut().zip(&mut newest) {
            if end(list.peek()) == Some(now) {
                let Some(Item::Record(window)) = list.next() else {
                    unreachable!("it has an end");
                };
                *newest = Some(window);
            }
        }
        result.extend(
            newest
                .iter()
                .cloned()
                .collect::<Option<_>>()
                .map(Item::Record),
        );
    }
    // All failed in the same way, or none.
    if let Some(Item::Failed(name, time)) = lists[0].next() {
        result.push(Item::Failed(name, time));
    }
    result
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn windows_are_the_same_as_outside(
        input in input('a'), delays in delays(), shape in shape(), seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let outside = windows!(start(&runtime, &input, &delays), shape, boxed);
        let outside = read(&runtime, outside, |w| w.end);
        let runtime = TestRuntime::new(seed);
        let inside = start(&runtime, &input, &delays).graph(|r| windows!(r, shape));
        prop_assert_eq!(read(&runtime, inside, |w| w.end), outside);
    }

    #[test]
    fn three_lengths_over_the_same_records(
        input in input('a'), delays in delays(), shapes in [shape(), shape(), shape()], seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let alone = shapes.map(|shape| {
            let windows = windows!(start(&runtime, &input, &delays), shape, boxed);
            read(&runtime, windows, |w| w.end)
        });
        let together = start(&runtime, &input, &delays).graph(|r| {
            let [a, b, c] = shapes.map(|shape| windows!(r, shape));
            a.combine_latest(b).combine_latest(c).map(|((a, b), c)| vec![a, b, c])
        });
        let together = read(&runtime, together, |all| all.iter().map(|w| w.end).max().unwrap());
        prop_assert_eq!(without_signals(together), joined(alone));
    }

    #[test]
    fn steps_before_and_after_windows_are_the_same_as_outside(
        input in input('a'), delays in delays(), shape in shape(), size in 1_usize..4, seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);

        let outside = windows!(source().chunks(size), shape, boxed);
        let inside = source().graph(|r| windows!(r.chunks(size), shape));
        assert_same(
            read_with_keys(&runtime, inside),
            read_with_keys(&runtime, outside),
            "after a chunk",
        );

        let outside = windows!(source(), shape, boxed).map(|w| w.value).flatten();
        let inside = source().graph(|r| windows!(r, shape).map(|w| w.value).flatten());
        assert_same(
            read_with_keys(&runtime, inside),
            read_with_keys(&runtime, outside),
            "before a flatten",
        );

        let outside = windows!(source(), shape, boxed).chunks(size);
        let inside = source().graph(|r| windows!(r, shape).chunks(size));
        assert_same(
            read_with_keys(&runtime, inside),
            read_with_keys(&runtime, outside),
            "before a chunk",
        );
    }

    #[test]
    fn windows_of_windows(
        input in input('a'), delays in delays(), inner in shape(), outer in shape(),
        keep in 0..4_usize, seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let kept = move |count: &usize| count % 4 != keep;
        let outside = windows!(source(), inner, boxed).map(count);
        let outside = windows!(outside.filter(kept), outer, boxed);
        let outside = read_with_keys(&runtime, outside);
        let inside = source()
            .graph(|r| windows!(windows!(r, inner).map(count).filter(kept), outer));
        assert_same(read_with_keys(&runtime, inside), outside.clone(), "both inside");
        // Here the graph gets keys that its input never came to.
        let half = windows!(source(), inner, boxed).map(count);
        let half = half.graph(|r| windows!(r.filter(kept), outer));
        assert_same(read_with_keys(&runtime, half), outside, "one inside");
    }

    #[test]
    fn chunks_between_windows(
        input in input('a'), delays in delays(), inner in shape(), outer in shape(),
        (a, b, c) in (1..4_usize, 1..4_usize, 1..4_usize), seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let outside = windows!(source().chunks(a), inner, boxed).map(count).chunks(b);
        let outside = windows!(outside, outer, boxed).chunks(c);
        let inside = source().graph(|r| {
            let chunks = windows!(r.chunks(a), inner).map(count).chunks(b);
            windows!(chunks, outer).chunks(c)
        });
        assert_same(
            read_with_keys(&runtime, inside),
            read_with_keys(&runtime, outside),
            "three chunks",
        );
    }

    /// The signals of the graph can wait for the other branch, so it may give less before an error.
    #[test]
    fn another_branch_changes_nothing(
        input in input('a'), delays in delays(), shapes in [shape(), shape(), shape(), shape()],
        sizes in [1..4_usize, 1..4_usize, 1..4_usize, 1..4_usize], seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let [inner, outer, other, last] = shapes;
        let [a, b, c, d] = sizes;
        let outside = windows!(source().chunks(a), inner, boxed).map(count).chunks(b);
        let outside = windows!(outside, outer, boxed).chunks(c);
        let outside = without_signals(read_with_keys(&runtime, outside));
        let inside = source().graph(|r| {
            let beside = windows!(r, other).map(count).chunks(d);
            let _ = windows!(beside, last);
            let chunks = windows!(r.chunks(a), inner).map(count).chunks(b);
            windows!(chunks, outer).chunks(c)
        });
        let inside = without_signals(read_with_keys(&runtime, inside));
        if let Some(Item::Failed(..)) = outside.last() {
            prop_assert_eq!(inside.last(), outside.last());
            let same = inside.len().min(outside.len()) - 1;
            prop_assert_eq!(&inside[..same], &outside[..same]);
        } else {
            prop_assert_eq!(inside, outside);
        }
    }

    #[test]
    fn chunks_after_two_branches_have_met(
        input in input('a'), delays in delays(), (a, b, outer) in (shape(), shape(), shape()),
        sizes in [1..4_usize, 1..4_usize], seed: u64,
    ) {
        fn both<'g>(
            r: Handle<'g, u8, Record>, [a, b]: [Shape; 2], size: usize,
        ) -> Handle<'g, u8, (usize, usize)> {
            let (a, b) = (windows!(r, a).map(count), windows!(r, b).map(count));
            a.combine_latest(b.chunks(size).map(|b| b.len()))
        }
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let [c, d] = sizes;
        let outside = source().graph(|r| both(r, [a, b], c)).chunks(d);
        let outside = read_with_keys(&runtime, windows!(outside, outer, boxed));
        let inside = source().graph(|r| windows!(both(r, [a, b], c).chunks(d), outer));
        assert_same(read_with_keys(&runtime, inside), outside, "a chunk of both");
    }

    #[test]
    fn a_record_that_is_left_out_shows_the_time(
        input in input('a'), delays in delays(), shape in shape(), below in 0..12_u8, seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let kept = move |record: &Record| record.0 < below;
        let outside = windows!(source().filter(kept), shape, boxed);
        let inside = source().graph(|r| windows!(r.filter(kept), shape));
        let outside = read_with_keys(&runtime, outside);
        assert_same(read_with_keys(&runtime, inside), outside.clone(), "filter inside");
        let inside = source().filter(kept).graph(|r| windows!(r, shape));
        assert_same(read_with_keys(&runtime, inside), outside, "filter before the graph");
    }
}

#[test]
fn the_function_of_the_specification() {
    const MINUTE: Duration = Duration::from_secs(60);

    fn total<K: Time>(rain: Handle<'_, K, u32>, length: K::Distance) -> Handle<'_, K, u32> {
        rain.window(length)
            .accumulate(0, |sum, mm| *sum += mm)
            .map(|w| w.value)
    }

    let second = |x| SystemTime::UNIX_EPOCH + Duration::from_secs(x);
    let rain = [(10, 1), (70, 2), (130, 4), (290, 8), (300, 16)];
    let rain = stream::iter(rain).keyed(move |r| second(r.0)).map(|r| r.1);
    let totals = rain.graph(|r| total(r, MINUTE).combine_latest(total(r, 5 * MINUTE)));
    let totals: Vec<_> = TestRuntime::new(0)
        .run(totals.into_events().try_collect())
        .unwrap();
    // The five minutes end together with the last minute in them, so there is one result for both.
    let expected = [(300, (8, 15)), (360, (16, 15)), (600, (16, 16))];
    assert_eq!(
        totals,
        expected.map(|(end, value)| Event::Record(second(end), value))
    );
}

type Chunks = Window<u64, Vec<Vec<Window<u64, Vec<u64>>>>>;

/// The end of each window, and the ends of the windows in its chunks.
fn read_ends(
    windows: Pipeline<impl Source<Key = u64, Record = Chunks>>,
) -> Vec<(u64, Vec<Vec<u64>>)> {
    let ends = |chunk: Vec<Window<_, _>>| chunk.into_iter().map(|w| w.end).collect();
    let windows = windows.map(move |w| (w.end, w.value.into_iter().map(ends).collect()));
    TestRuntime::new(0).run(windows.try_collect()).unwrap()
}

#[test]
fn the_last_chunk_goes_on_at_its_own_time() {
    fn chunks<'g>(r: Handle<'g, u64, u64>) -> Handle<'g, u64, Chunks> {
        r.window(10).records(9).chunks(2).window(60).records(9)
    }
    let input = || stream::iter([5, 15, 25]).keyed(|x| *x);
    let expected = [(60, vec![vec![10, 20], vec![30]])];
    let chain = input().window(10).records(9).chunks(2);
    assert_eq!(read_ends(chain.window(60).records(9)), expected);
    assert_eq!(read_ends(input().graph(chunks)), expected);
    let beside = input().graph(|r| {
        let _ = r.window(100).records(9);
        chunks(r)
    });
    assert_eq!(read_ends(beside), expected);
}

#[test]
fn a_signal_stops_at_a_chunk_that_gets_nothing_more() {
    let input = || {
        let records = [5, 15, 25].map(|x| Event::Record(x, x));
        potok::from_events(stream::iter(records).chain(stream::iter([Event::CompleteTo(50)])))
    };
    let chain = input().window(10).records(9).chunks(2);
    let expected = [(40, vec![vec![10, 20], vec![30]])];
    assert_eq!(read_ends(chain.window(40).records(9)), expected);
    let beside = input().graph(|r| {
        let _ = r.window(50).records(9);
        r.window(10).records(9).chunks(2).window(40).records(9)
    });
    assert_eq!(read_ends(beside), expected);
}

/// The chunk in the other branch holds the signal back. It still goes on before the later windows.
#[test]
fn a_signal_that_waited_comes_between_the_windows() {
    let items = [
        Event::Record(5, 5),
        Event::CompleteTo(22),
        Event::Record(45, 45),
    ];
    let input = potok::from_events(stream::iter(items));
    let ends = input.graph(|r| {
        let _ = r.chunks(9);
        r.window(10).with_empty().records(9).map(|w| w.is_complete)
    });
    let ends: Vec<_> = TestRuntime::new(0)
        .run(ends.into_events().try_collect())
        .unwrap();
    let window = |end| Event::Record(end, end != 50);
    let expected = [
        window(10_u64),
        window(20),
        Event::CompleteTo(22),
        window(30),
        window(40),
        window(50),
    ];
    assert_eq!(ends, expected);
}

/// The input never came to the end of the long window, so there are no empty windows up to it.
#[test]
fn a_window_that_was_cut_short_brings_no_empty_windows() {
    within_limit(|| {
        let long: u64 = 1 << 50;
        let numbers = || stream::iter([5_u64]).keyed(|x| *x);
        let cut_short = numbers().window(long).records(9).map(|w| w.end);
        let ends = numbers().merge(cut_short).graph(|r| {
            let windows = r.window(10).with_empty().records(9);
            windows.map(|w| (w.end, w.value, w.is_complete))
        });
        let ends: Vec<_> = TestRuntime::new(0).run(ends.try_collect()).unwrap();
        let last = long - long % 10 + 10;
        assert_eq!(ends, [(10, vec![5], false), (last, vec![long], false)]);
    });
}

/// The graph knows of the time 75, which the `filter` hides from the chain.
#[test]
fn the_last_chunk_after_a_filter_can_be_later_than_in_a_chain() {
    let input = || stream::iter([5, 15, 25, 75]).keyed(|x| *x);
    let chain = input().filter(|x| *x < 70).window(10).records(9).chunks(2);
    let expected = [(60, vec![vec![10, 20], vec![30]])];
    assert_eq!(read_ends(chain.window(60).records(9)), expected);
    let graph = input().graph(|r| {
        let chunks = r.filter(|x| *x < 70).window(10).records(9).chunks(2);
        chunks.window(60).records(9)
    });
    let expected = [(60, vec![vec![10, 20]]), (120, vec![vec![30]])];
    assert_eq!(read_ends(graph), expected);
}

/// Items of a `flatten` in two branches do not matter anymore after a window.
#[test]
fn branches_meet_after_a_window_of_items() {
    let lists = stream::iter([(1_u8, vec![1, 2]), (12, vec![3])]).keyed(|r| r.0);
    let counts = lists.graph(|r| {
        let items = r.map(|r| r.1).flatten().window(10).records(9).map(count);
        let lists = r.window(10).records(9).map(count);
        items.combine_latest(lists)
    });
    let counts: Vec<_> = TestRuntime::new(0).run(counts.try_collect()).unwrap();
    assert_eq!(counts, [(2, 1), (1, 1)]);
}

#[test]
#[should_panic(expected = "since their last window")]
fn branches_with_a_different_number_of_windows_and_items_cannot_meet() {
    let numbers = stream::iter([1_u8]).keyed(|x| *x);
    let _ = numbers.graph(|r| {
        let windows = r.window(10).records(9).map(|w| w.value);
        windows.flatten().combine_latest(windows)
    });
}
