//! Windows in a graph, compared with the same steps in a pipeline.

mod support;

use std::error::Error;
use std::time::{Duration, SystemTime};

use futures::{StreamExt, TryStreamExt, stream};
use potok::prelude::*;
use potok::{Source, Time, Window};
use proptest::prelude::*;
use support::items::{Item, Record, delays, input, last_time, read, read_with_keys, start};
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

/// No record comes twice or too late. `place` is different for each one and goes up.
fn assert_in_order<T: std::fmt::Debug, P: Ord>(items: &[Item<T>], place: impl Fn(&T) -> P) {
    let places = items.iter().filter_map(|item| match item {
        Item::Record(record) => Some(place(record)),
        _ => None,
    });
    assert!(places.is_sorted_by(|a, b| a < b), "{items:?}");
}

/// The same records, each with a later key than the one before.
fn assert_same<T: std::fmt::Debug + PartialEq>(
    inside: Vec<Item<(u8, T)>>,
    outside: Vec<Item<(u8, T)>>,
    steps: &str,
) {
    assert_same_by(inside, outside, |(key, _)| *key, steps);
}

/// The same records, in the order of `place`. If the input fails, a graph may have given more of them
/// before that: it knows the time of a record at once, and a pipeline only when the steps in between
/// let it through.
fn assert_same_by<T: std::fmt::Debug + PartialEq, P: Ord>(
    inside: Vec<Item<T>>,
    outside: Vec<Item<T>>,
    place: impl Fn(&T) -> P,
    steps: &str,
) {
    let mut inside = without_signals(inside);
    let mut outside = without_signals(outside);
    assert_in_order(&inside, place);
    if let Some(Item::Failed(..)) = outside.last() {
        assert_eq!(inside.pop(), outside.pop(), "{steps}");
        inside.truncate(outside.len());
    }
    assert_eq!(inside, outside, "{steps}");
}

/// Compares windows after a `concat` whose first input ended in the middle of a window. Returns whether
/// they are the same.
///
/// Where `can_differ` allows it, a graph may say that a window with records is not complete although a
/// chain says that it is, and an empty one may be missing.
fn assert_same_windows<T: std::fmt::Debug + PartialEq + Clone>(
    inside: Vec<Item<Window<u8, Vec<T>>>>,
    outside: Vec<Item<Window<u8, Vec<T>>>>,
    can_differ: impl Fn(u8) -> bool,
) -> bool {
    let (inside, mut outside) = (without_signals(inside), without_signals(outside));
    let mut allowed = Vec::new();
    let mut left = inside.iter().peekable();
    outside.retain_mut(|item| {
        let same = left.next_if(|inside| match (inside, &*item) {
            (Item::Record(a), Item::Record(b)) => (a.start, a.end) == (b.start, b.end),
            _ => false,
        });
        let Item::Record(window) = item else {
            return true;
        };
        let can_differ = can_differ(window.end) && window.is_complete;
        match same {
            Some(Item::Record(inside))
                if can_differ && !inside.is_complete && !window.value.is_empty() =>
            {
                allowed.push(window.clone());
                window.is_complete = false;
            }
            None if can_differ && window.value.is_empty() => {
                allowed.push(window.clone());
                return false;
            }
            _ => {}
        }
        true
    });
    let differences = "with the allowed differences";
    assert_same_by(inside, outside, |window| window.end, differences);
    allowed.is_empty()
}

/// A step that can hide a record from the windows after it, or keep it for later.
#[derive(Clone, Copy, Debug)]
enum Before {
    Filter(u8),
    Chunks(usize),
}

impl Before {
    fn step<'g>(self, records: Handle<'g, u8, Record>) -> Handle<'g, u8, Vec<Record>> {
        match self {
            Before::Filter(rest) => records.filter(move |r| r.0 % 3 != rest).map(|r| vec![r]),
            Before::Chunks(size) => records.chunks(size),
        }
    }
}

fn before() -> impl Strategy<Value = Before> {
    prop_oneof![
        (0..3_u8).prop_map(Before::Filter),
        (1..4_usize).prop_map(Before::Chunks)
    ]
}

/// The same input, later by this distance.
fn moved(input: &[Item], distance: u8) -> Vec<Item> {
    let item = |item: &Item| match item {
        Item::Record((time, name, position)) => Item::Record((time + distance, *name, *position)),
        Item::Complete(time) => Item::Complete(time + distance),
        Item::Failed(name, time) => Item::Failed(*name, time.map(|time| time + distance)),
    };
    input.iter().map(item).collect()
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

/// A step after which only some of the branches can bring another record: both windows, only the ones
/// of `main`, or only the input.
fn meet_in<'g>(
    meet: i32,
    input: Handle<'g, u8, Record>,
    main: Handle<'g, u8, usize>,
    side: Handle<'g, u8, Vec<usize>>,
) -> Handle<'g, u8, (usize, usize)> {
    let side = side.map(|side| side.len());
    match meet {
        0 => main.combine_latest(side),
        1 => main.with_latest_from(side),
        _ => input.map(|record| record.2).with_latest_from(side),
    }
}

/// Puts an older signal directly before some of the signals.
fn several_signals(input: Vec<Item>, distances: &[Option<u8>]) -> Vec<Item> {
    let items = input.into_iter().zip(distances.iter().cycle());
    let items = items.flat_map(|(item, distance)| {
        let older = match (&item, distance) {
            (Item::Complete(time), Some(distance)) => Some(time.saturating_sub(*distance)),
            _ => None,
        };
        older.map(Item::Complete).into_iter().chain([item])
    });
    items.collect()
}

/// The signals come in the order of the input. One that waited comes before every record that is later
/// than all of the input, and the latest one is not lost.
fn assert_signals<T: std::fmt::Debug>(input: &[Item], result: &[Item<(u8, T)>]) {
    let signal = |item: &Item| match item {
        Item::Complete(time) => Some(*time),
        _ => None,
    };
    let mut left = input.iter().filter_map(signal);
    let (mut complete, mut last) = (None, 0);
    for item in result {
        match item {
            Item::Record((time, _)) => {
                assert!(*time >= last && Some(*time) > complete, "{result:?}");
                last = *time;
            }
            Item::Complete(time) => {
                assert!(left.any(|signal| signal == *time), "{result:?}");
                assert!(last <= last_time(input), "{result:?}");
                complete = complete.max(Some(*time));
            }
            Item::Failed(..) => return,
        }
    }
    assert_eq!(
        complete,
        input.iter().filter_map(signal).max(),
        "{result:?}"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn signals_keep_their_order(
        input in input('a'), distances in prop::collection::vec(prop::option::of(0..6_u8), 5),
        delays in delays(), (inner, outer) in (shape(), shape()),
        (a, b, c) in (1..4_usize, 1..4_usize, 1..4_usize), meet in 0..3, seed: u64,
    ) {
        let input = several_signals(input, &distances);
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let one = source().graph(|r| windows!(r, inner).map(count).chunks(a));
        assert_signals(&input, &read_with_keys(&runtime, one));
        let many = source().graph(|r| {
            let side = windows!(r.chunks(a), inner).map(count);
            let both = meet_in(meet, r, windows!(r, outer).map(count), side.chunks(b));
            windows!(both, inner).chunks(c)
        });
        assert_signals(&input, &read_with_keys(&runtime, many));
    }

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
        assert_same_by(
            read_with_keys(&runtime, inside),
            read_with_keys(&runtime, outside),
            |(end, record)| (*end, record.2),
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
            assert_in_order(&inside, |(key, _)| *key);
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
        sizes in [1..4_usize, 1..4_usize], meet in 0..3, seed: u64,
    ) {
        fn both<'g>(
            r: Handle<'g, u8, Record>, [a, b]: [Shape; 2], size: usize, meet: i32,
        ) -> Handle<'g, u8, (usize, usize)> {
            let (a, b) = (windows!(r, a).map(count), windows!(r, b).map(count));
            meet_in(meet, r, a, b.chunks(size))
        }
        let runtime = TestRuntime::new(seed);
        let source = || start(&runtime, &input, &delays);
        let [c, d] = sizes;
        let outside = source().graph(|r| both(r, [a, b], c, meet)).chunks(d);
        let outside = read_with_keys(&runtime, windows!(outside, outer, boxed));
        let inside = source().graph(|r| windows!(both(r, [a, b], c, meet).chunks(d), outer));
        assert_same(read_with_keys(&runtime, inside), outside, "a chunk of both");
    }

    /// The first input of the `concat` can end in the middle of a window. This is the only place where
    /// the windows may differ, and only in what `assert_same_windows` allows.
    #[test]
    fn windows_after_a_concat(
        (first, second) in (input('a'), input('b')), later in 0..8_u8, delays in delays(),
        (cut, shape) in (shape(), shape()), before in before(), size in 1..4_usize, seed: u64,
    ) {
        let runtime = TestRuntime::new(seed);
        let windows = || windows!(start(&runtime, &first, &delays), cut, boxed);
        let ends = read(&runtime, windows(), |w| w.end);
        let ends = ends.iter().filter_map(|item| match item {
            Item::Record(window) => Some(window.end),
            _ => None,
        });
        let came = last_time(&first);
        let last = ends.max().unwrap_or(0).max(came);
        // Most of the time, the second input goes on after the last window.
        let second = moved(&second, (last + later).saturating_sub(5));
        let source = || {
            let windows = windows().map(|w| (w.end, 'w', w.value.len()));
            windows.concat(start(&runtime, &second, &delays)).named("c")
        };

        let in_chain = || match before {
            Before::Filter(rest) => source().filter(move |r| r.0 % 3 != rest).map(|r| vec![r]).boxed(),
            Before::Chunks(size) => source().chunks(size).boxed(),
        };
        let outside = windows!(in_chain(), shape, boxed);
        let inside = source().graph(|r| windows!(before.step(r), shape));
        let is_same = assert_same_windows(
            read(&runtime, inside, |w| w.end),
            read(&runtime, outside, |w| w.end),
            |end| came < end && end <= last,
        );

        // A step after them gets the same windows then.
        if is_same {
            let outside = windows!(in_chain(), shape, boxed).chunks(size);
            let inside = source().graph(|r| windows!(before.step(r), shape).chunks(size));
            let mut inside = without_signals(read_with_keys(&runtime, inside));
            let outside = without_signals(read_with_keys(&runtime, outside));
            // The last chunk can be later in a graph if a step before it left records out. After an
            // error there is none.
            if let (Before::Filter(_), Some(Item::Record((inside, _))), Some(Item::Record((outside, _)))) =
                (before, inside.last_mut(), outside.last())
            {
                prop_assert!(*inside >= *outside);
                *inside = *outside;
            }
            assert_same(inside, outside, "a chunk after the windows");
        }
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

fn numbers(times: &[u64]) -> Pipeline<impl Source<Key = u64, Record = u64> + use<>> {
    stream::iter(times.to_vec()).keyed(|x| *x)
}

fn events(events: &[Event<u64, u64>]) -> Pipeline<impl Source<Key = u64, Record = u64> + use<>> {
    potok::from_events(stream::iter(events.to_vec()))
}

fn read_events<T>(pipeline: Pipeline<impl Source<Key = u64, Record = T>>) -> Vec<Event<u64, T>> {
    let events = pipeline.into_events().try_collect();
    TestRuntime::new(0).run(events).unwrap()
}

/// The window that ends at 30 is only on the side, so nothing can add to the chunk after the last
/// record. In a chain, the chunk comes then too.
#[test]
fn a_chunk_does_not_wait_for_a_window_on_the_side() {
    let last = numbers(&[5, 15, 25]).graph(|r| {
        let ends = r.window(10).records(9).map(|w| w.end);
        let pairs = r.with_latest_from(ends).chunks(3);
        let long = r.window(30).records(9).map(|w| w.end);
        long.with_latest_from(pairs)
    });
    let expected = (30, vec![(15, 10), (25, 20)]);
    assert_eq!(read_events(last), [Event::Record(30, expected)]);
}

#[test]
fn a_newer_signal_replaces_the_one_that_waits() {
    let start = [Event::Record(5, 5), Event::Record(15, 15)];
    let signals = [16, 20].map(Event::CompleteTo);
    let input = [start, signals].concat();
    let pairs = |input: &[_]| {
        let pairs = events(input).graph(|r| r.window(10).records(9).map(|w| w.end).chunks(2));
        read_events(pairs)
    };
    let expected = [Event::Record(20, vec![10, 20]), Event::CompleteTo(20)];
    assert_eq!(pairs(&input), expected);
    let one_more = [&input[..], &[Event::Record(25, 25)]].concat();
    let last = Event::Record(30, vec![30]);
    assert_eq!(pairs(&one_more), [&expected[..], &[last]].concat());
}

/// Nothing can add to the chunk any more, so it goes on first, although the signal is for an earlier time.
#[test]
fn a_signal_that_waited_until_the_end_comes_after_the_chunk() {
    let input = events(&[Event::Record(25, 25), Event::CompleteTo(10)]);
    let expected = [Event::Record(25, vec![25]), Event::CompleteTo(10)];
    assert_eq!(read_events(input.graph(|r| r.chunks(2))), expected);
}

/// The chunk holds the signal back until the end of the input, and the long window is cut short then.
/// The next stream does not say again that the time came to 20, or that it came to 130.
#[test]
fn a_signal_that_waited_until_the_end_comes_before_the_windows_after_it() {
    fn step<'g>(r: Handle<'g, u64, u64>) -> Handle<'g, u64, u64> {
        r.chunks(2).window(130).records(1).map(|w| w.end)
    }
    let input = || events(&[Event::Record(5, 5), Event::CompleteTo(20)]);
    let expected = [Event::CompleteTo(20), Event::Record(130, 130)];
    assert_eq!(read_events(input().graph(step)), expected);

    let chain = input().chunks(2).window(130).records(1).map(|w| w.end);
    let windows = |inner: Pipeline<potok::Boxed<'static, u64, u64>>| {
        let all = numbers(&[10]).concat(inner);
        let all = all.concat(events(&[Event::CompleteTo(40)]));
        let windows = all.filter(|x| *x < 60).window(60).with_empty().records(4);
        read_events(windows.map(|w| (w.value, w.is_complete)))
    };
    let expected = [Event::CompleteTo(20), Event::Record(60, (vec![10], false))];
    assert_eq!(windows(chain.boxed()), expected);
    assert_eq!(windows(input().graph(step).boxed()), expected);
}

/// The windows of 60, and the ends of every two of them.
type Ends = (Vec<(u64, Vec<u64>, bool)>, Vec<Vec<u64>>);

/// The windows of the records of a `concat`, and the chunks of a step after them, in a chain and in a
/// graph. The record between `first` and `last` is the end of a window that was cut short: it ends at
/// `end`, but its input came only to `came`.
macro_rules! after_a_concat {
    ([$first:expr, $came:expr => $end:expr, $last:expr], $($step:tt)+) => {{
        let source = || {
            let cut_short = numbers(&[$came]).window($end).records(1).map(|w| w.end);
            numbers($first).concat(cut_short).concat(numbers(&[$last]))
        };
        fn step<'g>(r: Handle<'g, u64, u64>) -> Handle<'g, u64, Window<u64, Vec<u64>>> {
            r.$($step)+.window(60).with_empty().records(4)
        }
        let window = |w: Window<u64, Vec<u64>>| (w.end, w.value, w.is_complete);
        let chain = || source().$($step)+.window(60).with_empty().records(4);
        let runtime = TestRuntime::new(0);
        let chain: Ends = (
            runtime.run(chain().map(window).try_collect()).unwrap(),
            runtime.run(chain().map(|w| w.end).chunks(2).try_collect()).unwrap(),
        );
        let graph: Ends = (
            runtime.run(source().graph(step).map(window).try_collect()).unwrap(),
            runtime.run(source().graph(|r| step(r).map(|w| w.end).chunks(2)).try_collect()).unwrap(),
        );
        (chain, graph)
    }};
}

#[test]
fn a_record_that_is_left_out_after_a_concat_ends_the_windows_before_it() {
    let (chain, graph) = after_a_concat!([&[10], 11 => 130, 150], filter(|x| *x != 130));
    let windows = vec![
        (60, vec![10], true),
        (120, vec![], true),
        (180, vec![150], false),
    ];
    assert_eq!(chain, (windows, vec![vec![60, 120], vec![180]]));
    let windows = vec![(60, vec![10], false), (180, vec![150], false)];
    assert_eq!(graph, (windows, vec![vec![60, 180]]));
}

#[test]
fn a_record_that_a_chunk_keeps_after_a_concat_ends_the_windows_before_it() {
    let (chain, graph) = after_a_concat!([&[5, 10], 11 => 130, 150], chunks(2).map(|pair| pair[1]));
    let windows = vec![
        (60, vec![10], true),
        (120, vec![], true),
        (180, vec![150], false),
    ];
    assert_eq!(chain, (windows, vec![vec![60, 120], vec![180]]));
    let windows = vec![(60, vec![10], false), (180, vec![150], false)];
    assert_eq!(graph, (windows, vec![vec![60, 180]]));
}

#[test]
fn a_record_that_a_window_keeps_after_a_concat_ends_the_windows_before_it() {
    let (chain, graph) =
        after_a_concat!([&[10], 11 => 130, 150], window(100).records(4).map(|w| w.end));
    let chunks = vec![vec![120, 240]];
    let windows = vec![(120, vec![100], true), (240, vec![200], false)];
    assert_eq!(chain, (windows, chunks.clone()));
    let windows = vec![(120, vec![100], false), (240, vec![200], false)];
    assert_eq!(graph, (windows, chunks));
}

/// The second input came to 125, so only the empty window after that is missing.
#[test]
fn windows_that_the_input_came_to_after_a_concat_are_the_same() {
    let (chain, graph) = after_a_concat!([&[10], 125 => 190, 210], filter(|x| *x != 190));
    let windows = vec![
        (60, vec![10], true),
        (120, vec![], true),
        (180, vec![], true),
        (240, vec![210], false),
    ];
    assert_eq!(
        chain,
        (windows.clone(), vec![vec![60, 120], vec![180, 240]])
    );
    let windows = [&windows[..2], &windows[3..]].concat();
    assert_eq!(graph, (windows, vec![vec![60, 120], vec![240]]));
}

/// Without the `filter`, the record at 130 ends the first window in a chain too.
#[test]
fn a_record_that_stays_after_a_concat_ends_the_same_windows_in_both() {
    let (chain, graph) = after_a_concat!([&[10], 11 => 130, 150], map(|x| x));
    let windows = vec![(60, vec![10], false), (180, vec![130, 150], false)];
    assert_eq!(chain, (windows, vec![vec![60, 180]]));
    assert_eq!(graph, chain);
}

/// The other input of the `merge` comes to 400, so to the end of the window that holds 130.
#[test]
fn a_window_over_one_that_was_cut_short_can_be_complete_after_a_merge() {
    let input = || {
        let cut_short = |time, length| numbers(&[time]).window(length).records(1).map(|w| w.end);
        cut_short(11, 130).merge(cut_short(400, 500))
    };
    let window = |w: Window<u64, Vec<u64>>| (w.value, w.is_complete);
    let expected = [
        Event::Record(180, (vec![130], true)),
        Event::Record(540, (vec![500], false)),
    ];
    assert_eq!(
        read_events(input().window(60).records(9).map(window)),
        expected
    );
    let graph = input().graph(|r| r.window(60).records(9).map(window));
    assert_eq!(read_events(graph), expected);
}

/// The ends of the windows before the error. They are complete, and the error is the one of the input.
fn ends_before_an_error(
    windows: Pipeline<impl Source<Key = u64, Record = Window<u64, Vec<u64>>>>,
) -> Vec<u64> {
    let mut items: Vec<_> = TestRuntime::new(0).run(windows.collect());
    let error = items.pop().unwrap().unwrap_err();
    assert_eq!(error.step().operator, "try_from_events");
    assert_eq!(error.source().unwrap().to_string(), "broken");
    let end = |window: Result<Window<_, _>, _>| {
        let window = window.unwrap();
        assert!(window.is_complete, "{window:?}");
        window.end
    };
    items.into_iter().map(end).collect()
}

/// The graph knows of the time 15, which the `filter` hides from the chain until the next record.
#[test]
fn a_graph_can_give_more_windows_before_an_error() {
    let input = || {
        let records = [5, 15].map(|x| Ok(Event::Record(x, x)));
        potok::try_from_events(stream::iter(records).chain(stream::iter([Err("broken")])))
    };
    let chain = input().filter(|x| *x != 15).window(10).records(3);
    assert_eq!(ends_before_an_error(chain), []);
    let graph = input().graph(|r| r.filter(|x| *x != 15).window(10).records(3));
    assert_eq!(ends_before_an_error(graph), [10]);
}

/// The chunk in the other branch still waits for a record, so it holds back the signal.
#[test]
fn a_graph_can_give_fewer_windows_before_an_error() {
    let input = || {
        let records = [3, 4, 5].map(|x| Ok(Event::Record(x, x)));
        let end = [Ok(Event::CompleteTo(10)), Err("broken")];
        potok::try_from_events(stream::iter(records).chain(stream::iter(end)))
    };
    assert_eq!(ends_before_an_error(input().window(10).records(3)), [10]);
    let graph = input().graph(|r| {
        let _ = r.chunks(2);
        r.window(10).records(3)
    });
    assert_eq!(ends_before_an_error(graph), []);
}

/// The next input of the `concat` comes to the end of the window that holds 130.
#[test]
fn a_window_over_one_that_was_cut_short_can_be_complete_after_a_concat() {
    let input = || {
        let cut_short = numbers(&[11]).window(130).records(9).map(|w| w.end);
        cut_short.concat(numbers(&[400]))
    };
    let window = |start, value, is_complete| {
        let end = start + 60;
        Event::Record(
            end,
            Window {
                start,
                end,
                value,
                is_complete,
            },
        )
    };
    let expected = [window(120, vec![130], true), window(360, vec![400], false)];
    assert_eq!(read_events(input().window(60).records(9)), expected);
    let graph = input().graph(|r| r.window(60).records(9));
    assert_eq!(read_events(graph), expected);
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
